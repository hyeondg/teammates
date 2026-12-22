#!/usr/bin/env python3
"""Process tests for the ACP v2 provider and Rig session endpoints.

Exercise the agent-client-protocol v2 connection as an independent JSON-RPC client.
Run after building: python3 tests/acp.py. TEAMMATES_BIN selects another binary.
"""

from __future__ import annotations

import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import os
from pathlib import Path
import queue
import subprocess
import sqlite3
import sys
import tempfile
import threading
import time
import unittest
import uuid

from parser_fixtures import RUST_QUERY, rust_language, write_config


BINARY = Path(
    os.environ.get(
        "TEAMMATES_BIN", Path(__file__).resolve().parents[1] / "target/debug/teammates"
    )
).resolve()
TIMEOUT = 12.0


def validate_envelope(message: dict) -> None:
    """Check the v2 wire subset on every emitted frame, including notifications."""
    assert message.get("jsonrpc") == "2.0", message
    assert "v" not in message and "event" not in message, message
    if "error" in message:
        assert isinstance(message["error"]["code"], int), message
        assert isinstance(message["error"]["message"], str), message
    if message.get("method") == "session/update":
        params = message["params"]
        assert isinstance(params["sessionId"], str), message
        update = params["update"]
        kind = update["sessionUpdate"]
        assert kind in {
            "agent_message",
            "user_message",
            "agent_message_chunk",
            "user_message_chunk",
            "state_update",
            "replay_complete",
            "session_info_update",
            "tool_call_update",
        }, message
        if kind.endswith("message_chunk"):
            assert update["messageId"], message
            assert update["content"]["type"] == "text", message
            assert isinstance(update["content"]["text"], str), message
        elif kind == "state_update":
            assert update["state"] in {"running", "requires_action", "idle"}
        elif kind == "tool_call_update":
            assert isinstance(update["toolCallId"], str), message
            if "status" in update:
                assert update["status"] in {
                    "pending",
                    "in_progress",
                    "completed",
                    "failed",
                    "cancelled",
                }, message
            for content in update.get("content", []):
                if content["type"] == "diff":
                    assert Path(content["changes"][0]["path"]).is_absolute(), content
                    assert content["patch"]["format"] == "git_patch", content
    if message.get("method") == "session/request_permission":
        params = message["params"]
        assert params["title"] and params["subject"]["type"] == "tool_call"
        assert params["subject"]["toolCall"]["toolCallId"], message
        assert params["options"], message
        assert all(
            option["kind"] in {"allow_once", "reject_once"}
            for option in params["options"]
        ), message
    assert message.get("method") != "fs/write_text_file", (
        "Non-atomic client writes are forbidden"
    )


class Client:
    def __init__(
        self,
        *,
        endpoint: list[str],
        agent_config: Path | None = None,
    ) -> None:
        environment = os.environ.copy()
        environment["TEAMMATES_ACP_CONFIG"] = str(
            agent_config or Path(__file__).with_name("agents.json").resolve()
        )
        self.process = subprocess.Popen(
            [str(BINARY), *endpoint],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            encoding="utf-8",
            bufsize=1,
            env=environment,
        )
        self.incoming: queue.Queue = queue.Queue()
        self.pending: list[dict] = []
        self.observed: list[dict] = []
        self.errors: list[str] = []
        self.counter = 0
        self.closed = False
        self.readers = [
            threading.Thread(target=self._read, daemon=True),
            threading.Thread(target=self._stderr, daemon=True),
        ]
        for reader in self.readers:
            reader.start()

    def _read(self) -> None:
        try:
            for line in self.process.stdout:
                message = json.loads(line)
                validate_envelope(message)
                self.incoming.put(message)
        except Exception as error:
            self.incoming.put(error)
        finally:
            self.incoming.put(None)

    def _stderr(self) -> None:
        for line in self.process.stderr:
            self.errors.append(line)

    def send(self, message: dict) -> None:
        self.process.stdin.write(json.dumps(message, separators=(",", ":")) + "\n")
        self.process.stdin.flush()

    def start(self, method: str, params: dict) -> int:
        self.counter += 1
        self.send(
            {"jsonrpc": "2.0", "id": self.counter, "method": method, "params": params}
        )
        return self.counter

    def notification(self, method: str, params: dict) -> None:
        self.send({"jsonrpc": "2.0", "method": method, "params": params})

    def wait(self, predicate, timeout: float = TIMEOUT) -> dict:
        for index, message in enumerate(self.pending):
            if predicate(message):
                return self.pending.pop(index)
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            try:
                message = self.incoming.get(
                    timeout=max(0.001, deadline - time.monotonic())
                )
            except queue.Empty as error:
                raise TimeoutError(
                    "ACP response timed out\n" + "".join(self.errors[-20:])
                ) from error
            if not isinstance(message, dict):
                raise AssertionError(
                    f"ACP process stopped: {message!r}\n{''.join(self.errors[-20:])}"
                )
            self.observed.append(message)
            if predicate(message):
                return message
            self.pending.append(message)
        raise TimeoutError("ACP response timed out")

    def response(self, identifier: int) -> dict:
        return self.wait(lambda m: m.get("id") == identifier and "method" not in m)

    def request(self, method: str, params: dict) -> dict:
        message = self.response(self.start(method, params))
        if "error" in message:
            raise AssertionError(f"{method}: {message['error']}")
        return message["result"]

    def initialize(self, can_read: bool = False) -> dict:
        return self.request(
            "initialize",
            {
                "protocolVersion": 2,
                "info": {"name": "test-client", "version": "1"},
                "capabilities": {"_meta": {"teammates/read_text_file": can_read}},
            },
        )

    def new_session(self, root: Path) -> str:
        return self.request("session/new", {"cwd": str(root), "mcpServers": []})[
            "sessionId"
        ]

    def idle(self, session: str) -> dict:
        def complete(message):
            if (
                message.get("method") != "session/update"
                or message["params"]["sessionId"] != session
            ):
                return False
            update = message["params"]["update"]
            return update.get("state") == "idle" and "stopReason" in update

        return self.wait(complete)["params"]["update"]

    def finish(self, session: str, turn: int) -> dict:
        response = self.response(turn)
        assert set(response["result"]) == {"messageId"}, response
        idle = self.idle(session)
        assert any(
            m.get("params", {}).get("update", {}).get("messageId")
            == response["result"]["messageId"]
            for m in self.observed
        )
        return idle

    def permission(self) -> dict:
        return self.wait(lambda m: m.get("method") == "session/request_permission")

    def decide(self, permission: dict, option: str) -> None:
        self.send(
            {
                "jsonrpc": "2.0",
                "id": permission["id"],
                "result": {"outcome": {"outcome": "selected", "optionId": option}},
            }
        )

    def close(self) -> None:
        if self.closed:
            return
        self.closed = True
        try:
            self.process.stdin.close()
            self.process.wait(timeout=8)
        except (OSError, subprocess.TimeoutExpired):
            self.process.kill()
            self.process.wait(timeout=3)
        for reader in self.readers:
            reader.join(timeout=1)
        for stream in (self.process.stdout, self.process.stderr):
            stream.close()


class ProviderTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name).resolve()
        self.db = self.root / "provider.sqlite"
        self.journal = str(uuid.uuid4())
        self.client = self.connect()
        self.attached = self.attach()

    def connect(self, delegated=False, *, options=()):
        command = ["provider", "--db", str(self.db), "--root", str(self.root), *options]
        if delegated:
            command.append("--delegated")
        client = Client(agent_config=self.root / "absent.json", endpoint=command)
        self.addCleanup(client.close)
        result = client.request(
            "initialize",
            {
                "protocolVersion": 2,
                "info": {"name": "test", "version": "1"},
                "capabilities": {
                    "_meta": {
                        "teammates/workspace": {
                            "version": 1,
                            "notifications": ["workspace.available"],
                        }
                    }
                },
            },
        )
        self.assertNotIn("session", result["capabilities"])
        self.meta = result["capabilities"]["_meta"]
        return client

    def attach(self, **params):
        return self.call("workspace.attach", client_instance_id=self.journal, **params)

    def call(self, name, /, **params):
        return self.client.request("_teammates/" + name, params)

    def denied(self, name, **params):
        reply = self.client.response(self.client.start("_teammates/" + name, params))
        self.assertIn("error", reply)
        return reply["error"]

    def test_private_methods_cannot_be_forwarded(self):
        self.assertEqual(
            set(self.meta),
            {
                "teammates/workspace",
                "teammates/thread",
                "teammates/candidate",
                "teammates/memory",
                "teammates/context",
                "teammates/treesitter",
                "teammates/lsp",
            },
        )
        supported = {name for group in self.meta.values() for name in group["methods"]}
        self.assertEqual(
            supported,
            set(
                """
            workspace.attach workspace.status workspace.subscribe workspace.page workspace.changes
            document.read document.list document.open document.rename document.retire
            document.edit document.edit_local document.replace document.undo document.redo
            document.capture source.revoke annotation.create annotation.list annotation.read
            annotation.resolve annotation.reply annotation.rebind annotation.set_status
            thread.read thread.list thread.history thread.ancestry thread.children thread.fork worktree.list
            integration.list integration.prepare integration.get integration.resolve integration.verify integration.commit integration.reject
            candidate.read candidate.seal candidate.commit candidate.reject
            memory.for_file memory.for_thread memory.related
            context.selection context.page context.read
            treesitter.status treesitter.symbols treesitter.references treesitter.enclosing
            lsp.status lsp.definition lsp.declaration lsp.type_definition lsp.implementation
            lsp.references lsp.hover lsp.symbols lsp.diagnostics lsp.code_lenses
        """.split()
            ),
        )
        self.assertTrue(all(group["version"] == 1 for group in self.meta.values()))
        self.assertNotIn("acp", self.attached)
        workspace_methods = (
            Path(__file__).with_name("v1-methods.txt").read_text().splitlines()
        )
        for name in workspace_methods + [
            "jobs.submit",
            "jobs.attach",
            "jobs.decide",
            "event",
            "workspace.available",
            "thread.available",
            "candidate.stage",
            "lsp.request",
            "lsp.execute_command",
            "treesitter.query",
            "source.read",
            "bad",
        ]:
            if name not in supported:
                self.assertEqual(self.denied(name)["code"], -32601, name)
        for method in [
            "session/new",
            "session/prompt",
            "session/cancel",
            "_other/document.read",
        ]:
            self.assertEqual(
                self.client.response(self.client.start(method, {}))["error"]["code"],
                -32601,
            )
        self.denied("workspace.status", role="human")
        self.denied("workspace.status", thread_id=str(uuid.uuid4()))
        self.denied("workspace.attach", client_instance_id=self.journal)

    def test_evidence_is_pinned_to_the_attached_thread(self):
        first = self.call(
            "document.open",
            path="first.rs",
            text="fn one() {}",
            op_id=str(uuid.uuid4()),
        )
        second = self.call(
            "document.open",
            path="second.rs",
            text="fn two() {}",
            op_id=str(uuid.uuid4()),
        )
        file = first["document_id"]
        note = self.call(
            "annotation.create",
            document_id=file,
            frontiers=second["frontiers"],
            start=3,
            end=6,
            body="uniquequartz",
            op_id=str(uuid.uuid4()),
        )
        frontiers = note["frontiers"]
        seed = dict(document_id=file, frontiers=frontiers, start=3, end=6)
        context = self.call("context.selection", **seed)
        self.assertEqual(context["root"]["text"], "one")
        self.assertEqual(context["coverage"]["lsp"], "unconfigured")
        self.assertEqual(
            self.call("treesitter.status", document_id=file, frontiers=frontiers)[
                "index_status"
            ],
            "unconfigured",
        )
        self.assertEqual(
            self.call("lsp.hover", **seed)["coverage"]["lsp"], "unconfigured"
        )
        self.assertEqual(
            self.call("context.page", context=context["context"], offset=0)["total"], 1
        )
        self.assertEqual(
            self.call(
                "context.read",
                context=context["context"],
                annotation_id=note["annotation_id"],
            )["body"],
            "uniquequartz",
        )
        self.assertEqual(
            self.call(
                "context.selection",
                annotation_id=note["annotation_id"],
                frontiers=frontiers,
            )["root"]["text"],
            "one",
        )
        self.denied(
            "context.page",
            context=context["context"],
            frontiers=first["frontiers"],
            offset=0,
        )
        self.denied("memory.for_file", document_id=file)
        self.denied(
            "memory.for_thread", frontiers=frontiers, threads=[], scope="selected"
        )
        page = self.call("memory.for_thread", frontiers=frontiers, limit=1)
        self.assertFalse(page["done"])
        self.denied("memory.for_thread", frontiers=frontiers, offset=page["next"])
        continuation = dict(
            frontiers=frontiers,
            limit=1,
            offset=page["next"],
            index_revision=page["index_revision"],
        )
        self.denied("memory.for_thread", **{**continuation, "limit": 2})
        self.assertTrue(self.call("memory.for_thread", **continuation)["done"])
        self.denied("memory.for_thread", **{**continuation, "index_revision": "forged"})
        self.assertEqual(
            self.call("memory.for_file", frontiers=frontiers, path="first.rs")["items"][
                0
            ]["document_id"],
            file,
        )
        self.assertEqual(
            self.call("memory.related", frontiers=frontiers, query="uniquequartz")[
                "items"
            ][0]["document_id"],
            file,
        )
        self.assertEqual(
            self.call(
                "memory.related", frontiers=second["frontiers"], query="uniquequartz"
            )["items"],
            [],
        )
        child = self.call("thread.fork", op_id=str(uuid.uuid4()), frontiers=frontiers)
        self.client.close()
        self.client = self.connect()
        self.attach(thread_id=child["thread_id"])
        self.denied("context.page", context=context["context"], offset=0)
        self.denied("memory.for_thread", frontiers=frontiers)
        self.denied("treesitter.status", document_id=file, frontiers=frontiers)
        child_seed = dict(seed, frontiers=self.call("workspace.subscribe")["frontiers"])
        self.assertEqual(
            self.call(
                "memory.for_file", frontiers=child_seed["frontiers"], document_id=file
            )["thread_id"],
            child["thread_id"],
        )
        self.assertEqual(
            self.call("lsp.hover", **child_seed)["coverage"]["lsp"], "child_thread"
        )
        page = self.call("context.selection", **child_seed)
        self.assertEqual(page["coverage"]["lsp"], "child_thread")
        self.assertEqual(
            self.call("context.page", context=page["context"], offset=0)["total"], 1
        )
        self.assertEqual(
            self.call(
                "context.read",
                context=page["context"],
                annotation_id=note["annotation_id"],
            )["body"],
            "uniquequartz",
        )

    def test_syntax_pages_and_historical_coordinates(self):
        self.client.close()
        query = (
            RUST_QUERY + "\n(call_expression function: (identifier) @reference.call)"
        )
        config = write_config(self.root / "syntax.json", [rust_language(query=query)])
        self.client = self.connect(options=["--treesitter-config", str(config)])
        self.attach()
        text = "// 🙂 e\u0301\nfn first() { second(); }\nfn second() {}\n"
        document = self.call(
            "document.open", path="lib.rs", text=text, op_id=str(uuid.uuid4())
        )
        pin = dict(document_id=document["document_id"], frontiers=document["frontiers"])
        status = self.call("treesitter.status", **pin)
        self.assertEqual(status["index_status"], "ready")
        self.assertNotIn(str(self.root), json.dumps(status))
        self.denied("treesitter.symbols", **pin, query="(identifier)")
        self.denied("treesitter.symbols", **pin, limit=49)
        self.denied("treesitter.symbols", **pin, position=4)
        self.denied("treesitter.references", **pin, start=7, end=3)
        page = self.call("treesitter.symbols", **pin, limit=1)
        self.assertEqual(page["symbols"][0]["name"], "first")
        self.assertEqual(page["next_offset"], 1)
        self.call(
            "document.replace",
            document_id=pin["document_id"],
            base_frontiers=pin["frontiers"],
            text="",
            op_id=str(uuid.uuid4()),
        )
        self.denied("treesitter.symbols", **pin, offset=1, parser_fingerprint="forged")
        last = self.call(
            "treesitter.symbols",
            **pin,
            limit=1,
            offset=1,
            parser_fingerprint=page["parser_fingerprint"],
        )
        self.assertEqual(last["symbols"][0]["name"], "second")
        self.assertIsNone(last["next_offset"])
        refs = self.call("treesitter.references", **pin)
        position = text.encode().index(b"second")
        reference = refs["references"][0]
        self.assertEqual(reference["confidence"], "inferred")
        self.assertEqual(
            reference["candidates"][0]["occurrence_id"],
            last["symbols"][0]["occurrence_id"],
        )
        self.assertEqual(
            refs["references"][0]["range"], {"start": position, "end": position + 6}
        )
        self.assertEqual(
            self.call("treesitter.enclosing", **pin, position=position)["enclosing"][
                "name"
            ],
            "first",
        )

    def test_typed_lsp_methods(self):
        self.client.close()
        config = self.root / "lsp.json"
        config.write_text(
            json.dumps(
                {
                    "schema_version": 1,
                    "servers": [
                        {
                            "language_id": "fixture",
                            "extensions": ["fx"],
                            "command": sys.executable,
                            "args": [
                                str(Path(__file__).with_name("lsp.py").resolve()),
                                "--fixture",
                            ],
                            "references": True,
                        }
                    ],
                }
            )
        )
        self.client = self.connect(options=["--lsp-config", str(config)])
        self.attach()
        source = self.call(
            "document.open", path="main.fx", text="🙂 run()", op_id=str(uuid.uuid4())
        )
        target = self.call(
            "document.open",
            path="lib file.fx",
            text="fn run(){ work() }",
            op_id=str(uuid.uuid4()),
        )
        pin = dict(document_id=source["document_id"], frontiers=target["frontiers"])
        self.assertEqual(
            self.call("lsp.status", **pin)["coverage"]["lsp"], "configured"
        )
        self.assertEqual(
            self.call(
                "lsp.definition",
                document_id=source["document_id"],
                frontiers=source["frontiers"],
                position=5,
            )["coverage"]["lsp"],
            "historical",
        )
        self.denied("lsp.definition", **pin, position=1)
        self.denied("lsp.definition", **pin, position=5, method="workspace/applyEdit")
        self.denied("lsp.definition", **pin, position=5, command="arbitrary")
        self.assertFalse((self.root / "methods").exists())
        report = self.call("lsp.definition", **pin, position=5)["lsp"]
        self.assertEqual(report["provider"]["encoding"], "utf-16")
        self.assertEqual(report["regions"][0]["document_id"], target["document_id"])
        self.assertEqual(report["links"][0]["origin"], {"start": 5, "end": 8})
        self.assertEqual(
            (self.root / "methods").read_text().splitlines(),
            [
                "initialize",
                "initialized",
                "textDocument/didOpen",
                "textDocument/didOpen",
                "textDocument/definition",
            ],
        )
        self.assertEqual(
            self.call("lsp.status", **pin)["lsp"]["provider"]["generation"],
            report["provider"]["generation"],
        )
        for operation, method in [
            ("declaration", "declaration"),
            ("type_definition", "typeDefinition"),
            ("implementation", "implementation"),
            ("references", "references"),
        ]:
            result = self.call("lsp." + operation, **pin, position=5)
            self.assertEqual(
                [link["method"] for link in result["lsp"]["links"]],
                ["textDocument/" + method],
            )
        diagnostics = self.call("lsp.diagnostics", **pin, start=5, end=8)["lsp"]
        self.assertEqual(diagnostics["diagnostic_status"], "ready")
        self.assertEqual(diagnostics["diagnostics"][0]["message"], "check run")
        self.assertNotIn("private-data", json.dumps(diagnostics))
        self.assertEqual(
            self.call("lsp.diagnostics", **pin, position=0)["lsp"]["diagnostics"], []
        )
        hover = self.call("lsp.hover", **pin, position=5)["lsp"]["hover"]
        self.assertEqual(hover, [{"position": 5, "contents": ["fn run()"]}])
        symbols = self.call(
            "lsp.symbols", document_id=target["document_id"], frontiers=pin["frontiers"]
        )["lsp"]["symbols"]
        self.assertEqual(symbols[0]["name"], "run")
        lenses = self.call("lsp.code_lenses", **pin, start=5, end=8)["lsp"][
            "code_lenses"
        ]
        self.assertEqual(
            lenses, [{"range": {"start": 5, "end": 5}, "title": "2 references"}]
        )
        (self.root / "invalid").touch()
        partial = self.call("lsp.definition", **pin, position=5)
        self.assertEqual(partial["coverage"]["lsp"], "partial")
        self.assertNotIn("outside", json.dumps(partial))
        (self.root / "crash").touch()
        self.assertEqual(
            self.call("lsp.definition", **pin, position=5)["coverage"]["lsp"],
            "unavailable",
        )
        (self.root / "crash").unlink()
        self.assertNotEqual(
            self.call("lsp.hover", **pin, position=5)["lsp"]["provider"]["generation"],
            report["provider"]["generation"],
        )

    def test_enrollment_and_journal(self):
        self.client.close()
        self.client = self.connect()
        self.denied("workspace.status")
        self.denied("workspace.attach", client_instance_id=self.journal, role="human")
        self.attach()
        cursor = self.call("workspace.subscribe")
        command = dict(op_id=str(uuid.uuid4()), path="src.rs", text="a\n")
        document = self.call("document.open", **command)
        self.assertEqual(
            self.client.wait(
                lambda message: (
                    message.get("method") == "_teammates/workspace.available"
                )
            )["params"]["frontiers"],
            document["frontiers"],
        )
        self.client.close()
        self.client = self.connect()
        self.attach()
        self.assertEqual(document, self.call("document.open", **command))
        self.assertEqual(
            self.denied("document.open", **{**command, "text": "b"})["data"]["code"],
            "idempotency_conflict",
        )
        self.assertEqual(
            self.call("workspace.subscribe")["sequence"], cursor["sequence"] + 1
        )
        self.assertEqual(
            self.call("document.list", frontiers=cursor["frontiers"])["documents"], []
        )
        self.denied("document.read", document_id=document["document_id"])
        child = self.call(
            "thread.fork", op_id=str(uuid.uuid4()), frontiers=document["frontiers"]
        )
        self.client.close()
        self.client = self.connect()
        self.attach(thread_id=child["thread_id"])
        self.assertEqual(self.call("workspace.status")["thread_id"], child["thread_id"])
        self.denied("workspace.status", thread_id=self.attached["thread_id"])

    def test_child_integration_is_a_separate_decision(self):
        document = self.call(
            "document.open", op_id=str(uuid.uuid4()), path="note", text="original"
        )
        child = self.call(
            "thread.fork", op_id=str(uuid.uuid4()), frontiers=document["frontiers"]
        )
        self.client.close()
        self.client = self.connect()
        self.attach(thread_id=child["thread_id"])
        frontiers = self.call("workspace.subscribe")["frontiers"]
        self.call(
            "document.replace",
            document_id=document["document_id"],
            base_frontiers=frontiers,
            op_id=str(uuid.uuid4()),
            text="changed",
        )
        self.client.close()
        self.client = self.connect()
        self.attach()
        sources = self.call("integration.list", document_id=document["document_id"])
        self.assertEqual(
            sources,
            {
                "items": [{"source_thread_id": child["thread_id"]}],
                "done": True,
                "next": 1,
            },
        )
        self.assertEqual(
            self.call("integration.list", document_id=document["document_id"], after=1)[
                "items"
            ],
            [],
        )
        comparison = self.call(
            "integration.prepare",
            source_thread_id=child["thread_id"],
            document_id=document["document_id"],
        )
        candidate = {"candidate_id": comparison["candidate_id"]}
        verified = self.call("integration.verify", **candidate)
        approval = dict(
            **candidate,
            verification_id=verified["verification_id"],
            op_id=str(uuid.uuid4()),
        )
        self.call("integration.reject", **candidate)
        self.denied("integration.commit", **approval)
        self.assertEqual(
            self.call("workspace.subscribe")["frontiers"], document["frontiers"]
        )

    def staged(self):
        document = self.call(
            "document.open", op_id=str(uuid.uuid4()), path="src.rs", text="before"
        )
        source = dict(
            document_id=document["document_id"], frontiers=document["frontiers"]
        )
        evidence = self.call(
            "document.capture", **source, profile_key="reviewer", name="Reviewer"
        )
        self.client.close()
        self.client = self.connect(True)
        self.assertEqual(
            {name for group in self.meta.values() for name in group["methods"]},
            {"workspace.attach", "document.read", "candidate.stage"},
        )
        self.denied("workspace.attach", grant=str(uuid.uuid4()))
        self.call("workspace.attach", grant=evidence["grant"])
        self.denied("document.replace")
        for method in [
            "memory.for_thread",
            "context.selection",
            "treesitter.status",
            "lsp.hover",
        ]:
            self.assertEqual(self.denied(method, **source)["code"], -32601)
        self.denied("candidate.seal")
        self.denied("candidate.stage", text="after", read_receipt=str(uuid.uuid4()))
        self.denied("document.read", **{**source, "document_id": str(uuid.uuid4())})
        read = self.call("document.read", **source)
        self.assertEqual(read["text"], "before")
        draft = dict(read_receipt=read["read_receipt"], text="after")
        staged = self.call("candidate.stage", **draft)
        self.denied("candidate.stage", **draft)
        self.client.close()
        self.client = self.connect()
        self.attach()
        approval = dict(candidate_id=staged["candidate_id"], digest=staged["digest"])
        self.denied(
            "candidate.commit",
            **approval,
            expected_frontiers=document["frontiers"],
            op_id=str(uuid.uuid4()),
        )
        self.denied("candidate.seal", **{**approval, "digest": "bad"})
        self.call("candidate.seal", **approval)
        return source, evidence["source"]["source_id"], approval

    def test_review_and_recovery(self):
        source, _, approval = self.staged()
        commit = dict(
            **approval, expected_frontiers=source["frontiers"], op_id=str(uuid.uuid4())
        )
        receipt = self.call("candidate.commit", **commit)
        self.assertEqual(receipt["document"]["text"], "after")
        self.client.close()
        self.client = self.connect()
        self.attach()
        self.assertEqual(receipt, self.call("candidate.commit", **commit))
        self.denied("candidate.commit", **{**commit, "op_id": str(uuid.uuid4())})
        self.denied("candidate.reject", **approval)

    def test_approval_and_crdt_write_rollback_together(self):
        source, _, approval = self.staged()
        commit = dict(
            **approval, expected_frontiers=source["frontiers"], op_id=str(uuid.uuid4())
        )
        before = self.call("workspace.subscribe")
        db = sqlite3.connect(self.db)
        self.addCleanup(db.close)
        with db:
            db.execute("""CREATE TRIGGER fail_receipt BEFORE INSERT ON workspace_receipts
                       BEGIN SELECT RAISE(ABORT, 'simulated persistence failure'); END""")
        self.denied("candidate.commit", **commit)
        self.assertEqual(self.call("workspace.subscribe"), before)
        self.assertEqual(
            self.call("candidate.read", candidate_id=approval["candidate_id"])[
                "status"
            ],
            "sealed",
        )
        with db:
            db.execute("DROP TRIGGER fail_receipt")
        self.client.close()
        self.client = self.connect()
        self.attach()
        self.assertEqual(
            self.call("candidate.commit", **commit)["document"]["text"], "after"
        )
        self.assertEqual(
            self.call("workspace.subscribe")["sequence"], before["sequence"] + 1
        )

    def test_expired_after_sealing(self):
        source, token, approval = self.staged()
        db = sqlite3.connect(self.db)
        self.addCleanup(db.close)
        with db:
            db.execute(
                "UPDATE workspace_reviews SET expires=0 WHERE source_id=?", (token,)
            )
        self.denied(
            "candidate.commit",
            **approval,
            expected_frontiers=source["frontiers"],
            op_id=str(uuid.uuid4()),
        )

    def test_revoked(self):
        source, token, approval = self.staged()
        self.call("source.revoke", source_id=token)
        self.denied(
            "candidate.commit",
            **approval,
            expected_frontiers=source["frontiers"],
            op_id=str(uuid.uuid4()),
        )

    def test_rejected(self):
        source, _, approval = self.staged()
        self.call("candidate.reject", **approval)
        self.denied("candidate.seal", **approval)
        self.denied(
            "candidate.commit",
            **approval,
            expected_frontiers=source["frontiers"],
            op_id=str(uuid.uuid4()),
        )

    def test_edit_then_restore(self):
        source, _, approval = self.staged()
        frontiers = source["frontiers"]
        for text in ["other", "before"]:
            frontiers = self.call(
                "document.replace",
                document_id=source["document_id"],
                base_frontiers=frontiers,
                op_id=str(uuid.uuid4()),
                text=text,
            )["frontiers"]
        self.denied(
            "candidate.commit",
            **approval,
            expected_frontiers=source["frontiers"],
            op_id=str(uuid.uuid4()),
        )


class RigSessionTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name).resolve()
        self.state = self.root / "rig.sqlite"
        self.config = self.root / "agents.json"
        self.requests = queue.Queue()
        self.authorization = queue.Queue()
        self.responses = queue.Queue()
        self.partial = threading.Event()
        self.release = threading.Event()
        self.addCleanup(self.release.set)
        fixture = self

        class Model(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_POST(self):
                body = json.loads(self.rfile.read(int(self.headers["content-length"])))
                fixture.assertTrue(body["stream"])
                fixture.authorization.put(self.headers.get("Authorization"))
                fixture.requests.put(body)
                if body["messages"][-1].get("content") == "hold":
                    fixture.release.wait(TIMEOUT)
                try:
                    message = fixture.responses.get_nowait()
                except queue.Empty:
                    message = {"role": "assistant", "content": "response"}
                if message.get("overflow"):
                    self.send_error(413)
                    return
                reason = "tool_calls" if message.get("tool_calls") else "stop"
                for index, call in enumerate(message.get("tool_calls", [])):
                    call["index"] = index
                data = (
                    b"data: "
                    + json.dumps(
                        {
                            "id": "test",
                            "object": "chat.completion.chunk",
                            "created": 1,
                            "model": "fixture",
                            "choices": [
                                {"index": 0, "delta": message, "finish_reason": reason}
                            ],
                            "usage": {
                                "prompt_tokens": 8,
                                "completion_tokens": 4,
                                "total_tokens": 12,
                            },
                        }
                    ).encode()
                    + b"\n\ndata: [DONE]\n\n"
                )
                prefix = b""
                if body["messages"][-1].get("content") == "pause stream":
                    first = json.loads(data.split(b"\n", 1)[0].removeprefix(b"data: "))
                    first.pop("usage")
                    first["choices"][0].update(
                        delta={"content": "private-preview"}, finish_reason=None
                    )
                    prefix = b"data: " + json.dumps(first).encode() + b"\n\n"
                try:
                    self.send_response(200)
                    self.send_header("Content-Type", "text/event-stream")
                    self.send_header("Content-Length", str(len(prefix) + len(data)))
                    self.end_headers()
                    if prefix:
                        self.wfile.write(prefix)
                        self.wfile.flush()
                        fixture.partial.set()
                        fixture.release.wait(TIMEOUT)
                    self.wfile.write(data)
                except (BrokenPipeError, ConnectionResetError):
                    pass

        server = ThreadingHTTPServer(("127.0.0.1", 0), Model)
        self.server = server
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.config.write_text(
            json.dumps(
                {
                    "agents": {
                        "review": {
                            "backend": {
                                "kind": "native",
                                "model": {
                                    "provider": "openai",
                                    "model": "fixture",
                                    "api_key_env": "TEAMMATES_ACP_CONFIG",
                                    "base_url": f"http://127.0.0.1:{server.server_port}/v1",
                                },
                                "instructions": "Review.",
                            },
                            "allow_read_file": True,
                            "allow_drafts": True,
                        }
                    }
                }
            )
        )
        self.client = self.connect()

    def connect(self, meta=None):
        client = Client(
            agent_config=self.config,
            endpoint=["rig", "--profile-key", "review", "--state", str(self.state)],
        )
        self.addCleanup(client.close)
        init = client.request(
            "initialize",
            {
                "protocolVersion": 2,
                "info": {"name": "editor", "version": "1"},
                "capabilities": {"_meta": meta or {}},
            },
        )
        self.assertIn("session", init["capabilities"])
        return client

    def prompt(self, session, text, key=None):
        return self.client.start(
            "session/prompt",
            {
                "sessionId": session,
                "prompt": [{"type": "text", "text": text}],
                "idempotencyKey": key,
            },
        )

    def replay(self, session):
        self.client.request(
            "session/resume",
            {
                "sessionId": session,
                "cwd": str(self.root),
                "mcpServers": [],
                "replayFrom": {"type": "start"},
            },
        )
        seen = [
            frame["params"]["update"]
            for frame in self.client.observed
            if frame.get("method") == "session/update"
            and frame["params"]["sessionId"] == session
        ]
        self.assertEqual(
            [update["sessionUpdate"] for update in seen[-2:]],
            ["replay_complete", "state_update"],
        )
        self.assertEqual(seen[-1]["state"], "idle")
        if "stopReason" in seen[-1]:
            self.assertEqual(self.client.idle(session), seen[-1])
        return seen

    def test_catalog_limits_check_output_and_compact_before_sending(self):
        config = json.loads(self.config.read_text())
        model = config["agents"]["review"]["backend"]["model"]
        model["model"] = "gpt-4o"
        for maximum in (16385, 1024):
            self.client.close()
            model["max_tokens"] = maximum
            self.config.write_text(json.dumps(config))
            self.client = self.connect()
            session = self.client.new_session(self.root)
            if maximum == 16385:
                stopped = self.client.finish(
                    session, self.prompt(session, "output too large")
                )
                self.assertEqual(stopped["stopReason"], "error")
                self.assertTrue(self.requests.empty())
                continue
            # Each exchange fits alone. Three together exceed the catalog window.
            for letter in "ab":
                stopped = self.client.finish(
                    session, self.prompt(session, letter * 180000)
                )
                self.assertEqual(stopped["stopReason"], "end_turn")
                self.requests.get(timeout=TIMEOUT)
            stopped = self.client.finish(session, self.prompt(session, "c" * 180000))
            self.assertEqual(stopped["stopReason"], "end_turn")
            summary, resumed = [self.requests.get(timeout=TIMEOUT) for _ in range(2)]
            self.assertIn("a" * 100, json.dumps(summary))
            self.assertNotIn("b" * 100, json.dumps(summary))
            self.assertNotIn("a" * 100, json.dumps(resumed))
            for letter in "bc":
                self.assertIn(letter * 100, json.dumps(resumed))
            self.assertTrue(self.requests.empty())

    def test_context_overflow_compacts_private_projection_and_replays_original(self):
        self.client.close()
        self.client = self.connect({"teammates/thread_event": True})
        session = self.client.new_session(self.root)
        old = "old material " * 100
        for prompt in (old, "recent exchange"):
            self.client.response(self.prompt(session, prompt))["result"]
            self.assertEqual(self.client.idle(session)["stopReason"], "end_turn")
            self.requests.get(timeout=TIMEOUT)
        self.responses.put({"overflow": True})
        self.responses.put({"role": "assistant", "content": "private checkpoint"})
        self.responses.put({"role": "assistant", "content": "final answer"})
        accepted = self.client.response(self.prompt(session, "current prompt"))[
            "result"
        ]
        self.assertEqual(self.client.idle(session)["stopReason"], "end_turn")
        original, summary, resumed = [
            self.requests.get(timeout=TIMEOUT) for _ in range(3)
        ]
        self.assertIn(old, json.dumps(original))
        self.assertIn(old, json.dumps(summary))
        self.assertFalse(summary.get("tools"))
        for text in ("recent exchange", "current prompt"):
            self.assertNotIn(text, json.dumps(summary))
            self.assertIn(text, json.dumps(resumed))
        self.assertNotIn(old, json.dumps(resumed))
        self.assertIn("private checkpoint", json.dumps(resumed))
        events = [
            m["params"]
            for m in self.client.observed
            if m.get("method") == "_teammates/thread_event"
            and m["params"]["messageId"] == accepted["messageId"]
        ]
        self.assertEqual(
            [
                (e["attempt"], e["source_end"])
                for e in events
                if e["kind"] == "compacting"
            ],
            [(2, 2)],
        )
        self.assertNotIn("private checkpoint", json.dumps(self.client.observed))
        self.client.close()
        self.client = self.connect()
        replay = json.dumps(self.replay(session))
        self.assertIn(old, replay)
        self.assertIn("final answer", replay)
        self.assertNotIn("private checkpoint", replay)
        self.assertTrue(self.requests.empty())

        self.client.close()
        self.client = self.connect()
        self.assertEqual(json.dumps(self.replay(session)), replay)
        self.assertTrue(self.requests.empty())
        with sqlite3.connect(self.state) as db:
            self.assertEqual(
                db.execute("SELECT source_end,summary FROM rig_checkpoints").fetchall(),
                [(2, "private checkpoint")],
            )
        self.assertEqual(
            self.client.finish(session, self.prompt(session, "continue"))["stopReason"],
            "end_turn",
        )
        continued = json.dumps(self.requests.get(timeout=TIMEOUT))
        self.assertIn("private checkpoint", continued)
        self.assertNotIn(old, continued)
        self.assertIn("final answer", continued)

    def test_history_retry_and_replay(self):
        session = self.client.new_session(self.root)
        empty = self.client.new_session(self.root)
        first = self.prompt(session, "first", "submission")
        receipt = self.client.response(first)["result"]
        self.assertEqual(self.client.idle(session)["stopReason"], "end_turn")
        self.requests.get(timeout=TIMEOUT)
        self.client.finish(session, self.prompt(session, "second"))
        second = self.requests.get(timeout=TIMEOUT)
        self.assertEqual(
            [item["content"] for item in second["messages"][-3:]],
            ["first", "response", "second"],
        )
        self.client.request("session/close", {"sessionId": session})
        self.client.close()
        self.client = self.connect()
        self.assertEqual(len(self.client.request("session/list", {})["sessions"]), 2)
        self.assertEqual(len(self.replay(empty)), 2)
        seen = self.replay(session)
        self.assertEqual(len(seen), 6)
        self.assertEqual(seen[0]["messageId"], receipt["messageId"])
        self.assertEqual(
            self.client.response(self.prompt(session, "first", "submission"))["result"],
            receipt,
        )
        self.assertTrue(self.requests.empty())

    def test_failed_continuation_discards_working_history_but_keeps_receipt(self):
        session = self.client.new_session(self.root)
        for identifier, name in [
            ("private-call", "read_file"),
            ("bad-call", "unknown"),
        ]:
            self.responses.put(
                {
                    "role": "assistant",
                    "content": "speculative text",
                    "tool_calls": [
                        {
                            "id": identifier,
                            "type": "function",
                            "function": {"name": name, "arguments": "{}"},
                        }
                    ],
                }
            )
        receipt = self.client.response(self.prompt(session, "accepted", "key"))[
            "result"
        ]
        self.assertEqual(self.client.idle(session)["stopReason"], "error")
        first = self.requests.get(timeout=TIMEOUT)
        follow = self.requests.get(timeout=TIMEOUT)
        self.assertEqual(follow["messages"][:-2], first["messages"])
        assistant, result = follow["messages"][-2:]
        # With no advertised tools Rig renders the denied exchange as text.
        self.assertEqual((assistant["role"], result["role"]), ("assistant", "user"))
        self.assertIn("speculative text", assistant["content"])
        self.assertIn("read_file", assistant["content"])
        self.assertIn("permission_denied", result["content"])
        self.assertEqual(
            self.client.response(self.prompt(session, "duplicate", "key"))["result"],
            receipt,
        )
        self.assertTrue(self.requests.empty())
        self.assertEqual(
            self.client.finish(session, self.prompt(session, "next"))["stopReason"],
            "end_turn",
        )
        warm = self.requests.get(timeout=TIMEOUT)["messages"]
        self.assertEqual(len(warm), 2)
        self.assertEqual(
            [part["text"] for part in warm[-1]["content"]], ["accepted", "next"]
        )
        self.client.close()
        self.client = self.connect()
        replay = self.replay(session)
        self.assertEqual(replay[0]["messageId"], receipt["messageId"])
        self.assertEqual(len(replay), 5)
        self.client.finish(session, self.prompt(session, "resumed"))
        cold = self.requests.get(timeout=TIMEOUT)["messages"]
        self.assertEqual(cold[:-2], warm)
        self.assertEqual(
            [part["content"] for part in cold[-2:]], ["response", "resumed"]
        )
        for private in (
            "private-call",
            "bad-call",
            "speculative text",
            "permission_denied",
        ):
            self.assertNotIn(private, json.dumps([warm, cold, replay]))

    def test_full_fifo_and_retry_limits_preserve_accepted_receipts(self):
        session = self.client.new_session(self.root)
        receipt = self.client.response(self.prompt(session, "hold", "accepted"))[
            "result"
        ]
        self.requests.get(timeout=TIMEOUT)
        held = [self.prompt(session, "queued", f"queued-{i}") for i in range(64)]
        retries = [self.prompt(session, "retry", "queued-0") for _ in range(63)]
        for key, message in [
            ("overflow", "Session queue full"),
            ("queued-0", "Too many pending retries"),
        ]:
            error = self.client.response(self.prompt(session, "blocked", key))["error"]
            self.assertEqual((error["code"], error["message"]), (-32000, message))
        self.assertEqual(
            self.client.response(self.prompt(session, "duplicate", "accepted"))[
                "result"
            ],
            receipt,
        )
        withdrawn = retries.pop()
        self.client.notification("$/cancel_request", {"requestId": withdrawn})
        self.assertEqual(self.client.response(withdrawn)["error"]["code"], -32800)
        retries.append(self.prompt(session, "retry", "queued-0"))
        self.client.notification("session/cancel", {"sessionId": session})
        for queued in held + retries:
            self.assertEqual(self.client.response(queued)["error"]["code"], -32800)
        self.assertEqual(self.client.idle(session)["stopReason"], "cancelled")
        self.assertTrue(self.requests.empty())
        self.assertEqual(
            self.client.response(self.prompt(session, "retry", "accepted"))["result"],
            receipt,
        )
        self.assertEqual(
            self.client.finish(session, self.prompt(session, "next", "queued-0"))[
                "stopReason"
            ],
            "end_turn",
        )
        request = self.requests.get(timeout=TIMEOUT)
        self.assertEqual(
            [block["text"] for block in request["messages"][-1]["content"]],
            ["hold", "next"],
        )
        self.release.set()
        self.client.close()
        self.client = self.connect()
        replay = self.replay(session)
        messages = [entry for entry in replay if "messageId" in entry]
        self.assertEqual(len(messages), 3)
        self.assertEqual(messages[0]["messageId"], receipt["messageId"])

    def test_queued_retry_runs_once_after_the_preceding_turn(self):
        session = self.client.new_session(self.root)
        accepted = self.client.response(self.prompt(session, "hold"))["result"]
        self.requests.get(timeout=TIMEOUT)
        queued = self.prompt(session, "second", "next")
        retry = self.prompt(session, "second", "next")
        self.assertEqual(len(self.client.request("session/list", {})["sessions"]), 1)
        self.assertTrue(self.requests.empty())
        self.release.set()
        self.assertEqual(self.client.idle(session)["stopReason"], "end_turn")
        receipt = self.client.response(queued)["result"]
        self.assertNotEqual(receipt, accepted)
        self.assertEqual(self.client.response(retry)["result"], receipt)
        self.assertEqual(self.client.idle(session)["stopReason"], "end_turn")
        request = self.requests.get(timeout=TIMEOUT)
        self.assertEqual(
            [message["content"] for message in request["messages"][-3:]],
            ["hold", "response", "second"],
        )
        self.assertTrue(self.requests.empty())

    def test_saved_model_requires_explicit_authorized_selection(self):
        opened = self.client.request(
            "session/new", {"cwd": str(self.root), "mcpServers": []}
        )
        session = opened["sessionId"]
        option = opened["configOptions"][0]
        allowed = option["currentValue"]
        self.assertEqual(str(uuid.UUID(allowed)), allowed)
        self.assertNotIn("TEAMMATES_ACP_CONFIG", json.dumps(option))
        self.assertNotIn("127.0.0.1", json.dumps(option))
        self.client.close()
        stale = str(uuid.uuid4())
        for saved in (stale, None):
            with sqlite3.connect(self.state) as database:
                database.execute(
                    "UPDATE rig_sessions SET model_id=? WHERE id=?", (saved, session)
                )
            self.client = self.connect()
            resumed = self.client.request(
                "session/resume",
                {"sessionId": session, "cwd": str(self.root), "mcpServers": []},
            )
            selection = resumed["configOptions"][0]
            self.assertEqual(selection["currentValue"], saved or "unset")
            self.assertIn(allowed, [v["value"] for v in selection["options"]])
            blocked = self.client.response(self.prompt(session, "blocked", "same"))
            self.assertEqual(blocked["error"]["code"], -32602)
            choice = {"sessionId": session, "configId": "model", "type": "id"}
            rejected = self.client.start(
                "session/set_config_option", dict(choice, value=stale)
            )
            self.assertEqual(self.client.response(rejected)["error"]["code"], -32602)
            self.assertTrue(self.requests.empty())
            selected = self.client.request(
                "session/set_config_option", dict(choice, value=allowed)
            )
            self.assertEqual(selected["configOptions"], [option])
            self.client.close()
            with sqlite3.connect(self.state) as database:
                self.assertEqual(
                    database.execute("SELECT model_id FROM rig_sessions").fetchone(),
                    (allowed,),
                )
                self.assertEqual(
                    database.execute("SELECT count(*) FROM rig_messages").fetchone(),
                    (0,),
                )
        self.client = self.connect()
        self.replay(session)
        finished = self.client.finish(session, self.prompt(session, "accepted", "same"))
        self.assertEqual(finished["stopReason"], "end_turn")
        self.assertEqual(self.requests.get(timeout=TIMEOUT)["model"], "fixture")

    def test_upgraded_transcript_replays_offline_without_inferred_success(self):
        from unittest.mock import patch

        self.client.close()
        variable = "TEAMMATES_UPGRADE_" + uuid.uuid4().hex
        config = json.loads(self.config.read_text())
        config["agents"]["review"]["backend"]["model"]["api_key_env"] = variable
        self.config.write_text(json.dumps(config))
        with patch.dict(os.environ, {variable: "upgrade-fixture-secret"}):
            self.client = self.connect()
        session = self.client.new_session(self.root)
        receipt = self.client.response(self.prompt(session, "original", "key"))[
            "result"
        ]
        self.assertEqual(self.client.idle(session)["stopReason"], "end_turn")
        self.requests.get(timeout=TIMEOUT)
        self.client.close()
        self.server.shutdown()
        self.server.server_close()

        # Reconstruct the pre-turn schema with real wire records and the
        # current profile scope. Historical adjacency cannot prove success.
        original = self.state
        self.state = self.root / "upgrade.sqlite"
        with sqlite3.connect(self.state) as database:
            database.execute("ATTACH DATABASE ? AS source", (str(original),))
            database.executescript("""
                CREATE TABLE rig_sessions(id TEXT PRIMARY KEY, scope TEXT NOT NULL,
                    cwd TEXT NOT NULL, model_id TEXT);
                CREATE TABLE rig_messages(id TEXT PRIMARY KEY,
                    session TEXT NOT NULL REFERENCES rig_sessions(id),
                    submission TEXT, body TEXT NOT NULL, UNIQUE(session, submission));
                INSERT INTO rig_sessions SELECT id,scope,cwd,model_id FROM source.rig_sessions;
                INSERT INTO rig_messages SELECT id,session,submission,body
                    FROM source.rig_messages ORDER BY position;
            """)
        database.close()
        for _ in range(2):
            self.client = self.connect({"teammates/thread_event": {"version": 99}})
            replay = self.replay(session)
            self.assertEqual(len(replay), 4)
            self.assertEqual(replay[0]["messageId"], receipt["messageId"])
            self.assertEqual(
                [update["content"][0]["text"] for update in replay[:2]],
                ["original", "response"],
            )
            self.assertNotIn("stopReason", replay[-1])
            self.assertEqual(
                self.client.response(self.prompt(session, "retry", "key"))["result"],
                receipt,
            )
            self.client.close()
        with sqlite3.connect(self.state) as database:
            self.assertEqual(
                database.execute("PRAGMA integrity_check").fetchone(), ("ok",)
            )
            self.assertEqual(
                database.execute("SELECT status,answer FROM rig_turns").fetchall(),
                [("unknown", None)],
            )
            self.assertEqual(
                database.execute("SELECT count(*) FROM rig_effects").fetchone(), (0,)
            )
        self.assertNotIn(b"upgrade-fixture-secret", self.state.read_bytes())

    def test_model_credentials_are_live_only(self):
        from unittest.mock import patch

        self.client.close()
        config = json.loads(self.config.read_text())
        variable = "TEAMMATES_TEST_MODEL_" + uuid.uuid4().hex
        config["agents"]["review"]["backend"]["model"]["api_key_env"] = variable
        self.config.write_text(json.dumps(config))
        with patch.dict(os.environ, {variable: "first-credential"}):
            self.client = self.connect()
        session = self.client.new_session(self.root)
        self.client.finish(session, self.prompt(session, "first"))
        self.requests.get(timeout=TIMEOUT)
        self.assertEqual(
            self.authorization.get(timeout=TIMEOUT), "Bearer first-credential"
        )
        self.client.close()
        self.client = self.connect()
        self.assertEqual(len(self.client.request("session/list", {})["sessions"]), 1)
        self.replay(session)
        failed = self.client.finish(session, self.prompt(session, "no key"))
        self.assertEqual(failed["stopReason"], "error")
        self.assertTrue(self.requests.empty())
        self.client.close()
        with patch.dict(os.environ, {variable: "second-credential"}):
            self.client = self.connect()
        self.replay(session)
        self.client.finish(session, self.prompt(session, "second"))
        self.requests.get(timeout=TIMEOUT)
        self.assertEqual(
            self.authorization.get(timeout=TIMEOUT), "Bearer second-credential"
        )
        self.client.close()
        self.assertNotIn(b"-credential", self.state.read_bytes())

    def test_disconnect_drops_running_and_pending_work_without_replay(self):
        session = self.client.new_session(self.root)
        receipt = self.client.response(self.prompt(session, "hold", "active"))["result"]
        self.requests.get(timeout=TIMEOUT)
        self.prompt(session, "queued", "pending")
        self.prompt(session, "retry", "pending")
        # The receipt is a barrier for the preceding queued requests.
        retried = self.client.response(self.prompt(session, "retry", "active"))
        self.assertEqual(retried["result"], receipt)
        self.client.close()
        self.assertEqual(self.client.process.returncode, 0, self.client.errors)
        self.release.set()
        self.client = self.connect()
        replay = self.replay(session)
        self.assertEqual(
            [u["messageId"] for u in replay if "messageId" in u], [receipt["messageId"]]
        )
        self.assertTrue(self.requests.empty())
        finished = self.client.finish(
            session, self.prompt(session, "replacement", "pending")
        )
        self.assertEqual(finished["stopReason"], "end_turn")
        body = self.requests.get(timeout=TIMEOUT)
        self.assertEqual(
            [b["text"] for b in body["messages"][-1]["content"]],
            ["hold", "replacement"],
        )

    def test_interrupted_prompt_replays_without_another_model_call(self):
        session = self.client.new_session(self.root)
        receipt = self.client.response(self.prompt(session, "hold", "crash"))["result"]
        self.requests.get(timeout=TIMEOUT)
        self.client.process.kill()
        self.client.close()
        self.release.set()
        self.client = self.connect()
        replay = self.replay(session)
        self.assertEqual(len(replay), 3)
        self.assertEqual(replay[0]["messageId"], receipt["messageId"])
        self.assertEqual(
            self.client.response(self.prompt(session, "hold", "crash"))["result"],
            receipt,
        )
        self.assertTrue(self.requests.empty())

    def test_concurrent_sessions_and_withdrawal(self):
        first = self.client.new_session(self.root)
        second = self.client.new_session(self.root)
        self.client.response(self.prompt(first, "hold"))["result"]
        self.requests.get(timeout=TIMEOUT)
        queued = self.prompt(first, "withdraw")
        self.client.notification("$/cancel_request", {"requestId": queued})
        self.assertEqual(self.client.response(queued)["error"]["code"], -32800)
        self.assertEqual(
            self.client.finish(second, self.prompt(second, "other"))["stopReason"],
            "end_turn",
        )
        self.requests.get(timeout=TIMEOUT)
        held = self.prompt(first, "queued")
        self.client.request("session/close", {"sessionId": first})
        self.assertEqual(self.client.response(held)["error"]["code"], -32800)
        self.assertEqual(self.client.idle(first)["stopReason"], "cancelled")
        self.release.set()
        self.assertTrue(self.requests.empty())

    def provider(self, delegated=False):
        command = [
            "provider",
            "--db",
            str(self.root / "workspace.sqlite"),
            "--root",
            str(self.root),
        ]
        if delegated:
            command.append("--delegated")
        client = Client(endpoint=command)
        self.addCleanup(client.close)
        client.initialize()
        return client

    def scoped_workspace(self):
        self.journal = {"client_instance_id": str(uuid.uuid4())}
        editor = self.provider()
        editor.request("_teammates/workspace.attach", self.journal)
        document = editor.request(
            "_teammates/document.open",
            {"path": "file.rs", "text": "before", "op_id": str(uuid.uuid4())},
        )
        captured = editor.request(
            "_teammates/document.capture",
            dict(
                document_id=document["document_id"],
                frontiers=document["frontiers"],
                profile_key="review",
                name="Reviewer",
            ),
        )
        editor.close()
        self.delegate = self.provider(delegated=True)
        self.delegate.request(
            "_teammates/workspace.attach", {"grant": captured["grant"]}
        )
        self.client.close()
        config = json.loads(self.config.read_text())
        config["agents"]["review"]["tool_permissions"] = {
            "default": "deny",
            "tools": {
                "read_file": {"default": "confirm"},
                "propose_edit": {"default": "allow"},
            },
        }
        self.config.write_text(json.dumps(config))
        self.client = self.connect(
            {
                "teammates/workspace": {"version": 1, "methods": ["document.read"]},
                "teammates/candidate": {"version": 1, "methods": ["candidate.stage"]},
            }
        )
        session = self.client.new_session(self.root)
        self.document = document
        return session, captured["source"]

    def begin_scoped_read(self, session, source):
        self.responses.put(
            {
                "role": "assistant",
                "content": None,
                "tool_calls": [
                    {
                        "id": "read",
                        "type": "function",
                        "function": {"name": "read_file", "arguments": "{}"},
                    }
                ],
            }
        )
        first = self.client.start(
            "session/prompt",
            {
                "sessionId": session,
                "prompt": [{"type": "text", "text": "Review"}],
                "_meta": {"teammates": {"source": source}},
            },
        )
        self.client.response(first)["result"]
        self.requests.get(timeout=TIMEOUT)
        return self.client.permission()

    def test_recovery_at_audit_and_owner_boundaries_never_dispatches(self):
        for committed in (False, True):
            with self.subTest(committed=committed):
                session, source = self.scoped_workspace()
                permission = self.begin_scoped_read(session, source)
                if committed:
                    self.client.decide(permission, "allow-once")
                    callback = self.client.wait(
                        lambda frame: frame.get("method") == "_teammates/document.read"
                    )
                    params = callback["params"].copy()
                    params.pop("sessionId")
                    result = self.delegate.request(callback["method"], params)
                    self.assertIn("read_receipt", result)
                    # Crash with the owner committed but the callback still unanswered.
                self.client.process.kill()
                self.client.close()
                previous = None
                for _ in range(2):
                    self.client = self.connect()
                    replay = self.replay(session)
                    self.assertEqual(len(replay), 3)
                    self.assertEqual(
                        replay[-1]["error"]["message"],
                        "unresolved_effect" if committed else "interrupted",
                    )
                    if previous is not None:
                        self.assertEqual(replay, previous)
                    previous = replay
                    self.assertFalse(
                        any(
                            frame.get("method")
                            in (
                                "session/request_permission",
                                "_teammates/document.read",
                                "_teammates/candidate.stage",
                            )
                            for frame in self.client.observed
                        )
                    )
                    self.assertTrue(self.requests.empty())
                    self.client.close()
                with sqlite3.connect(self.state) as db:
                    row = db.execute(
                        "SELECT status, json_extract(usage,'$.totals.calls') FROM rig_turns WHERE message=?",
                        (previous[0]["messageId"],),
                    ).fetchone()
                    self.assertEqual(row, ("interrupted", 1))
                    self.assertEqual(
                        db.execute(
                            "SELECT count(*) FROM rig_effects WHERE message=? AND receipt IS NULL",
                            (previous[0]["messageId"],),
                        ).fetchone(),
                        (int(committed),),
                    )
                self.delegate.close()

    def test_revocation_while_permission_is_pending_fences_late_approval(self):
        session, source = self.scoped_workspace()
        permission = self.begin_scoped_read(session, source)
        # The standalone provider holds the exclusive sidecar lock. Inject the
        # committed revocation while its delegated connection is still live.
        db = sqlite3.connect(self.root / "workspace.sqlite")
        self.addCleanup(db.close)
        with db:
            revoked = db.execute(
                "UPDATE workspace_reviews SET state='revoked' WHERE source_id=? AND state='issued'",
                (source["source_id"],),
            )
            self.assertEqual(revoked.rowcount, 1)
        self.client.decide(permission, "allow-once")
        callback = self.client.wait(
            lambda frame: frame.get("method") == "_teammates/document.read"
        )
        params = callback["params"].copy()
        self.assertEqual(params.pop("sessionId"), session)
        denied = self.delegate.response(self.delegate.start(callback["method"], params))
        self.assertIn("error", denied)
        self.assertNotIn("before", json.dumps(denied))
        self.client.send(
            {"jsonrpc": "2.0", "id": callback["id"], "error": denied["error"]}
        )
        self.assertEqual(self.client.idle(session)["stopReason"], "error")
        self.assertTrue(self.requests.empty())

    def test_delegated_reads_reject_substituted_checkout_or_body(self):
        session, source = self.scoped_workspace()
        for field in ("workspace_id", "source_id", "path", "content_hash", "text"):
            self.client.decide(self.begin_scoped_read(session, source), "allow-once")
            callback = self.client.wait(
                lambda frame: frame.get("method") == "_teammates/document.read"
            )
            result = dict(
                source=source.copy(), text="before", read_receipt=str(uuid.uuid4())
            )
            if field == "text":
                result["text"] = "outside contents"
            else:
                result["source"][field] = str(uuid.uuid4())
            self.client.send({"jsonrpc": "2.0", "id": callback["id"], "result": result})
            self.assertEqual(self.client.idle(session)["stopReason"], "error")
            self.assertTrue(self.requests.empty())
        self.assertNotIn("outside contents", json.dumps(self.client.observed))

    def test_delegated_receipt_cannot_cross_submissions(self):
        session, source = self.scoped_workspace()
        self.client.decide(self.begin_scoped_read(session, source), "allow-once")
        callback = self.client.wait(
            lambda frame: frame.get("method") == "_teammates/document.read"
        )
        params = callback["params"].copy()
        params.pop("sessionId")
        read = self.delegate.request(callback["method"], params)
        self.client.send({"jsonrpc": "2.0", "id": callback["id"], "result": read})
        self.assertEqual(self.client.idle(session)["stopReason"], "end_turn")
        self.requests.get(timeout=TIMEOUT)
        self.responses.put(
            {
                "role": "assistant",
                "content": None,
                "tool_calls": [
                    {
                        "id": "draft",
                        "type": "function",
                        "function": {
                            "name": "propose_patch",
                            "arguments": json.dumps({"text": "replacement"}),
                        },
                    }
                ],
            }
        )
        prompt = self.client.start(
            "session/prompt",
            {
                "sessionId": session,
                "prompt": [{"type": "text", "text": "Stage using last turn"}],
                "_meta": {"teammates": {"source": source}},
            },
        )
        self.assertEqual(self.client.finish(session, prompt)["stopReason"], "end_turn")
        self.requests.get(timeout=TIMEOUT)
        followup = self.requests.get(timeout=TIMEOUT)
        self.assertEqual(
            json.loads(followup["messages"][-1]["content"]),
            {"error": "prior_read_required"},
        )
        self.assertNotIn(read["read_receipt"], json.dumps(followup))
        self.assertFalse(
            any(
                frame.get("method") == "_teammates/candidate.stage"
                for frame in self.client.observed
            )
        )

    def test_invalid_checkout_paths_leave_text_only_access(self):
        session, source = self.scoped_workspace()
        for path in ("../outside.rs", "/outside.rs", "src/../file.rs", ""):
            prompt = self.client.start(
                "session/prompt",
                {
                    "sessionId": session,
                    "prompt": [{"type": "text", "text": "Review"}],
                    "_meta": {"teammates": {"source": dict(source, path=path)}},
                },
            )
            self.assertEqual(
                self.client.finish(session, prompt)["stopReason"], "end_turn"
            )
            request = self.requests.get(timeout=TIMEOUT)
            self.assertFalse(request.get("tools"))
            self.assertNotIn(source["source_id"], json.dumps(request))

    def test_closing_permission_wait_cancels_queued_prompt_and_fences_late_approval(
        self,
    ):
        session, source = self.scoped_workspace()
        permission = self.begin_scoped_read(session, source)
        queued = self.prompt(session, "must not run")
        self.client.request("session/close", {"sessionId": session})
        self.assertEqual(self.client.response(queued)["error"]["code"], -32800)
        self.assertEqual(self.client.idle(session)["stopReason"], "cancelled")
        self.client.decide(permission, "allow-once")
        self.client.request("session/list", {})
        self.assertFalse(
            any(
                frame.get("method") == "_teammates/document.read"
                for frame in self.client.observed
            )
        )
        self.assertTrue(self.requests.empty())

    def test_scoped_workspace_review(self):
        session, source = self.scoped_workspace()

        def tool(identifier, name, **arguments):
            return {
                "id": identifier,
                "type": "function",
                "function": {"name": name, "arguments": json.dumps(arguments)},
            }

        self.responses.put(
            {
                "role": "assistant",
                "content": None,
                "tool_calls": [
                    tool("overreach", "read_file", document_id=source["document_id"]),
                    tool("read", "read_file"),
                    tool("early", "propose_patch", text="bad"),
                ],
            }
        )
        self.responses.put(
            {
                "role": "assistant",
                "content": None,
                "tool_calls": [
                    tool("forged", "propose_patch", text="bad", read_receipt="forged"),
                    tool("draft", "propose_patch", text="reviewed"),
                ],
            }
        )
        prompt = self.client.start(
            "session/prompt",
            {
                "sessionId": session,
                "prompt": [{"type": "text", "text": "Review this file"}],
                "_meta": {"teammates": {"source": source}},
            },
        )

        def forward(method):
            callback = self.client.wait(lambda frame: frame.get("method") == method)
            params = callback["params"].copy()
            self.assertEqual(params.pop("sessionId"), session)
            result = self.delegate.request(method, params)
            self.client.send({"jsonrpc": "2.0", "id": callback["id"], "result": result})
            return params, result

        first = self.requests.get(timeout=TIMEOUT)
        schemas = {
            tool["function"]["name"]: tool["function"]["parameters"]
            for tool in first["tools"]
        }
        self.assertEqual(list(schemas), ["read_file", "propose_patch"])
        self.assertEqual(schemas["read_file"].get("properties", {}), {})
        self.assertEqual(schemas["read_file"].get("required", []), [])
        self.assertEqual(set(schemas["propose_patch"]["properties"]), {"text"})
        self.assertEqual(schemas["propose_patch"]["required"], ["text"])
        for schema in schemas.values():
            self.assertIs(schema["additionalProperties"], False)

        self.client.decide(self.client.permission(), "allow-once")
        _, read = forward("_teammates/document.read")
        params, staged = forward("_teammates/candidate.stage")
        self.assertEqual(
            params, {"read_receipt": read["read_receipt"], "text": "reviewed"}
        )
        self.assertEqual(self.client.finish(session, prompt)["stopReason"], "end_turn")
        for method in (
            "session/request_permission",
            "_teammates/document.read",
            "_teammates/candidate.stage",
        ):
            self.assertEqual(
                sum(frame.get("method") == method for frame in self.client.observed),
                1,
                method,
            )

        def results():
            request = self.requests.get(timeout=TIMEOUT)
            self.assertNotIn(read["read_receipt"], json.dumps(request))
            return {
                message["tool_call_id"]: json.loads(message["content"])
                for message in request["messages"]
                if message["role"] == "tool"
            }

        reads = results()
        self.assertEqual(reads["overreach"], {"error": "invalid_arguments"})
        self.assertEqual(reads["read"], {"text": "before"})
        self.assertEqual(reads["early"], {"error": "prior_read_required"})
        drafts = results()
        self.assertEqual(drafts["forged"], {"error": "invalid_patch"})
        self.assertEqual(drafts["draft"], staged)
        self.delegate.close()
        editor = self.provider()
        editor.request("_teammates/workspace.attach", self.journal)
        review = {"candidate_id": staged["candidate_id"], "digest": staged["digest"]}
        self.assertEqual(
            editor.request(
                "_teammates/candidate.read", {"candidate_id": staged["candidate_id"]}
            )["candidate"]["text"],
            "reviewed",
        )
        original = editor.request(
            "_teammates/document.read",
            dict(
                document_id=self.document["document_id"],
                frontiers=self.document["frontiers"],
            ),
        )
        self.assertEqual(original["text"], "before")
        editor.request("_teammates/candidate.seal", review)
        receipt = editor.request(
            "_teammates/candidate.commit",
            dict(
                **review,
                expected_frontiers=self.document["frontiers"],
                op_id=str(uuid.uuid4()),
            ),
        )
        self.assertEqual(receipt["document"]["text"], "reviewed")

    def test_documented_native_exchange(self):
        self.client.close()
        self.client = Client(
            agent_config=self.config,
            endpoint=["rig", "--profile-key", "review", "--state", str(self.state)],
        )
        self.addCleanup(self.client.close)
        guide = (
            Path(__file__).resolve().parents[1] / "docs/acp-provider.md"
        ).read_text()
        example = (
            guide.split("## Standalone native session", 1)[1]
            .split("```jsonl\n", 1)[1]
            .split("```", 1)[0]
        )
        session = None
        methods = []
        for line in example.splitlines():
            frame = json.loads(line)
            method = frame["method"]
            methods.append(method)
            params = frame["params"]
            if params.get("cwd") == "/project":
                params["cwd"] = str(self.root)
            if params.get("sessionId") == "SESSION":
                self.assertIsNotNone(session)
                params["sessionId"] = session
            self.client.send(frame)
            result = self.client.response(frame["id"])["result"]
            if method == "session/new":
                session = result["sessionId"]
            if method == "session/prompt":
                self.assertEqual(self.client.idle(session)["stopReason"], "end_turn")
                progress = [
                    m["params"]["messageId"]
                    for m in self.client.observed
                    if m.get("method") == "_teammates/thread_event"
                ]
                self.assertEqual(set(progress), {result["messageId"]})
        self.assertEqual(
            methods, ["initialize", "session/new", "session/prompt", "session/close"]
        )
        self.assertEqual(self.requests.qsize(), 1)

    def test_progress_requires_explicit_negotiation_and_precedes_terminal(self):
        for capability in (False, {"version": 1}, True):
            self.client.close()
            self.client = self.connect({"teammates/thread_event": capability})
            session = self.client.new_session(self.root)
            accepted = self.client.response(self.prompt(session, "hello"))["result"]
            self.assertEqual(self.client.idle(session)["stopReason"], "end_turn")
            frames = [
                m
                for m in self.client.observed
                if m.get("method") == "_teammates/thread_event"
            ]
            if capability is not True:
                self.assertFalse(frames)
                continue
            self.assertTrue(frames)
            for frame in frames:
                self.assertNotIn("id", frame)
                event = frame["params"]
                self.assertEqual(event["sessionId"], session)
                self.assertEqual(event["messageId"], accepted["messageId"])
                self.assertEqual(event["attempt"], 1)
                self.assertNotIn("response", json.dumps(event))
            text = [f["params"] for f in frames if f["params"]["kind"] == "text"]
            self.assertEqual(text[-1]["bytes"], len("response"))
            self.assertTrue(text[-1]["complete"])
            self.assertEqual(frames[-1]["params"]["kind"], "usage")
            self.assertEqual(frames[-1]["params"]["total"], 12)
            self.assertEqual(
                sum(
                    m.get("params", {}).get("update", {}).get("sessionUpdate")
                    == "agent_message"
                    for m in self.client.observed
                ),
                1,
            )

    def test_cancel_mid_stream_never_commits_a_late_answer(self):
        self.client.close()
        self.client = self.connect({"teammates/thread_event": True})
        session = self.client.new_session(self.root)
        accepted = self.client.response(self.prompt(session, "pause stream", "once"))[
            "result"
        ]
        update = self.client.wait(
            lambda m: m.get("method") == "_teammates/thread_event"
        )
        self.assertEqual(update["params"]["messageId"], accepted["messageId"])
        self.assertEqual(update["params"]["bytes"], len("private-preview"))
        self.assertFalse(update["params"]["complete"])
        self.assertNotIn("private-preview", json.dumps(update))
        self.assertTrue(self.partial.wait(TIMEOUT))
        self.requests.get(timeout=TIMEOUT)
        self.client.notification("session/cancel", {"sessionId": session})
        self.assertEqual(self.client.idle(session)["stopReason"], "cancelled")
        self.release.set()
        self.assertEqual(
            self.client.response(self.prompt(session, "retry", "once"))["result"],
            accepted,
        )
        self.client.request("session/close", {"sessionId": session})
        self.client.close()
        self.client = self.connect()
        updates = self.replay(session)
        self.assertEqual(
            [u["messageId"] for u in updates if "messageId" in u],
            [accepted["messageId"]],
        )
        self.assertTrue(self.requests.empty())

    def test_failed_answer_commit_cannot_publish_success(self):
        session = self.client.new_session(self.root)
        with sqlite3.connect(self.state) as database:
            database.execute(
                """CREATE TRIGGER fail_answer BEFORE INSERT ON rig_messages
                   WHEN NEW.submission IS NULL
                   BEGIN SELECT RAISE(ABORT, 'fixture abort'); END"""
            )
        accepted = self.client.response(self.prompt(session, "first", "once"))["result"]
        stopped = self.client.idle(session)
        self.assertEqual(stopped["stopReason"], "error")
        self.assertEqual(stopped["error"]["message"], "answer_commit_failed")
        self.requests.get(timeout=TIMEOUT)
        self.assertEqual(
            self.client.response(self.prompt(session, "retry", "once"))["result"],
            accepted,
        )
        with sqlite3.connect(self.state) as database:
            self.assertEqual(
                database.execute("SELECT id FROM rig_messages").fetchall(),
                [(accepted["messageId"],)],
            )
            database.execute("DROP TRIGGER fail_answer")
        self.assertEqual(
            self.client.finish(session, self.prompt(session, "second", "two"))[
                "stopReason"
            ],
            "end_turn",
        )
        request = self.requests.get(timeout=TIMEOUT)
        self.assertEqual(
            [b["text"] for b in request["messages"][-1]["content"]], ["first", "second"]
        )
        self.assertTrue(self.requests.empty())

    def test_cancel_while_waiting_for_callback(self):
        self.client.close()
        self.client = self.connect({"teammates/model_event": True})
        session = self.client.new_session(self.root)
        self.client.response(self.prompt(session, "never sent"))["result"]
        event = self.client.wait(
            lambda frame: frame.get("method") == "_teammates/model_event"
        )
        self.client.notification("session/cancel", {"sessionId": session})
        self.assertEqual(self.client.idle(session)["stopReason"], "cancelled")
        self.client.send({"jsonrpc": "2.0", "id": event["id"], "result": None})
        self.client.request("session/close", {"sessionId": session})
        self.assertTrue(self.requests.empty())

    def test_chat_compatibility_boundary(self):
        chat = self.client
        for method in [
            "agent.start",
            "annotation.assign",
            "run.start",
            "permission.respond",
            "workspace.record",
            "access.grant",
            "proposal.commit",
            "candidate.seal",
            "source.read",
        ]:
            response = chat.response(chat.start("_teammates/" + method, {}))
            self.assertEqual(response["error"]["code"], -32601)

    def test_negotiation_and_session_scope(self):
        self.client.close()
        client = Client(
            agent_config=self.config,
            endpoint=["rig", "--profile-key", "review", "--state", str(self.state)],
        )
        self.addCleanup(client.close)

        def rejected(method, **params):
            response = client.response(client.start(method, params))
            self.assertIn("error", response)
            return response["error"]["code"]

        self.assertEqual(rejected("session/list"), -32600)
        info = {"name": "editor", "version": "1"}
        self.assertEqual(
            rejected("initialize", protocolVersion=65536, info=info, capabilities={}),
            -32602,
        )
        self.assertEqual(
            rejected("initialize", protocolVersion=1, info=info, capabilities={}),
            -32022,
        )
        negotiated = client.request(
            "initialize", dict(protocolVersion=3, info=info, capabilities={})
        )
        self.assertEqual(negotiated["protocolVersion"], 2)
        self.assertEqual(
            rejected("initialize", protocolVersion=2, info=info, capabilities={}),
            -32602,
        )
        self.assertEqual(rejected("session/load"), -32601)
        self.assertEqual(rejected("session/new", cwd="relative", mcpServers=[]), -32602)
        server = dict(
            type="stdio", name="unapproved", command="/bin/false", args=[], env=[]
        )
        self.assertEqual(
            rejected("session/new", cwd=str(self.root), mcpServers=[server]), -32602
        )
        session = client.new_session(self.root)
        other = str(self.root.parent)
        self.assertEqual(client.request("session/list", {"cwd": other})["sessions"], [])
        rejected("session/resume", sessionId=session, cwd=other, mcpServers=[])
        for unknown in ("provider/opaque:session", str(uuid.uuid4())):
            rejected(
                "session/resume", sessionId=unknown, cwd=str(self.root), mcpServers=[]
            )
        rejected("session/list", cursor="missing")
        self.assertTrue(self.requests.empty())

    def test_prompt_metadata_cannot_grant_workspace_access(self):
        session = self.client.new_session(self.root)
        source = self.root / "secret.rs"
        source.write_text("private editor content")
        turn = self.client.start(
            "session/prompt",
            {
                "sessionId": session,
                "prompt": [{"type": "text", "text": "Review."}],
                "_meta": {
                    "teammates": {
                        "execution_label": "writer",
                        "path": str(source),
                        "allow_drafts": True,
                        "allow_read_file": True,
                    }
                },
            },
        )
        self.client.finish(session, turn)
        request = self.requests.get(timeout=TIMEOUT)
        self.assertFalse(request.get("tools"))
        self.assertNotIn(source.read_text(), json.dumps(request))
        self.assertEqual(source.read_text(), "private editor content")

    def test_rig_endpoint_rejects_external_agents_before_opening_state(self):
        state = self.root / "external.db"
        config = Path(__file__).with_name("agents.json")
        result = subprocess.run(
            [BINARY, "rig", "--profile-key", "review", "--state", state],
            env=dict(os.environ, TEAMMATES_ACP_CONFIG=str(config)),
            capture_output=True,
            input=b"",
            timeout=TIMEOUT,
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertIn(b"requires a native backend", result.stderr)
        self.assertFalse(state.exists())

    def test_unknown_agent_is_explicit(self):
        result = subprocess.run(
            [BINARY, "rig", "--profile-key", "missing", "--state", self.state],
            env=dict(os.environ, TEAMMATES_ACP_CONFIG=str(self.config)),
            capture_output=True,
            input=b"",
            timeout=TIMEOUT,
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertIn(b"missing", result.stderr)


if __name__ == "__main__":
    unittest.main()
