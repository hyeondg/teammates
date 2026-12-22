#!/usr/bin/env python3
"""Black-box tests for the real Teammates JSONL service; only loopback model fixtures are used.

Build the sidecar first, then run ``python3 tests/protocol.py``. Set
TEAMMATES_BIN to exercise another built executable. Each child uses an isolated agent configuration.
"""

from __future__ import annotations

import hashlib
import http.client
import json
import os
from pathlib import Path
import queue
import select
import socket
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import unittest
import uuid


def scheduled_task_id(occurrence):
    key = b"teammates:task:occurrence:v1\0" + uuid.UUID(occurrence).bytes
    raw = bytearray(hashlib.sha256(key).digest()[:16])
    raw[6] = (raw[6] & 15) | 128
    raw[8] = (raw[8] & 63) | 128
    return str(uuid.UUID(bytes=bytes(raw)))


def fixture_uuid(label):
    return str(uuid.uuid5(uuid.NAMESPACE_URL, label))


def stdio_backend(mode):
    return dict(
        kind="stdio",
        executable=str(Path(__file__).with_name("acp_agent.py").resolve()),
        args=[mode],
    )


REPOSITORY = Path(__file__).resolve().parents[1]
BINARY = Path(
    os.environ.get("TEAMMATES_BIN", REPOSITORY / "target/debug/teammates")
).resolve()
AUTOMATION = Path(
    os.environ.get("TEAMMATES_AUTOMATION_BIN", BINARY.with_name("teammates-automation"))
).resolve()
TIMEOUT = 10.0


INITIALIZE = {
    "protocolVersion": 2,
    "info": {"name": "test-client", "version": "1"},
    "capabilities": {},
}


def job_request(identifier, method, params):
    return dict(jsonrpc="2.0", id=identifier, method=method, params=params)


def job_response(value):
    assert value["jsonrpc"] == "2.0" and "v" not in value, value
    if "method" in value:
        assert "id" not in value
        assert value["method"].startswith("_teammates/jobs.")
    if "error" in value:
        error = value["error"]
        assert isinstance(error["code"], int)
        if isinstance(error.get("data"), dict) and "code" in error["data"]:
            error["code"] = error["data"]["code"]
    return value


class Client:
    """Pipe client with bounded reads and a queue shared with one reader thread."""

    def __init__(
        self,
        root: Path,
        database: Path,
        treesitter_config: Path | None = None,
        *,
        acp_config: Path | None = None,
        binary: Path = BINARY,
        workspace_socket: Path | None = None,
    ) -> None:
        environment = os.environ.copy()
        environment["TEAMMATES_ACP_CONFIG"] = str(
            acp_config or Path(__file__).with_name("agents.json").resolve()
        )
        environment["TEAMMATES_TEST_KEY"] = "private-fixture-key"
        self.plan = database.with_suffix(".fixture.json")
        environment["TEAMMATES_FIXTURE_PLAN"] = str(self.plan)
        command = [str(binary), "serve", "--db", str(database), "--root", str(root)]
        if binary == AUTOMATION:
            command.remove("serve")
            if workspace_socket:
                command.extend(["--workspace-socket", str(workspace_socket)])
        if treesitter_config is not None:
            command.extend(["--treesitter-config", str(treesitter_config)])
        self.process = subprocess.Popen(
            command,
            cwd=root,
            env=environment,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            encoding="utf-8",
            bufsize=1,
        )
        self.incoming: queue.Queue[tuple[str, object]] = queue.Queue()
        self.pending: list[dict] = []
        self.stderr_lines: list[str] = []
        self.next_id = 0
        self.closed = False
        self.stdout_reader = threading.Thread(target=self._read_stdout, daemon=True)
        self.stderr_reader = threading.Thread(target=self._read_stderr, daemon=True)
        self.jobs = binary == AUTOMATION
        self.stdout_reader.start()
        self.stderr_reader.start()
        if self.jobs:
            initialized = self.request("initialize", INITIALIZE)
            assert initialized["protocolVersion"] == 2
            assert (
                initialized["capabilities"]["_meta"]["teammates/jobs"]["version"] == 1
            )

    def _read_stdout(self) -> None:
        assert self.process.stdout is not None
        try:
            for line in self.process.stdout:
                message = json.loads(line)
                if not isinstance(message, dict):
                    raise AssertionError(
                        f"protocol output is not an object: {message!r}"
                    )
                self.incoming.put(("message", message))
        except Exception as error:
            self.incoming.put(("error", error))
        finally:
            self.incoming.put(("eof", None))

    def _read_stderr(self) -> None:
        assert self.process.stderr is not None
        for line in self.process.stderr:
            self.stderr_lines.append(line)

    def _diagnostics(self) -> str:
        return "".join(self.stderr_lines[-40:]) or "(stderr is empty)"

    def _next(self, timeout: float) -> dict:
        try:
            kind, value = self.incoming.get(timeout=max(timeout, 0.001))
        except queue.Empty as error:
            raise TimeoutError(
                f"timed out waiting for Teammates\n{self._diagnostics()}"
            ) from error
        if kind != "message":
            raise AssertionError(
                f"Teammates output ended unexpectedly ({kind}: {value!r}); "
                f"exit={self.process.poll()}\n{self._diagnostics()}"
            )
        assert isinstance(value, dict)
        if self.jobs:
            return job_response(value)
        if value.get("v") != 1:
            raise AssertionError(f"unexpected protocol version: {value!r}")
        return value

    def wait_for(self, predicate, timeout: float = TIMEOUT) -> dict:
        for index, message in enumerate(self.pending):
            if predicate(message):
                return self.pending.pop(index)
        deadline = time.monotonic() + timeout
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError(
                    f"expected Teammates response did not arrive\n{self._diagnostics()}"
                )
            message = self._next(remaining)
            if predicate(message):
                return message
            self.pending.append(message)

    def request_raw(
        self, method: str, params: dict | None = None, *, request_id: str | None = None
    ) -> dict:
        self.next_id += 1
        identifier = request_id or f"request-{self.next_id}"
        envelope = (
            job_request(identifier, method, params or {})
            if self.jobs
            else {"v": 1, "id": identifier, "method": method, "params": params or {}}
        )
        assert self.process.stdin is not None
        try:
            # Stable framing is intentional: repeated request IDs below resend
            # byte-identical requests, as required by the connection cache.
            self.process.stdin.write(
                json.dumps(envelope, sort_keys=True, separators=(",", ":")) + "\n"
            )
            self.process.stdin.flush()
        except (BrokenPipeError, OSError) as error:
            raise AssertionError(
                f"cannot write to Teammates\n{self._diagnostics()}"
            ) from error
        return self.wait_for(lambda message: message.get("id") == identifier)

    def request(self, method: str, params: dict | None = None) -> dict:
        response = self.request_raw(method, params)
        if "error" in response:
            raise AssertionError(f"{method} unexpectedly failed: {response['error']!r}")
        return response["result"]

    def event(self, name: str, run_id: str, timeout: float = TIMEOUT) -> dict:
        message = self.wait_for(
            lambda item: (
                item.get("method") == name
                and (
                    item.get("params", {}).get("run_id")
                    or item.get("params", {}).get("id")
                )
                == run_id
            ),
            timeout,
        )
        return message["params"]

    def close(self, *, kill: bool = False) -> None:
        if self.closed:
            return
        self.closed = True
        if kill and self.process.poll() is None:
            self.process.kill()
        elif self.process.stdin is not None:
            try:
                self.process.stdin.close()
            except OSError:
                pass
        try:
            self.process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            self.process.kill()
            self.process.wait(timeout=5)
        self.stdout_reader.join(timeout=1)
        self.stderr_reader.join(timeout=1)
        for stream in (self.process.stdin, self.process.stdout, self.process.stderr):
            if stream is not None:
                try:
                    stream.close()
                except OSError:
                    pass


class AgentFixture(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.root = Path(folder.name)
        self.listener = socket.create_server(("127.0.0.1", 0))
        self.addCleanup(self.listener.close)
        self.listener.settimeout(TIMEOUT)
        profile = {
            "backend": {
                "kind": "native",
                "model": {
                    "provider": "openai",
                    "model": "fixture",
                    "base_url": f"http://127.0.0.1:{self.listener.getsockname()[1]}/v1",
                    "api_key_env": "TEAMMATES_TEST_KEY",
                },
                "instructions": "Review edits.",
            },
            "allow_read_file": True,
            "allow_read_context": True,
        }
        self.config = self.root / "agents.json"
        self.config.write_text(
            json.dumps(
                {
                    "agents": {
                        "review": dict(
                            profile,
                            name="Code Reviewer",
                            allow_drafts=True,
                            allow_schedules=True,
                            peers=["reader", "writer"],
                            subagents=["writer"],
                        ),
                        "writer": dict(
                            profile,
                            allow_drafts=True,
                            peers=["reader"],
                            subagents=["reader"],
                            accept_handoffs_from=["review"],
                        ),
                        "reader": profile,
                    }
                }
            )
        )
        self.connect()
        self.document = self.workspace.request(
            "document.open",
            {"op_id": fixture_uuid("open"), "path": "demo.rs", "text": "pinned\n"},
        )
        self.file = self.document["document_id"]
        self.start = dict(
            op_id=fixture_uuid("start"),
            profile_key="review",
            thread_id=self.workspace.request("thread.read")["thread_id"],
            frontiers=self.document["frontiers"],
            document_id=self.file,
            prompt="Review the latest edit.",
        )
        self.read = self.call("r", "read_file", document_id=self.file)
        self.memory = self.call("m", "memory_for_file", document_id=self.file)

    def call(self, identifier, tool, **arguments):
        return {
            "id": identifier,
            "type": "function",
            "function": {"name": tool, "arguments": json.dumps(arguments)},
        }

    def draft(self, receipt):
        return self.call(
            "d",
            "propose_patch",
            read_receipt=receipt,
            text="fixed\n",
            reason="Clarify intent",
        )

    def begin(self, **overrides):
        self.handle = self.client.request(
            "_teammates/jobs.submit", dict(self.start, **overrides)
        )
        self.scope = {field: self.handle[field] for field in ("run_id", "thread_id")}

    def receive(self, path="/v1/chat/completions", auth="Authorization"):
        stream, _ = self.listener.accept()
        self.addCleanup(stream.close)
        stream.settimeout(TIMEOUT)
        with stream.makefile("rb") as reader:
            self.assertEqual(reader.readline().split()[:2], [b"POST", path.encode()])
            headers = http.client.parse_headers(reader)
            for key in ["Authorization", "x-api-key", "x-goog-api-key"]:
                value = (
                    "Bearer private-fixture-key"
                    if key == "Authorization"
                    else "private-fixture-key"
                )
                self.assertEqual(headers[key], value if auth == key else None)
            request = json.loads(reader.read(int(headers["Content-Length"])))
        if auth != "x-goog-api-key":
            self.assertTrue(request["stream"])
        self.stream = stream
        return request

    def respond(self, *calls, answer="Review complete."):
        message = {"role": "assistant", "content": answer}
        if calls:
            message.update(content=None, tool_calls=calls)
        for index, call in enumerate(message.get("tool_calls", [])):
            call["index"] = index
        body = (
            b"data: "
            + json.dumps(
                {
                    "id": "chatcmpl-test",
                    "object": "chat.completion.chunk",
                    "created": 1,
                    "model": "fixture",
                    "choices": [
                        {
                            "index": 0,
                            "delta": message,
                            "finish_reason": "tool_calls" if calls else "stop",
                        }
                    ],
                    "usage": {
                        "prompt_tokens": 7,
                        "completion_tokens": 4,
                        "total_tokens": 11,
                    },
                }
            ).encode()
            + b"\n\ndata: [DONE]\n\n"
        )
        self.stream.sendall(
            f"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {len(body)}\r\nConnection: close\r\n\r\n".encode()
            + body
        )
        self.stream.close()

    def results(self):
        request = self.receive()
        return {
            message["tool_call_id"]: json.loads(message["content"])
            for message in request["messages"]
            if message["role"] == "tool"
        }

    def finish(self, status="completed"):
        while True:
            event = self.client.event("_teammates/jobs.progress", self.scope["run_id"])
            if event["kind"].startswith("run."):
                self.assertEqual(event["kind"], "run." + status)
                break
        return self.client.request("_teammates/jobs.get", self.scope)

    def events(self):
        events = []
        cursor = "0"
        while True:
            page = self.client.request(
                "_teammates/jobs.events",
                dict(self.scope, after_sequence=cursor, limit=2),
            )
            events.extend(page["events"])
            if page["done"]:
                return events
            self.assertNotEqual(page["next_sequence"], cursor)
            cursor = page["next_sequence"]

    def ask(self, identifier="one", recipient="reader"):
        return self.call(
            identifier,
            "message",
            profile_key=recipient,
            question="Check " + identifier,
        )

    def spawn(self, identifier="child"):
        return self.call(
            identifier,
            "spawn_agent",
            profile_key="writer",
            name="Patch Author",
            task="Draft a smaller fix.",
        )

    def get_children(self):
        return self.client.request("_teammates/jobs.get", self.scope)["dependents"]

    def schedule(self, **options):
        self.parent = dict(thread_id=self.start["thread_id"])
        params = dict(
            self.parent,
            op_id=fixture_uuid("schedule"),
            profile_key="review",
            document_id=self.file,
            template_id="reliability",
            trigger=dict(kind="interval", every_seconds=3600),
            expected_revision=0,
        )
        params.update(options)
        plan = self.client.request("_teammates/jobs.responsibility.set", params)
        self.assertFalse(plan["active"])
        self.assertEqual(
            self.client.request("_teammates/jobs.responsibility.set", params), plan
        )
        self.identity = dict(self.parent, responsibility_id=plan["responsibility_id"])
        return plan

    def control(self, action, plan, **options):
        params = dict(
            self.identity,
            op_id=fixture_uuid(action + str(plan["revision"])),
            expected_revision=plan["revision"],
        )
        params.update(options)
        return self.client.request("_teammates/jobs.responsibility." + action, params)

    def schedule_events(self, after=0):
        return self.client.request(
            "_teammates/jobs.responsibility.events", dict(self.identity, after=after)
        )["items"]


class AgentTaskTests(AgentFixture):
    def connect(self):
        from shared import WorkspaceClient

        path = self.root / "owner.sock"
        database = self.root / "state"
        self.owner = subprocess.Popen(
            [BINARY, "serve", "--db", database, "--root", self.root, "--socket", path]
        )
        self.addCleanup(self.owner.wait, 5)
        self.addCleanup(self.owner.terminate)
        self.workspace = WorkspaceClient(path, "editor", server=self.owner)
        self.addCleanup(self.workspace.close)
        self.hello = self.workspace.hello
        self.client = Client(
            self.root,
            database,
            binary=AUTOMATION,
            workspace_socket=path,
            acp_config=self.config,
        )
        self.addCleanup(self.client.close)
        self.automation = self.client.request(
            "_teammates/jobs.attach",
            dict(
                client_instance_id=fixture_uuid("editor"),
                workspace_id=self.hello["workspace_id"],
                stream_id=self.hello["stream_id"],
            ),
        )
        self.assertIn("agent_tasks", self.automation["capabilities"])
        self.assertEqual(
            self.client.request("_teammates/jobs.agents")["agents"],
            ["reader", "review", "writer"],
        )

    def disconnect(self, kill=False):
        self.client.close(kill=kill)
        self.workspace.close()
        self.owner.terminate()
        self.owner.wait(5)

    def test_actor_policy_confirm_is_one_shot_and_path_bound(self):
        self.disconnect()
        config = json.loads(self.config.read_text())
        config["agents"]["review"]["tool_permissions"] = {
            "default": "deny",
            "tools": {"read_file": {"always_confirm": [{"pattern": r"^DEMO\.rs$"}]}},
        }
        self.config.write_text(json.dumps(config))
        self.connect()
        self.begin()
        tools = self.receive()["tools"]
        self.assertEqual([tool["function"]["name"] for tool in tools], ["read_file"])
        self.respond(self.read, self.memory)
        event = self.client.event("_teammates/jobs.permission", self.scope["run_id"])
        self.assertEqual((event["tool"], event["target"]), ("read_file", "demo.rs"))
        self.assertFalse(self.get_children())
        response = dict(request_id=event["request_id"], decision="allow_once")
        self.client.request("_teammates/jobs.decide", response)
        self.assertEqual(
            self.client.request_raw("_teammates/jobs.decide", response)["error"][
                "code"
            ],
            "permission_denied",
        )
        result = self.results()
        self.assertEqual(result["r"]["text"], "pinned\n")
        self.assertEqual(result["m"]["error"], "permission_denied")
        self.respond(self.call("another", "read_file", document_id=self.file))
        another = self.client.event("_teammates/jobs.permission", self.scope["run_id"])
        self.client.request(
            "_teammates/jobs.decide",
            dict(request_id=another["request_id"], decision="deny"),
        )
        self.assertEqual(self.results()["another"]["error"], "permission_denied")
        self.respond()
        self.finish()

    def test_cancel_fences_a_pending_permission(self):
        self.disconnect()
        config = json.loads(self.config.read_text())
        config["agents"]["review"]["tool_permissions"] = {}
        self.config.write_text(json.dumps(config))
        self.connect()
        self.begin()
        self.receive()
        self.respond(self.read)
        event = self.client.event("_teammates/jobs.permission", self.scope["run_id"])
        self.client.request(
            "_teammates/jobs.cancel",
            dict(self.scope, op_id=fixture_uuid("stop"), generation="0"),
        )
        late = self.client.request_raw(
            "_teammates/jobs.decide",
            dict(request_id=event["request_id"], decision="allow_once"),
        )
        self.assertEqual(late["error"]["code"], "permission_denied")
        self.assertFalse(any(item["kind"] == "tool.result" for item in self.events()))

    def test_spawn_inherits_confirm_and_cannot_bypass_parent_deny(self):
        self.disconnect()
        config = json.loads(self.config.read_text())
        config["agents"]["review"]["tool_permissions"] = {
            "default": "allow",
            "tools": {
                "spawn_agent": {"default": "confirm"},
                "read_file": {"default": "confirm"},
                "read_context": {"default": "deny"},
            },
        }
        self.config.write_text(json.dumps(config))
        self.connect()
        self.begin(limits={"max_delegations": 1})
        self.receive()
        self.respond(self.spawn())
        event = self.client.event("_teammates/jobs.permission", self.scope["run_id"])
        self.assertEqual((event["tool"], event["target"]), ("spawn_agent", "writer"))
        self.assertFalse(self.get_children())
        self.client.request(
            "_teammates/jobs.decide",
            dict(request_id=event["request_id"], decision="allow_once"),
        )
        self.receive()
        self.respond(self.read, self.memory)
        child = self.get_children()[0]
        event = self.client.event("_teammates/jobs.permission", child["run_id"])
        self.assertEqual(event["tool"], "read_file")
        self.client.request(
            "_teammates/jobs.decide",
            dict(request_id=event["request_id"], decision="allow_once"),
        )
        result = self.results()
        self.assertEqual(result["r"]["text"], "pinned\n")
        self.assertEqual(result["m"]["error"], "permission_denied")
        self.respond()
        self.results()
        self.respond()
        self.finish()

    def test_no_grants_denies_fabricated_calls(self):
        self.disconnect()
        config = json.loads(self.config.read_text())
        reader = config["agents"]["reader"]
        del reader["allow_read_file"], reader["allow_read_context"]
        self.config.write_text(json.dumps(config))
        self.connect()
        self.begin(profile_key="reader")
        request = self.receive()
        self.assertFalse(request.get("tools"))
        self.assertNotIn(self.file, json.dumps(request))
        self.assertNotIn("pinned", json.dumps(request))
        self.respond(
            self.read, self.memory, self.draft("forged"), self.spawn(), self.ask()
        )
        self.assertNotIn("pinned", json.dumps(self.receive()))
        denied = [
            event["payload"]["result"]
            for event in self.events()
            if event["kind"] == "tool.result"
        ]
        self.assertEqual(len(denied), 5)
        for result in denied:
            self.assertEqual(result["error"], "permission_denied")
        self.assertEqual(self.get_children(), [])
        self.respond()
        self.assertNotIn("draft", self.finish())

    def test_spawn_cannot_expand_parent_reads(self):
        self.disconnect()
        config = json.loads(self.config.read_text())
        del config["agents"]["review"]["allow_read_context"]
        self.config.write_text(json.dumps(config))
        self.connect()
        self.begin(limits={"max_delegations": 1})
        self.receive()
        self.respond(self.spawn())
        tools = self.receive()["tools"]
        self.assertEqual(
            [tool["function"]["name"] for tool in tools], ["read_file", "propose_patch"]
        )
        self.respond(self.read, self.memory)
        results = self.results()
        self.assertEqual(results["r"]["text"], "pinned\n")
        self.assertEqual(results["m"]["error"], "permission_denied")
        self.respond()
        self.results()
        self.respond()
        self.finish()

    def test_parallel_peers_reply_out_of_order_replay_and_keep_scope(self):
        self.begin(limits={"max_delegations": 2})
        first = self.receive()
        self.assertIn("agent_coordination", self.automation["capabilities"])
        self.assertIn("message", [tool["function"]["name"] for tool in first["tools"]])
        self.respond(self.ask(), self.ask("two", "writer"))
        # Hold both HTTP responses until the owner has dispatched both workers.
        streams = {}
        for _ in range(2):
            request = self.receive()
            self.assertEqual(
                [t["function"]["name"] for t in request["tools"]],
                ["read_file", "memory_for_file"],
            )
            self.assertNotIn(self.start["prompt"], json.dumps(request))
            question = request["messages"][-1]["content"]
            streams[question] = self.stream
        self.assertEqual(set(streams), {"Check one", "Check two"})
        links = self.get_children()
        self.assertEqual([link["profile_key"] for link in links], ["reader", "writer"])
        self.assertTrue(
            all(
                link["thread_id"] == self.scope["thread_id"]
                and link["status"] == "running"
                for link in links
            )
        )
        self.assertEqual(self.workspace.request("thread.children")["items"], [])
        self.stream = streams["Check two"]
        self.respond(self.draft("untrusted"), self.spawn())
        denied = self.results()
        self.assertEqual(
            [item["error"] for item in denied.values()],
            ["permission_denied", "permission_denied"],
        )
        self.respond(answer="Answer two")
        self.client.wait_for(
            lambda message: (
                message.get("method") == "_teammates/jobs.progress"
                and message["params"]["run_id"] == links[1]["run_id"]
                and message["params"]["kind"] == "run.completed"
            )
        )
        self.stream = streams["Check one"]
        self.respond(answer="Answer one")
        replies = self.results()
        self.assertEqual(list(replies), ["one", "two"])
        self.assertEqual(
            [reply["answer"] for reply in replies.values()],
            ["Answer one", "Answer two"],
        )
        self.respond(self.ask(), self.ask("third"))
        replay = self.results()
        self.assertEqual(replay["one"], replies["one"])
        self.assertEqual(replay["third"]["error"], "budget_exceeded")
        self.respond()
        view = self.finish()
        self.assertEqual(len(view["dependents"]), 2)
        self.assertEqual(
            [
                event["payload"]["call_id"]
                for event in self.events()
                if event["kind"] == "tool.result"
            ],
            ["two", "one", "third"],
        )
        self.disconnect()
        self.connect()
        self.assertEqual(self.client.request("_teammates/jobs.get", self.scope), view)
        self.assertIn("error", self.client.request_raw("session.list"))

    def test_subagent_has_isolated_version_and_reviewed_attribution(self):
        self.begin(limits={"max_delegations": 1}, delegate_drafts_only=True)
        self.assertNotIn(
            "propose_patch", [t["function"]["name"] for t in self.receive()["tools"]]
        )
        self.workspace.request(
            "document.rename",
            dict(
                document_id=self.file,
                op_id=fixture_uuid("rename"),
                observed_frontiers=self.start["frontiers"],
                path="moved.rs",
            ),
        )
        self.respond(self.spawn())
        request = self.receive()
        self.assertEqual(
            [tool["function"]["name"] for tool in request["tools"]],
            ["read_file", "memory_for_file", "propose_patch"],
        )
        child = self.get_children()[0]
        self.assertNotEqual(child["task_id"], self.handle["task_id"])
        self.assertTrue(child["execution_label"].startswith("subagent:"))
        self.assertEqual(child["profile_key"], "writer")
        self.assertEqual(child["actor"]["name"], "Patch Author")
        self.assertEqual(child["execution_label"], "subagent:" + child["actor"]["id"])
        self.assertEqual(uuid.UUID(child["actor"]["id"]).version, 4)
        self.assertEqual(child["actor"]["parent_id"], self.handle["actor"]["id"])
        self.assertEqual(child["actor"]["kind"], "agent")
        self.assertEqual(
            set(child["actor"]), {"kind", "id", "parent_id", "name", "grants"}
        )
        self.assertTrue(child["actor"]["grants"]["allow_drafts"])
        self.assertEqual(
            self.workspace.request("thread.children")["items"][0]["actor"],
            self.handle["actor"],
        )
        self.assertNotEqual(child["thread_id"], self.scope["thread_id"])
        recent = self.workspace.request("thread.list")["items"]
        self.assertEqual(
            [entry["thread_id"] for entry in recent], [self.scope["thread_id"]]
        )
        all_threads = self.workspace.request(
            "thread.list", dict(include_subagents=True)
        )["items"]
        delegated = next(
            entry for entry in all_threads if entry["thread_id"] == child["thread_id"]
        )
        self.assertEqual(delegated["kind"], "subagent")
        self.assertEqual(delegated["parent_id"], self.scope["thread_id"])
        child_scope = dict(thread_id=child["thread_id"], run_id=child["run_id"])
        self.assertEqual(
            self.client.request("_teammates/jobs.get", child_scope)["parent"]["run_id"],
            self.scope["run_id"],
        )
        self.respond(self.read)
        pinned = self.results()["r"]
        self.assertEqual(
            (pinned["frontiers"], pinned["path"]), (child["frontiers"], "demo.rs")
        )
        self.respond(self.draft(pinned["receipt_id"]))
        proposal = self.results()["d"]["proposal_id"]
        self.respond()
        result = self.results()["child"]
        self.assertEqual(result["proposal_id"], proposal)
        self.assertEqual(result["run_id"], child["run_id"])
        self.assertEqual(result["actor"], child["actor"])
        target = dict(thread_id=self.scope["thread_id"], document_id=self.file)
        self.assertEqual(
            self.workspace.request("integration.list", target)["items"], []
        )
        self.respond(self.spawn())
        self.assertEqual(self.results()["child"], result)
        self.respond()
        self.assertEqual(self.finish()["dependents"][0]["proposal_id"], proposal)
        self.assertEqual(len(self.workspace.request("thread.children")["items"]), 1)
        self.assertEqual(
            self.workspace.request("document.read", dict(document_id=self.file))[
                "text"
            ],
            "pinned\n",
        )
        self.disconnect()
        self.connect()
        inbox = self.workspace.request("integration.list", target)["items"]
        self.assertEqual([item["proposal_id"] for item in inbox], [proposal])
        self.assertEqual(inbox[0]["actor"], child["actor"])
        source = dict(target, source_thread_id=child["thread_id"], proposal_id=proposal)
        candidate = self.workspace.request("integration.prepare", source)
        self.assertEqual(
            (candidate["text"], candidate["path"]), ("fixed\n", "moved.rs")
        )
        self.assertEqual(candidate["draft"]["parent"]["run_id"], self.scope["run_id"])
        self.workspace.request("integration.commit", self.verify(candidate))
        history = self.workspace.request(
            "thread.history", self.workspace.request("thread.read")
        )["items"]
        self.assertEqual(history[-1]["task_id"], child["task_id"])
        self.assertEqual(history[-1]["after"]["actor"], child["actor"])

    def test_cancelling_child_fences_pending_draft_and_returns_a_denial(self):
        self.begin(limits={"max_delegations": 1})
        self.receive()
        self.respond(self.spawn())
        self.receive()
        self.respond(self.read)
        receipt = self.results()["r"]["receipt_id"]
        child = self.get_children()[0]
        cancel = dict(
            thread_id=child["thread_id"],
            run_id=child["run_id"],
            generation="0",
            op_id=fixture_uuid("revoke"),
        )
        self.client.request("_teammates/jobs.cancel", cancel)
        try:
            self.respond(self.draft(receipt))
        except (BrokenPipeError, ConnectionResetError):
            pass
        self.assertEqual(self.results()["child"]["error"], "dependent_cancelled")
        self.respond()
        self.assertEqual(self.finish()["dependents"][0]["status"], "cancelled")
        self.assertNotIn("draft", self.client.request("_teammates/jobs.get", cancel))
        self.assertEqual(
            self.workspace.request(
                "integration.list",
                dict(thread_id=self.scope["thread_id"], document_id=self.file),
            )["items"],
            [],
        )

    def test_cancelling_parent_fences_all_live_dependents(self):
        self.begin(limits={"max_delegations": 2})
        self.receive()
        self.respond(self.ask(), self.spawn())
        self.receive()
        self.receive()
        cancel = dict(self.scope, generation="0", op_id=fixture_uuid("cancel-all"))
        self.client.request("_teammates/jobs.cancel", cancel)
        self.assertEqual(
            [link["status"] for link in self.finish("cancelled")["dependents"]],
            ["cancelled", "cancelled"],
        )
        self.disconnect()
        self.connect()
        self.assertEqual(
            [link["generation"] for link in self.get_children()], ["1", "1"]
        )
        self.assertFalse(any(e["kind"] == "tool.result" for e in self.events()))

    def test_restart_during_coordination_interrupts_without_dispatch(self):
        request = dict(self.start, limits={"max_delegations": 1})
        self.begin(limits=request["limits"])
        self.receive()
        self.respond(self.spawn())
        self.receive()
        self.disconnect(kill=True)
        self.connect()
        self.assertEqual(
            self.client.request("_teammates/jobs.submit", request), self.handle
        )
        self.assertEqual(
            self.client.request("_teammates/jobs.get", self.scope)["status"],
            "interrupted",
        )
        self.assertEqual(self.get_children()[0]["status"], "interrupted")
        self.assertEqual(len(self.workspace.request("thread.children")["items"]), 1)
        self.listener.settimeout(0.15)
        with self.assertRaises(TimeoutError):
            self.listener.accept()

    def test_failed_link_insert_rolls_back_fork_and_run(self):
        self.begin(limits={"max_delegations": 1})
        self.receive()
        with sqlite3.connect(self.root / "state") as database:
            database.execute(
                "CREATE TRIGGER fail_link BEFORE INSERT ON task_links BEGIN SELECT RAISE(ABORT,'rollback'); END"
            )
        self.respond(self.spawn())
        self.assertEqual(self.finish("failed")["dependents"], [])
        self.assertEqual(self.workspace.request("thread.children")["items"], [])
        with sqlite3.connect(self.root / "state") as database:
            self.assertEqual(
                database.execute("SELECT count(*) FROM runs").fetchone()[0], 1
            )
        self.assertFalse(any(e["kind"] == "tool.called" for e in self.events()))

    def test_coordination_requires_an_explicit_limit_and_configured_target(self):
        self.begin()
        self.receive()
        self.respond(self.spawn(), self.ask())
        self.assertEqual(
            [v["error"] for v in self.results().values()], ["permission_denied"] * 2
        )
        self.respond()
        self.finish()
        self.assertEqual(
            self.client.request_raw(
                "_teammates/jobs.submit",
                dict(
                    self.start,
                    op_id=fixture_uuid("too-many"),
                    limits={"max_delegations": 4},
                ),
            )["error"]["code"],
            "invalid_params",
        )
        self.begin(op_id=fixture_uuid("check-policy"), limits={"max_delegations": 1})
        self.receive()
        self.respond(
            self.ask("self", "review"),
            self.call(
                "forge",
                "spawn_agent",
                profile_key="writer",
                task="Do it",
                thread_id="outside",
            ),
            self.call("empty", "message", profile_key="writer", question=" "),
            self.call(
                "blank",
                "spawn_agent",
                profile_key="writer",
                name="  ",
                task="Check it",
            ),
        )
        failures = self.results()
        self.assertEqual(
            [item["error"] for item in failures.values()],
            [
                "permission_denied",
                "invalid_arguments",
                "invalid_arguments",
                "invalid_arguments",
            ],
        )
        self.respond()
        self.assertEqual(self.finish()["dependents"], [])
        self.assertEqual(self.workspace.request("thread.children")["items"], [])

    def test_handoff_requires_latest_offer_and_fences_predecessor_and_children(self):
        self.begin(limits={"max_delegations": 1}, delegate_drafts_only=True)
        self.receive()
        self.respond(self.ask())
        self.receive()
        parent = self.client.request("_teammates/jobs.get", self.scope)
        self.assertEqual(parent["waiting_for"], [parent["dependents"][0]["run_id"]])
        request = dict(
            self.scope,
            task_id=self.handle["task_id"],
            revision=0,
            generation="0",
            profile_key="writer",
            op_id=fixture_uuid("offer"),
        )
        self.assertEqual(
            self.client.request_raw(
                "_teammates/jobs.handoff", dict(request, profile_key="reader")
            )["error"]["code"],
            "permission_denied",
        )
        self.assertEqual(
            self.client.request_raw(
                "_teammates/jobs.handoff", dict(request, revision=1)
            )["error"]["code"],
            "stale_generation",
        )
        old = self.client.request("_teammates/jobs.handoff", request)
        self.assertEqual(self.client.request("_teammates/jobs.handoff", request), old)
        offer = self.client.request(
            "_teammates/jobs.handoff", dict(request, op_id=fixture_uuid("replace"))
        )
        self.assertNotEqual(old["offer_id"], offer["offer_id"])
        with sqlite3.connect(self.root / "state") as db:
            events = db.execute(
                "SELECT id FROM events WHERE run_id=? AND kind='task.offered' ORDER BY sequence",
                (request["run_id"],),
            ).fetchall()
            unrelated = db.execute(
                "SELECT id FROM events WHERE run_id=? AND kind='run.started'",
                (request["run_id"],),
            ).fetchone()[0]
        self.assertEqual(events, [(old["offer_id"],), (offer["offer_id"],)])
        self.assertEqual(self.get_children()[0]["status"], "running")
        accept = dict(request, op_id=fixture_uuid("accept"), offer_id=offer["offer_id"])
        for change, error in [
            (dict(offer_id=old["offer_id"]), "stale_offer"),
            (dict(offer_id=unrelated), "stale_offer"),
            (dict(offer_id="invalid"), "invalid_params"),
            (dict(generation="1"), "stale_generation"),
        ]:
            self.assertEqual(
                self.client.request_raw(
                    "_teammates/jobs.accept", dict(accept, **change)
                )["error"]["code"],
                error,
            )
        with sqlite3.connect(self.root / "state") as db:
            db.execute(
                "CREATE TRIGGER fail_accept BEFORE INSERT ON task_commands BEGIN SELECT RAISE(ABORT,'rollback'); END"
            )
        self.assertIn(
            "rollback",
            self.client.request_raw("_teammates/jobs.accept", accept)["error"][
                "message"
            ],
        )
        self.assertEqual(self.get_children()[0]["status"], "running")
        with sqlite3.connect(self.root / "state") as db:
            db.execute("DROP TRIGGER fail_accept")
        successor = self.client.request("_teammates/jobs.accept", accept)
        self.assertEqual(
            self.client.request("_teammates/jobs.accept", accept), successor
        )
        with sqlite3.connect(self.root / "state") as db:
            self.assertEqual(
                db.execute(
                    "SELECT count(*) FROM events WHERE run_id=? AND kind='task.accepted'",
                    (request["run_id"],),
                ).fetchone()[0],
                1,
            )
        self.assertEqual(successor["actor"]["name"], "writer")
        self.assertNotEqual(successor["actor"]["id"], self.handle["actor"]["id"])
        self.assertEqual(
            (successor["profile_key"], successor["task_id"], successor["revision"]),
            ("writer", request["task_id"], 1),
        )
        self.assertEqual(
            self.client.request_raw(
                "_teammates/jobs.accept", dict(accept, op_id=fixture_uuid("late"))
            )["error"]["code"],
            "stale_generation",
        )
        old_run = self.finish("cancelled")
        self.assertEqual(old_run["handoff"]["successor"], successor)
        self.assertEqual(old_run["dependents"][0]["status"], "cancelled")
        self.assertEqual(old_run["waiting_for"], [])
        self.scope = dict(thread_id=successor["thread_id"], run_id=successor["run_id"])
        next_request = self.receive()
        self.assertEqual(next_request["messages"][-1]["content"], self.start["prompt"])
        self.assertEqual(
            [tool["function"]["name"] for tool in next_request["tools"]],
            ["read_file", "memory_for_file"],
        )
        self.respond()
        self.assertEqual(self.finish()["predecessor"]["offer_id"], offer["offer_id"])
        self.disconnect()
        self.connect()
        self.assertEqual(
            self.client.request("_teammates/jobs.accept", accept), successor
        )
        self.assertEqual(
            self.client.request("_teammates/jobs.get", self.scope)["status"],
            "completed",
        )

    def test_cancel_after_subagent_completion_excludes_draft_from_review(self):
        self.begin(limits={"max_delegations": 1}, delegate_drafts_only=True)
        self.receive()
        self.respond(self.spawn())
        self.receive()
        self.respond(self.read)
        self.respond(self.draft(self.results()["r"]["receipt_id"]))
        draft = self.results()["d"]["proposal_id"]
        self.respond()
        child = self.results()["child"]
        self.client.request(
            "_teammates/jobs.cancel",
            dict(self.scope, op_id=fixture_uuid("stop"), generation="0"),
        )
        self.finish("cancelled")
        target = dict(thread_id=self.scope["thread_id"], document_id=self.file)
        self.assertEqual(
            self.workspace.request("integration.list", target)["items"], []
        )
        source = dict(target, source_thread_id=child["thread_id"], proposal_id=draft)
        self.assertEqual(
            self.workspace.request_raw("integration.prepare", source)["error"]["code"],
            "stale_approval",
        )

    def make_overdue(self):
        self.disconnect(kill=True)
        at = int(time.time()) - 10
        with sqlite3.connect(self.root / "state") as database:
            database.execute(
                "UPDATE responsibilities SET next_at=? WHERE id=?",
                (at - 7200, self.identity["responsibility_id"]),
            )
        self.connect()
        return at

    def test_schedule_restart_coalesces_once_and_interrupts_without_retry(self):
        inactive = self.schedule()
        plan = self.control("activate", inactive)
        self.assertGreater(plan["next_at"], int(time.time()))
        at = self.make_overdue()
        model = self.receive()
        self.assertFalse(
            {"message", "spawn_agent", "propose_patch"}
            & {t["function"]["name"] for t in model["tools"]}
        )
        (event,) = self.schedule_events()
        self.assertEqual(
            (event["scheduled_at"], event["coalesced"], event["status"]),
            (at, 2, "running"),
        )
        self.assertEqual(event["run_thread_id"], self.parent["thread_id"])
        self.assertEqual(
            self.client.request("_teammates/jobs.responsibility.get", self.identity)[
                "next_at"
            ],
            at + 3600,
        )
        self.disconnect(kill=True)
        self.connect()
        (final,) = self.schedule_events(event["sequence"])
        self.assertEqual(
            (final["task_id"], final["status"]), (event["task_id"], "interrupted")
        )
        self.assertEqual(
            self.client.request("_teammates/jobs.responsibility.get", self.identity)[
                "last"
            ],
            final,
        )
        self.listener.settimeout(0.15)
        with self.assertRaises(TimeoutError):
            self.listener.accept()

    def test_schedule_denial_blocks_and_feedback_is_revision_bound(self):
        plan = self.control("activate", self.schedule(allow_drafts=True))
        original = self.config.read_text()
        profiles = json.loads(original)
        profiles["agents"]["review"]["allow_schedules"] = False
        self.config.write_text(json.dumps(profiles))
        self.make_overdue()
        denial = self.client.wait_for(
            lambda m: m.get("method") == "_teammates/jobs.schedule_progress"
        )["params"]
        self.assertEqual(
            (denial["status"], denial["denial"], denial["run_id"]),
            ("denied", "permission_denied", None),
        )
        self.assertEqual(self.workspace.request("thread.children")["items"], [])
        self.config.write_text(original)
        self.make_overdue()
        correction = dict(
            occurrence_id=denial["occurrence_id"],
            prompt="Only check cancellation on the pinned branch.",
        )
        revised = self.control("approve_feedback", plan, **correction)
        self.assertEqual(revised["blocked"], "permission_denied")
        self.assertEqual(revised["feedback_from"], denial["occurrence_id"])
        historical = self.client.request(
            "_teammates/jobs.responsibility.get",
            dict(self.identity, revision=plan["revision"]),
        )
        self.assertEqual(historical["prompt"], plan["prompt"])
        self.assertEqual(len(self.schedule_events()), 1)
        self.assertIn(
            "error",
            self.client.request_raw(
                "_teammates/jobs.responsibility.approve_feedback",
                dict(
                    self.identity,
                    op_id=fixture_uuid("replay"),
                    expected_revision=revised["revision"],
                    **correction,
                ),
            ),
        )
        active = self.control("activate", self.control("pause", revised))
        self.assertIsNone(active["blocked"])
        self.make_overdue()
        model = self.receive()
        self.assertIn(correction["prompt"], json.dumps(model["messages"]))
        event = self.schedule_events()[-1]
        self.assertEqual(event["revision"], active["revision"])
        self.assertNotEqual(event["run_thread_id"], self.parent["thread_id"])
        self.scope = dict(thread_id=event["run_thread_id"], run_id=event["run_id"])
        self.respond(self.read)
        self.respond(self.draft(self.results()["r"]["receipt_id"]))
        self.results()
        self.respond()
        result = self.finish()
        self.assertEqual(
            result["responsibility"]["occurrence_id"], event["occurrence_id"]
        )
        self.disconnect()
        self.connect()
        self.assertEqual(
            self.workspace.request("thread.read")["frontiers"], self.start["frontiers"]
        )
        target = dict(self.parent, document_id=self.file)
        (item,) = self.workspace.request("integration.list", target)["items"]
        self.assertEqual(item["proposal_id"], result["draft"]["id"])
        self.assertEqual(item["actor"], result["actor"])
        self.assertEqual(result["actor"]["name"], "Code Reviewer")
        candidate = self.workspace.request(
            "integration.prepare",
            dict(
                target,
                proposal_id=item["proposal_id"],
                source_thread_id=event["run_thread_id"],
            ),
        )
        self.assertEqual(candidate["text"], "fixed\n")
        self.workspace.request("integration.commit", self.verify(candidate))
        self.assertEqual(
            [e["status"] for e in self.schedule_events()],
            ["denied", "running", "completed"],
        )

    def test_schedule_file_monitor_follows_rename_and_coalesces_while_busy(self):
        plan = self.schedule(trigger=dict(kind="on_change", debounce_seconds=0))
        renamed = self.workspace.request(
            "document.rename",
            dict(
                document_id=self.file,
                observed_frontiers=self.start["frontiers"],
                op_id=fixture_uuid("rename-before"),
                path="before.rs",
            ),
        )
        self.control("activate", plan)
        child = self.workspace.request(
            "thread.fork",
            dict(op_id=fixture_uuid("fork"), frontiers=renamed["frontiers"]),
        )
        self.workspace.request(
            "document.replace",
            dict(
                thread_id=child["thread_id"],
                document_id=self.file,
                base_frontiers=child["frontiers"],
                op_id=fixture_uuid("sibling"),
                text="private",
            ),
        )
        other = self.workspace.request(
            "document.open",
            dict(op_id=fixture_uuid("other"), path="other.rs", text="test"),
        )
        changed = self.workspace.request(
            "document.replace",
            dict(
                document_id=other["document_id"],
                base_frontiers=other["frontiers"],
                op_id=fixture_uuid("other-edit"),
                text="other",
            ),
        )
        rename = dict(
            document_id=self.file,
            observed_frontiers=changed["frontiers"],
            op_id=fixture_uuid("rename"),
            path="after.rs",
        )
        pinned = self.workspace.request("document.rename", rename)
        self.assertEqual(self.workspace.request("document.rename", rename), pinned)
        self.receive()
        (event,) = self.schedule_events()
        self.assertEqual(
            (event["source_frontiers"], event["coalesced"]), (pinned["frontiers"], 0)
        )
        self.assertTrue(event["delta_id"])
        self.scope = dict(self.parent, run_id=event["run_id"])
        for content in ["one", "two"]:
            pinned = self.workspace.request(
                "document.replace",
                dict(
                    document_id=self.file,
                    base_frontiers=pinned["frontiers"],
                    op_id=fixture_uuid(content),
                    text=content,
                ),
            )
        self.respond(self.read)
        self.assertEqual(self.results()["r"]["text"], "pinned\n")
        self.respond()
        self.finish()
        self.receive()
        latest = self.schedule_events()[-1]
        self.assertEqual(
            (latest["source_frontiers"], latest["coalesced"]), (pinned["frontiers"], 1)
        )
        self.scope = dict(self.parent, run_id=latest["run_id"])
        self.respond(self.read)
        self.assertEqual(self.results()["r"]["text"], "two")
        self.respond()
        self.finish()
        self.assertEqual(
            [e["status"] for e in self.schedule_events()], ["running", "completed"] * 2
        )

    def test_schedule_ignores_child_edits_and_stops_at_file_retirement(self):
        self.control(
            "activate",
            self.schedule(trigger=dict(kind="on_change", debounce_seconds=0)),
        )
        child = self.workspace.request(
            "thread.fork",
            dict(
                op_id=fixture_uuid("child"),
                frontiers=self.workspace.request("thread.read")["frontiers"],
            ),
        )
        self.workspace.request(
            "document.replace",
            dict(
                op_id=fixture_uuid("child-edit"),
                thread_id=child["thread_id"],
                document_id=self.file,
                base_frontiers=child["frontiers"],
                text="child only",
            ),
        )
        self.workspace.request(
            "document.retire",
            dict(
                op_id=fixture_uuid("retire"),
                document_id=self.file,
                base_frontiers=self.workspace.request("thread.read")["frontiers"],
            ),
        )
        replacement = self.workspace.request(
            "document.open",
            dict(op_id=fixture_uuid("replacement"), path="demo.rs", text="new"),
        )
        self.assertNotEqual(replacement["document_id"], self.file)
        event = self.client.wait_for(
            lambda item: item.get("method") == "_teammates/jobs.schedule_progress"
        )["params"]
        self.assertEqual(
            (event["status"], event["coalesced"], event["denial"]),
            ("denied", 0, "file_unavailable"),
        )
        self.assertEqual(
            self.client.request(
                "_teammates/jobs.responsibility.list",
                dict(self.parent, document_id=replacement["document_id"]),
            )["items"],
            [],
        )
        self.listener.settimeout(0.15)
        with self.assertRaises(TimeoutError):
            self.listener.accept()

    def test_schedule_worker_limit_and_paged_recovery(self):
        identities = []
        for index in range(17):
            self.schedule(op_id=fixture_uuid(str(index)), trigger=dict(kind="manual"))
            identities.append(self.identity)
        page = self.client.request("_teammates/jobs.responsibility.list", self.parent)
        self.assertFalse(page["done"])
        tail = self.client.request(
            "_teammates/jobs.responsibility.list", dict(self.parent, after=page["next"])
        )
        self.assertTrue(tail["done"])
        self.assertEqual(
            [p["responsibility_id"] for p in page["items"] + tail["items"]],
            [p["responsibility_id"] for p in identities],
        )
        for index, identity in enumerate(identities[:4]):
            self.client.request(
                "_teammates/jobs.responsibility.run",
                dict(
                    identity,
                    op_id=fixture_uuid("run" + str(index)),
                    expected_revision=1,
                ),
            )
            self.receive()
        fifth = dict(identities[4], op_id=fixture_uuid("fifth"), expected_revision=1)
        self.assertEqual(
            self.client.request_raw("_teammates/jobs.responsibility.run", fifth)[
                "error"
            ]["code"],
            "busy",
        )
        self.client.request(
            "_teammates/jobs.responsibility.pause",
            dict(identities[0], op_id=fixture_uuid("free"), expected_revision=1),
        )
        self.client.request("_teammates/jobs.responsibility.run", fifth)
        self.receive()
        self.disconnect(kill=True)
        self.connect()
        self.assertEqual(
            len(
                self.client.request(
                    "_teammates/jobs.responsibility.events", self.parent
                )["items"]
            ),
            10,
        )

    def test_schedule_manual_atomicity_pause_and_policy(self):
        self.assertIn("responsibilities", self.automation["capabilities"])
        template = self.client.request("_teammates/jobs.responsibility.templates")[
            "items"
        ][0]
        for override in [
            dict(profile_key="reader"),
            dict(trigger=dict(kind="interval", every_seconds=0)),
            dict(
                trigger=dict(
                    kind="weekly", timezone="bogus", weekday=1, hour=9, minute=0
                )
            ),
            dict(prompt="ambiguous"),
            dict(expected_revision=7),
        ]:
            params = dict(
                self.start,
                expected_revision=0,
                template_id=template["template_id"],
                trigger=dict(kind="manual"),
            )
            del params["frontiers"], params["prompt"]
            params.update(override)
            self.assertIn(
                "error",
                self.client.request_raw("_teammates/jobs.responsibility.set", params),
            )
        plan = self.schedule(trigger=dict(kind="manual"), allow_drafts=True)
        self.assertEqual(template["prompt"], plan["prompt"])
        self.assertEqual(
            self.client.request(
                "_teammates/jobs.responsibility.list",
                dict(self.parent, document_id=self.file),
            )["items"],
            [plan],
        )
        command = dict(self.identity, op_id=fixture_uuid("run1"), expected_revision=1)
        with sqlite3.connect(self.root / "state") as database:
            database.execute(
                "CREATE TRIGGER fail_occurrence BEFORE INSERT ON responsibility_occurrences BEGIN SELECT RAISE(ABORT,'rollback'); END"
            )
        self.assertIn(
            "error",
            self.client.request_raw("_teammates/jobs.responsibility.run", command),
        )
        self.assertEqual(self.workspace.request("thread.children")["items"], [])
        with sqlite3.connect(self.root / "state") as database:
            database.execute("DROP TRIGGER fail_occurrence")
            self.assertEqual(
                database.execute("SELECT count(*) FROM runs").fetchone()[0], 0
            )
        event = self.control("run", plan)
        self.assertEqual(event, self.control("run", plan))
        self.receive()
        self.assertIn(
            "error",
            self.client.request_raw(
                "_teammates/jobs.responsibility.run",
                dict(command, op_id=fixture_uuid("overlap")),
            ),
        )
        self.respond(self.read)
        self.respond(self.draft(self.results()["r"]["receipt_id"]))
        self.results()
        paused = self.control("pause", plan)
        self.assertIsNone(paused["running_run_id"])
        self.assertEqual(paused["last"]["status"], "cancelled")
        self.assertIn(
            "error",
            self.client.request_raw(
                "_teammates/jobs.responsibility.run",
                dict(command, op_id=fixture_uuid("stale")),
            ),
        )
        self.assertEqual(
            self.workspace.request(
                "integration.list", dict(self.parent, document_id=self.file)
            )["items"],
            [],
        )
        self.assertEqual(
            [event["status"] for event in self.schedule_events()],
            ["running", "cancelled"],
        )

    def test_review_receipts_survive_reconnect(self):
        draft = self.prepare_draft()
        self.disconnect()
        self.connect()
        self.assertEqual(
            self.client.request("_teammates/jobs.get", self.scope)["draft"], draft
        )
        self.assertEqual(
            self.workspace.request("integration.list", self.target)["items"][0][
                "proposal_id"
            ],
            draft["id"],
        )

    def test_command_can_ask_rig_through_acp_task_batch(self):
        self.disconnect()
        config = json.loads(self.config.read_text())
        config["agents"]["review"] = dict(
            backend=stdio_backend("coordinate"),
            allow_read_file=True,
            allow_read_context=True,
            allow_drafts=True,
            peers=["reader"],
        )
        self.config.write_text(json.dumps(config))
        self.connect()
        self.begin(limits={"max_delegations": 1})
        request = self.receive()
        self.assertIn("Check this change.", request["messages"][-1]["content"])
        self.assertNotIn(
            "propose_patch", [tool["function"]["name"] for tool in request["tools"]]
        )
        self.respond(answer="Peer reply.")
        self.assertEqual(self.finish()["answer"], "coordinate: Peer reply.")

    def test_mixed_endpoints_share_registry_callbacks_and_task_isolation(self):
        self.disconnect()
        config = json.loads(self.config.read_text())
        grants = dict(allow_read_file=True, allow_read_context=True)
        config["agents"]["reader"] = dict(grants, backend=stdio_backend("review"))
        config["agents"]["writer"] = dict(
            grants, backend=stdio_backend("edit"), allow_drafts=True
        )
        self.config.write_text(json.dumps(config))
        self.connect()
        listing = self.client.request("_teammates/jobs.agents")
        actors = self.client.request("_teammates/jobs.actors")["actors"]
        self.assertEqual(
            listing["agents"], [profile["profile_key"] for profile in actors]
        )
        self.assertEqual(
            {profile["profile_key"]: profile["model"] for profile in actors},
            {"reader": None, "review": "fixture", "writer": None},
        )
        for profile in actors:
            self.assertEqual(
                listing["actors"][profile["profile_key"]]["id"], profile["actor"]["id"]
            )
        self.begin(limits={"max_delegations": 1})
        self.receive()
        self.respond(self.ask())
        self.assertIn("review: reviewed", self.results()["one"]["answer"])
        self.respond()
        self.finish()
        self.begin(profile_key="writer", op_id=fixture_uuid("command-draft"))
        view = self.finish()
        self.assertEqual(view["answer"], "edit: Prepared a replacement for review.")
        self.assertIn("draft", view)
        events = [event["kind"] for event in self.events()]
        self.assertIn("acp.request_prepared", events)
        self.assertIn("acp.request_outcome", events)
        self.assertIn("error", self.client.request_raw("session.list"))
        self.assertEqual(
            self.client.request_raw(
                "proposal.prepare", {"proposal_id": view["draft"]["id"]}
            )["error"]["code"],
            "unknown_method",
        )

    def test_paired_reads_durable_draft_and_human_commit(self):
        actors = self.client.request("_teammates/jobs.actors")
        self.assertNotIn("api_key", json.dumps(actors))
        reviewer = next(
            item for item in actors["actors"] if item["profile_key"] == "review"
        )
        self.assertEqual(reviewer["actor"]["name"], "Code Reviewer")
        self.assertTrue(uuid.UUID(reviewer["actor"]["id"]).int)
        parent = self.start["thread_id"]
        child = self.workspace.request(
            "thread.fork",
            dict(op_id=fixture_uuid("fork"), frontiers=self.start["frontiers"]),
        )
        self.start.update(thread_id=child["thread_id"], frontiers=child["frontiers"])
        self.begin()
        self.assertEqual(self.handle["actor"]["name"], reviewer["actor"]["name"])
        self.assertEqual(self.handle["actor"]["id"], reviewer["actor"]["id"])
        self.assertEqual(
            self.client.request("_teammates/jobs.submit", self.start), self.handle
        )
        self.assertEqual(
            self.client.request_raw(
                "_teammates/jobs.submit", dict(self.start, prompt="changed")
            )["error"]["code"],
            "idempotency_conflict",
        )
        first = self.receive()
        self.assertEqual(
            [tool["function"]["name"] for tool in first["tools"]],
            ["read_file", "memory_for_file", "propose_patch"],
        )
        self.assertNotIn("pinned\\n", json.dumps(first))
        self.respond(self.read, self.memory)
        reads = self.results()
        self.assertEqual(list(reads), ["r", "m"])
        self.assertEqual(reads["r"]["text"], "pinned\n")
        self.assertEqual(reads["m"]["evidence"][0]["document_id"], self.file)
        self.respond(self.draft(reads["r"]["receipt_id"]))
        results = self.results()
        proposal = results["d"]["proposal_id"]
        self.respond()
        view = self.finish()
        self.assertEqual(view["draft"]["id"], proposal)
        self.assertEqual(view["draft"]["replacement_lines"], ["fixed", ""])
        self.assertEqual(view["answer"], "Review complete.")
        events = self.events()
        self.assertEqual(
            [
                event["payload"]["result"]
                for event in events
                if event["kind"] == "tool.result"
            ],
            list(results.values()),
        )
        accepted = next(
            e["payload"]["message_id"]
            for e in events
            if e["kind"] == "acp.prompt_accepted"
        )
        for kind in ("model.requested", "model.responded"):
            audits = [e["payload"] for e in events if e["kind"] == kind]
            self.assertEqual(
                [(a["message_id"], a["turn"], a["attempt"]) for a in audits],
                [(accepted, i, i) for i in range(1, 4)],
            )
        self.assertEqual(
            [a["disposition"] for a in audits],
            ["tool_calls", "tool_calls", "final_text"],
        )
        self.assertEqual(
            [
                e["payload"]["success"]
                for e in events
                if e["kind"] == "acp.request_outcome"
            ],
            [True],
        )
        self.assertNotIn("private-fixture-key", json.dumps(events))
        kinds = [event["kind"] for event in events]
        self.assertLess(
            kinds.index("acp.request_prepared"), kinds.index("model.requested")
        )
        self.assertLess(
            kinds.index("model.responded"), kinds.index("acp.request_outcome")
        )
        self.assertEqual(
            self.workspace.request("document.read", dict(document_id=self.file))[
                "text"
            ],
            "pinned\n",
        )
        self.disconnect()
        config = json.loads(self.config.read_text())
        config["agents"]["review"]["name"] = "Renamed Reviewer"
        self.config.write_text(json.dumps(config))
        self.connect()
        renamed = next(
            item
            for item in self.client.request("_teammates/jobs.actors")["actors"]
            if item["profile_key"] == "review"
        )
        self.assertEqual(renamed["actor"]["id"], reviewer["actor"]["id"])
        self.assertEqual(renamed["actor"]["name"], "Renamed Reviewer")
        self.assertEqual(self.events(), events)
        self.assertEqual(
            self.client.request("_teammates/jobs.submit", self.start), self.handle
        )
        self.assertEqual(
            self.client.request_raw("proposal.prepare", dict(proposal_id=proposal))[
                "error"
            ]["code"],
            "unknown_method",
        )
        candidate = self.workspace.request(
            "integration.prepare",
            dict(
                thread_id=parent,
                source_thread_id=child["thread_id"],
                document_id=self.file,
                proposal_id=proposal,
            ),
        )
        self.start["thread_id"] = parent
        args = self.verify(candidate)
        committed = self.workspace.request("integration.commit", args)
        self.assertEqual(
            self.workspace.request("document.read", dict(document_id=self.file))[
                "text"
            ],
            "fixed\n",
        )
        self.assertEqual(self.workspace.request("integration.commit", args), committed)
        history = self.workspace.request(
            "thread.history", self.workspace.request("thread.read")
        )["items"]
        self.assertEqual(history[-1]["after"]["actor"], self.handle["actor"])
        self.assertEqual(history[0]["after"]["actor"]["name"], self.hello["username"])
        self.assertNotEqual(history[0]["after"]["actor"]["id"], reviewer["actor"]["id"])

    def test_forged_receipt_and_repeated_call_id(self):
        self.begin()
        self.receive()
        self.respond(self.draft("fabricated"))
        denied = self.results()["d"]
        self.assertEqual(denied["error"], "read_receipt_required")
        self.respond(self.draft("fabricated"))
        self.assertEqual(self.results()["d"], denied)
        self.respond(self.draft("changed"))
        self.assertNotIn("draft", self.finish("failed"))
        self.assertEqual(
            sum(event["kind"] == "tool.result" for event in self.events()),
            1,
        )

    def prepare_draft(self):
        child = self.workspace.request(
            "thread.fork",
            dict(op_id=fixture_uuid("fork"), frontiers=self.start["frontiers"]),
        )
        self.begin(thread_id=child["thread_id"], frontiers=child["frontiers"])
        self.receive()
        self.respond(self.read, self.memory)
        reads = self.results()
        self.respond(self.draft(reads["r"]["receipt_id"]))
        self.results()
        self.respond()
        draft = self.finish()["draft"]
        self.target = dict(thread_id=self.start["thread_id"], document_id=self.file)
        pending = self.workspace.request("integration.list", self.target)
        self.assertEqual(
            [item["proposal_id"] for item in pending["items"]], [draft["id"]]
        )
        self.source = dict(
            self.target, source_thread_id=child["thread_id"], proposal_id=draft["id"]
        )
        return draft

    def verify(self, candidate):
        handle = dict(
            thread_id=self.start["thread_id"], candidate_id=candidate["candidate_id"]
        )
        verified = self.workspace.request("integration.verify", handle)
        self.assertEqual(verified["evidence"]["content_hash"], candidate["result_hash"])
        return dict(
            handle,
            verification_id=verified["verification_id"],
            op_id=fixture_uuid("integrate"),
        )

    def test_task_review_survives_rename_restart_rollback_and_recall(self):
        draft = self.prepare_draft()
        self.workspace.request(
            "document.rename",
            dict(
                op_id=fixture_uuid("rename"),
                document_id=self.file,
                observed_frontiers=self.start["frontiers"],
                path="renamed.rs",
            ),
        )
        candidate = self.workspace.request("integration.prepare", self.source)
        self.assertEqual(candidate["status"], "clean")
        self.assertEqual(candidate["path"], "renamed.rs")
        self.assertEqual(candidate["text"], "fixed\n")
        self.assertEqual(
            self.workspace.request("integration.prepare", self.source), candidate
        )
        command = self.verify(candidate)
        self.disconnect()
        self.connect()
        self.assertEqual(
            self.workspace.request_raw(
                "integration.commit",
                dict(command, verification_id=fixture_uuid("fake")),
            )["error"]["code"],
            "verification_required",
        )
        with sqlite3.connect(self.root / "state") as database:
            database.execute(
                "CREATE TRIGGER fail_integration BEFORE INSERT ON integrations BEGIN SELECT RAISE(ABORT,'rollback'); END"
            )
        self.assertIn(
            "rollback",
            self.workspace.request_raw("integration.commit", command)["error"][
                "message"
            ],
        )
        self.assertEqual(
            self.workspace.request("document.read", dict(document_id=self.file))[
                "text"
            ],
            "pinned\n",
        )
        self.assertEqual(
            self.client.request("_teammates/jobs.get", self.scope)["draft"]["status"],
            "proposed",
        )
        with sqlite3.connect(self.root / "state") as database:
            database.execute("DROP TRIGGER fail_integration")
        receipt = self.workspace.request("integration.commit", command)
        self.assertEqual(receipt["approver"]["kind"], "human")
        self.assertEqual(
            self.workspace.request("document.read", dict(document_id=self.file))[
                "text"
            ],
            "fixed\n",
        )
        self.assertEqual(
            self.client.request("_teammates/jobs.get", self.scope)["draft"]["status"],
            "applied",
        )
        self.assertEqual(
            self.workspace.request("integration.list", self.target)["items"], []
        )
        self.assertEqual(
            self.workspace.request(
                "document.read",
                dict(document_id=self.file, thread_id=draft["thread_id"]),
            )["text"],
            "pinned\n",
        )
        self.disconnect()
        self.connect()
        self.assertEqual(self.workspace.request("integration.commit", command), receipt)
        self.assertEqual(
            self.workspace.request_raw(
                "integration.commit", dict(command, op_id=fixture_uuid("duplicate"))
            )["error"]["code"],
            "already_integrated",
        )
        evidence = self.workspace.request("memory.for_file", dict(path="renamed.rs"))[
            "items"
        ][0]["evidence"]
        citation = next(
            item for item in evidence if item["delta_id"] == receipt["delta_id"]
        )
        self.assertEqual(citation["candidate_id"], candidate["candidate_id"])
        self.assertEqual(citation["actor"]["kind"], "agent")
        self.assertEqual(citation["actor"], self.handle["actor"])
        review = self.workspace.request(
            "integration.get",
            dict(
                thread_id=self.start["thread_id"],
                candidate_id=citation["candidate_id"],
            ),
        )
        self.assertEqual(review["receipt"], receipt)
        self.assertEqual(review["draft"]["run_id"], self.scope["run_id"])
        history = self.workspace.request(
            "thread.history", self.workspace.request("thread.read")
        )["items"]
        self.assertEqual(history[-1]["candidate_id"], candidate["candidate_id"])
        self.assertEqual(history[-1]["delta_id"], receipt["delta_id"])
        self.workspace.request(
            "document.replace",
            dict(
                op_id=fixture_uuid("after"),
                document_id=self.file,
                base_frontiers=receipt["frontiers"],
                text="follow-up\n",
            ),
        )
        later = self.workspace.request("memory.for_file", dict(document_id=self.file))[
            "items"
        ][0]["evidence"]
        self.assertTrue(any(item["delta_id"] == receipt["delta_id"] for item in later))

    def test_competing_parent_edit_requires_resolution_and_new_verification(self):
        self.prepare_draft()
        first = self.workspace.request("integration.prepare", self.source)
        approval = self.verify(first)
        self.workspace.request(
            "document.replace",
            dict(
                op_id=fixture_uuid("concurrent"),
                document_id=self.file,
                base_frontiers=self.start["frontiers"],
                text="local\n",
            ),
        )
        self.assertEqual(
            self.workspace.request_raw("integration.commit", approval)["error"]["code"],
            "stale_approval",
        )
        conflict = self.workspace.request("integration.prepare", self.source)
        self.assertEqual(conflict["status"], "conflict")
        self.assertEqual(conflict["conflicts"][0]["target"], "local\n")
        self.assertEqual(conflict["conflicts"][0]["source"], "fixed\n")
        handle = dict(
            thread_id=self.start["thread_id"], candidate_id=conflict["candidate_id"]
        )
        self.assertEqual(
            self.workspace.request_raw("integration.verify", handle)["error"]["code"],
            "unresolved_conflict",
        )
        self.assertIn(
            "error",
            self.workspace.request_raw(
                "integration.resolve", dict(handle, text=conflict["text"])
            ),
        )
        resolved = self.workspace.request(
            "integration.resolve", dict(handle, text="combined\n")
        )
        self.assertEqual(resolved["resolved_from"], conflict["candidate_id"])
        command = self.verify(resolved)
        self.assertEqual(
            self.workspace.request_raw(
                "integration.commit",
                dict(command, verification_id=approval["verification_id"]),
            )["error"]["code"],
            "verification_required",
        )
        self.workspace.request("integration.commit", command)
        self.assertEqual(
            self.workspace.request("document.read", dict(document_id=self.file))[
                "text"
            ],
            "combined\n",
        )
        history = self.workspace.request(
            "thread.history", self.workspace.request("thread.read")
        )["items"]
        self.assertEqual(history[-1]["after"]["actor"]["kind"], "human")

    def test_rejection_fences_a_verified_draft(self):
        draft = self.prepare_draft()
        command = self.verify(
            self.workspace.request("integration.prepare", self.source)
        )
        declined = self.workspace.request(
            "integration.reject",
            dict(thread_id=command["thread_id"], candidate_id=command["candidate_id"]),
        )
        self.assertEqual(declined["proposal_id"], draft["id"])
        self.assertEqual(declined["status"], "rejected")
        self.assertEqual(
            self.workspace.request_raw("integration.commit", command)["error"]["code"],
            "stale_approval",
        )
        self.assertEqual(
            self.workspace.request("document.read", dict(document_id=self.file))[
                "text"
            ],
            "pinned\n",
        )

    def test_child_draft_cannot_enter_default_thread(self):
        child = self.workspace.request(
            "thread.fork",
            dict(op_id=fixture_uuid("fork"), frontiers=self.start["frontiers"]),
        )
        self.begin(thread_id=child["thread_id"], frontiers=child["frontiers"])
        self.receive()
        self.respond(self.read)
        self.respond(self.draft(self.results()["r"]["receipt_id"]))
        proposal = self.results()["d"]["proposal_id"]
        self.respond()
        self.assertEqual(self.finish()["draft"]["thread_id"], child["thread_id"])
        args = dict(
            op_id=fixture_uuid("wrong-target"),
            proposal_id=proposal,
            document_id=self.file,
            expected_frontiers=self.start["frontiers"],
        )
        self.assertEqual(
            self.client.request_raw("proposal.commit", args)["error"]["code"],
            "unknown_method",
        )
        self.assertIn("error", self.client.request_raw("session.list"))
        self.assertIn(
            "error", self.client.request_raw("memory.search", dict(query="Clarify"))
        )
        archive = [BINARY, "archive", "--db", self.root / "state", "--root", self.root]
        self.assertEqual(
            json.loads(subprocess.check_output([*archive, "runs"]))["runs"], []
        )
        self.assertEqual(
            json.loads(subprocess.check_output([*archive, "search", "Clarify"]))[
                "events"
            ],
            [],
        )

    def test_provider_redirect_fails_without_forwarding_the_prompt(self):
        self.begin()
        self.receive()
        redirect = f"http://127.0.0.1:{self.listener.getsockname()[1]}/another"
        self.stream.sendall(
            f"HTTP/1.1 307 Temporary Redirect\r\nLocation: {redirect}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".encode()
        )
        self.stream.close()
        self.finish("failed")
        events = self.events()
        self.assertEqual(events[-1]["payload"]["message"], "final")
        self.assertEqual(sum(e["kind"] == "model.requested" for e in events), 1)
        self.assertFalse(any(e["kind"] == "model.responded" for e in events))

    def test_cancel_with_outstanding_model_request(self):
        self.begin()
        self.receive()
        self.respond(self.read)
        reads = self.results()
        cancel = dict(self.scope, generation="0", op_id=fixture_uuid("stop"))
        self.assertEqual(
            self.client.request_raw(
                "_teammates/jobs.cancel", dict(cancel, generation="1")
            )["error"]["code"],
            "stale_generation",
        )
        cancelled = self.client.request("_teammates/jobs.cancel", cancel)
        self.assertEqual(cancelled["generation"], "1")
        self.assertEqual(
            self.client.request("_teammates/jobs.cancel", cancel), cancelled
        )
        try:
            self.respond(self.draft(reads["r"]["receipt_id"]))
        except (BrokenPipeError, ConnectionResetError):
            pass
        self.assertNotIn("draft", self.finish("cancelled"))
        self.assertEqual(self.events()[-1]["kind"], "run.cancelled")

    def test_historical_reads_and_denied_writes(self):
        self.workspace.request(
            "document.replace",
            dict(
                op_id=fixture_uuid("edit"),
                document_id=self.file,
                base_frontiers=self.start["frontiers"],
                text="newer",
            ),
        )
        self.begin()
        self.receive()
        self.respond(
            self.read,
            self.call("other", "read_file", document_id="outside"),
            self.call("bad", "read_file", document_id=self.file, path="extra"),
        )
        reads = self.results()
        self.assertEqual(reads["r"]["text"], "pinned\n")
        self.assertEqual(reads["other"]["error"], "permission_denied")
        self.assertEqual(reads["bad"]["error"], "invalid_arguments")
        self.respond(self.draft(reads["r"]["receipt_id"]))
        self.assertEqual(self.results()["d"]["error"], "stale_version")
        self.respond()
        self.assertNotIn("draft", self.finish())

    def test_child_scope_and_read_only_profile(self):
        child = self.workspace.request(
            "thread.fork",
            dict(op_id=fixture_uuid("fork"), frontiers=self.start["frontiers"]),
        )
        self.begin(
            thread_id=child["thread_id"],
            frontiers=child["frontiers"],
            profile_key="reader",
        )
        self.assertNotIn("propose_patch", json.dumps(self.receive()["tools"]))
        self.respond(self.read, self.memory)
        reads = self.results()
        self.assertEqual(reads["r"]["frontiers"], child["frontiers"])
        self.assertEqual(reads["m"]["thread_id"], child["thread_id"])
        self.respond(self.draft(reads["r"]["receipt_id"]))
        self.assertEqual(self.results()["d"]["error"], "permission_denied")
        self.respond()
        self.assertNotIn("draft", self.finish())
        self.assertEqual(
            self.client.request_raw(
                "_teammates/jobs.get",
                dict(self.scope, thread_id=self.start["thread_id"]),
            )["error"]["code"],
            "thread_mismatch",
        )

    def test_budget_rejects_whole_batch_and_restart_fences_pending_attempt(self):
        self.begin(limits={"max_tool_calls": 1})
        self.receive()
        self.respond(self.read, self.memory)
        self.finish("failed")
        self.assertFalse(any(event["kind"] == "tool.called" for event in self.events()))
        self.begin(op_id=fixture_uuid("interrupt"))
        self.receive()
        self.disconnect(kill=True)
        self.connect()
        self.assertEqual(
            self.client.request("_teammates/jobs.get", self.scope)["status"],
            "interrupted",
        )
        self.assertEqual(
            self.client.request(
                "_teammates/jobs.submit",
                dict(self.start, op_id=fixture_uuid("interrupt")),
            ),
            self.handle,
        )
        self.assertEqual(self.events()[-1]["kind"], "run.interrupted")


class AutomationTests(AgentFixture):
    def connect(self):
        self.database = self.root / "state"
        self.workspace = self.client = Client(self.root, self.database)
        self.addCleanup(self.client.close)
        status = self.workspace.request("workspace.status")
        self.enrollment = dict(
            workspace_id=status["workspace_id"],
            stream_id=status["replica_id"],
            client_instance_id=fixture_uuid("editor"),
        )

    def automate(self):
        self.client.close()
        self.client = Client(
            self.root,
            self.root / "state",
            acp_config=self.config,
            binary=AUTOMATION,
        )
        self.addCleanup(self.client.close)
        hello = self.client.request("_teammates/jobs.attach", self.enrollment)
        self.assertEqual(hello["identity_version"], 3)
        self.assertIn("acp_automation", hello["capabilities"])

    def test_waiting_parent_cannot_be_reentered_or_forked_by_a_peer(self):
        config = json.loads(self.config.read_text())
        config["agents"]["reader"]["peers"] = ["review"]
        config["agents"]["reader"]["subagents"] = ["review"]
        self.config.write_text(json.dumps(config))
        self.automate()
        self.begin(limits={"max_delegations": 1})
        self.receive()
        self.respond(
            self.call("forbidden", "spawn_agent", profile_key="reader", task="Fork")
        )
        self.assertEqual(self.results()["forbidden"]["error"], "permission_denied")
        self.assertEqual(self.get_children(), [])
        self.respond(self.ask())
        child_request = self.receive()
        self.assertEqual(child_request["messages"][-1]["content"], "Check one")
        (child,) = self.get_children()
        parent = self.scope
        child_scope = {key: child[key] for key in ("run_id", "thread_id")}
        self.scope = child_scope
        self.respond(
            self.ask("cycle", "review"),
            self.call("fork", "spawn_agent", profile_key="review", task="Reenter"),
        )
        denied = self.results()
        self.assertEqual(list(denied), ["cycle", "fork"])
        for result in denied.values():
            self.assertEqual(result["error"], "permission_denied")
        self.assertEqual(self.get_children(), [])
        self.respond(answer="No delegation")
        self.scope = parent
        self.assertEqual(self.results()["one"]["answer"], "No delegation")
        self.respond()
        self.finish()
        for scope, calls in [
            (parent, ["forbidden", "one"]),
            (child_scope, ["cycle", "fork"]),
        ]:
            self.scope = scope
            events = self.events()
            self.assertEqual(
                [e["payload"]["call_id"] for e in events if e["kind"] == "tool.result"],
                calls,
            )
            self.assertEqual(
                [
                    e["payload"]["status"]
                    for e in events
                    if e["kind"] == "acp.request_outcome"
                ],
                ["completed"],
            )

    def test_ambiguous_bad_request_stops_without_leaking_provider_details(self):
        self.automate()
        self.begin()
        self.receive()
        self.stream.sendall(
            b"HTTP/1.1 400 Bad Request\r\nx-request-id: req_private/example\r\n"
            b"Content-Length: 16\r\nConnection: close\r\n\r\ncontext overflow"
        )
        self.stream.close()
        self.finish("failed")
        events = self.events()
        self.assertEqual(events[-1]["payload"]["message"], "final")
        self.assertEqual(
            [e["kind"] for e in events if e["kind"].startswith("model.")],
            ["model.requested", "model.failed"],
        )
        self.assertNotIn("req_private", json.dumps(events))
        self.assertNotIn("context overflow", json.dumps(events))

    def test_rejected_request_is_audited_before_one_retry(self):
        self.automate()
        self.begin(limits={"max_model_calls": 2, "max_tool_calls": 2})
        first = self.receive()
        self.stream.sendall(
            b"HTTP/1.1 429 Too Many Requests\r\nRetry-After: 0\r\n"
            b"x-request-id: req_fixture\r\nx-private: sensitive-header\r\n"
            b"Content-Length: 12\r\nConnection: close\r\n\r\nprivate-body"
        )
        self.stream.close()
        self.assertEqual(self.receive(), first)
        self.respond()
        self.finish()
        events = [e for e in self.events() if e["kind"].startswith("model.")]
        self.assertEqual(
            [
                (e["kind"], e["payload"]["turn"], e["payload"]["attempt"])
                for e in events
            ],
            [
                ("model.requested", 1, 1),
                ("model.failed", 1, 1),
                ("model.requested", 1, 2),
                ("model.responded", 1, 2),
            ],
        )
        self.assertEqual(events[1]["payload"]["code"], "rate_limited")
        self.assertNotIn("sensitive-header", json.dumps(events))
        self.assertNotIn("private-body", json.dumps(events))

    def start_provider(self, provider, model, path="", **options):
        config = json.loads(self.config.read_text())
        selection = {
            "provider": provider,
            "model": model,
            "base_url": f"http://127.0.0.1:{self.listener.getsockname()[1]}{path}",
            **options,
        }
        if provider != "ollama/openai":
            selection["api_key_env"] = "TEAMMATES_TEST_KEY"
        config["agents"]["review"]["backend"]["model"] = selection
        self.config.write_text(json.dumps(config))
        self.automate()
        self.begin()

    def sse(self, *events):
        body = b"".join(
            b"data: " + json.dumps(event).encode() + b"\n\n" for event in events
        )
        self.stream.sendall(
            f"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {len(body)}\r\nConnection: close\r\n\r\n".encode()
            + body
        )
        self.stream.close()

    def test_local_ollama_uses_no_ambient_key_or_generation_overrides(self):
        self.start_provider("ollama/openai", "fixture", "/v1")
        request = self.receive(auth=None)
        for field in ("temperature", "max_tokens", "max_completion_tokens"):
            self.assertNotIn(field, request)
        self.respond(self.read)
        follow = self.receive(auth=None)
        self.assertEqual(follow["messages"][-1]["tool_call_id"], "r")
        self.respond()
        self.finish()

    def test_anthropic_streamed_tool_use_and_options(self):
        self.start_provider("anthropic", "fixture", max_tokens=500, temperature=0.25)

        def receive():
            req = self.receive("/v1/messages", "x-api-key")
            self.assertEqual(req["max_tokens"], 500)
            self.assertEqual(req["temperature"], 0.25)
            return req

        def respond(tool):
            block = (
                {"type": "tool_use", "id": "read_1", "name": "read_file", "input": {}}
                if tool
                else {"type": "text", "text": ""}
            )
            delta = (
                {
                    "type": "input_json_delta",
                    "partial_json": json.dumps({"document_id": self.file}),
                }
                if tool
                else {"type": "text_delta", "text": "Done"}
            )
            self.sse(
                {
                    "type": "message_start",
                    "message": {
                        "id": "msg_1",
                        "type": "message",
                        "role": "assistant",
                        "model": "fixture",
                        "content": [],
                        "usage": {"input_tokens": 5, "output_tokens": 0},
                    },
                },
                {"type": "content_block_start", "index": 0, "content_block": block},
                {"type": "content_block_delta", "index": 0, "delta": delta},
                {"type": "content_block_stop", "index": 0},
                {
                    "type": "message_delta",
                    "delta": {"stop_reason": "tool_use" if tool else "end_turn"},
                    "usage": {"output_tokens": 2},
                },
                {"type": "message_stop"},
            )

        receive()
        respond(True)
        reply = receive()["messages"][-1]["content"][0]
        self.assertEqual(reply["tool_use_id"], "read_1")
        self.assertEqual(reply["type"], "tool_result")
        respond(False)
        self.finish()

    def test_gemini_streamed_function_response(self):
        self.start_provider("gcp.gemini", "gemini-3-fixture", max_tokens=512)

        def receive():
            req = self.receive(
                "/v1beta/models/gemini-3-fixture:streamGenerateContent?alt=sse",
                "x-goog-api-key",
            )
            self.assertEqual(req["generationConfig"]["maxOutputTokens"], 512)
            self.assertNotIn("temperature", req["generationConfig"])
            return req

        def respond(part):
            self.sse(
                {
                    "candidates": [
                        {
                            "index": 0,
                            "content": {"role": "model", "parts": [part]},
                            "finishReason": "STOP",
                        }
                    ]
                }
            )

        receive()
        respond(
            {
                "functionCall": {
                    "name": "read_file",
                    "id": "read_2",
                    "args": {"document_id": self.file},
                },
                "thoughtSignature": "c2ln",
            }
        )
        history = receive()["contents"]
        self.assertEqual(history[-2]["parts"][0]["thoughtSignature"], "c2ln")
        reply = history[-1]["parts"][0]["functionResponse"]
        self.assertEqual(reply["id"], "read_2")
        self.assertEqual(reply["name"], "read_file")
        respond({"text": "Done"})
        self.finish()

    def stream_read(self, complete):
        self.automate()
        self.begin()
        self.receive()
        call = dict(self.read, index=0, function=dict(self.read["function"]))
        arguments = call["function"]["arguments"]
        call["function"]["arguments"] = arguments[:5]

        def frame(tool, reason=None):
            delta = {"tool_calls": [tool]}
            chunk = {
                "id": "chatcmpl-fragments",
                "object": "chat.completion.chunk",
                "created": 1,
                "model": "fixture",
                "choices": [{"index": 0, "delta": delta, "finish_reason": reason}],
            }
            return b"data: " + json.dumps(chunk).encode() + b"\n\n"

        body = frame(call) + frame(
            {"index": 0, "function": {"arguments": arguments[5:]}},
            "tool_calls" if complete else None,
        )
        if complete:
            body += b"data: [DONE]\n\n"
        self.stream.sendall(
            f"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {len(body)}\r\nConnection: close\r\n\r\n".encode()
            + body
        )
        self.stream.close()

    def test_fragmented_arguments_issue_one_receipt(self):
        self.stream_read(True)
        self.assertEqual(self.results()["r"]["text"], "pinned\n")
        self.respond()
        self.finish()
        self.assertEqual(sum(e["kind"] == "tool.result" for e in self.events()), 1)

    def test_complete_arguments_in_a_truncated_stream_have_no_effect(self):
        self.stream_read(False)
        self.finish("failed")
        self.assertFalse(any(e["kind"] == "tool.result" for e in self.events()))

    def test_task_tool_schemas_and_malformed_calls_in_admitted_batches(self):
        self.automate()
        self.begin(limits={"max_delegations": 1})
        schemas = {
            tool["function"]["name"]: tool["function"]["parameters"]
            for tool in self.receive()["tools"]
        }
        required = {
            "read_file": {"document_id"},
            "memory_for_file": {"document_id"},
            "propose_patch": {"read_receipt", "text", "reason"},
            "message": {"profile_key", "question"},
            "spawn_agent": {"profile_key", "task"},
        }
        self.assertEqual(list(schemas), list(required))
        for name, schema in schemas.items():
            optional = {"name"} if name == "spawn_agent" else set()
            self.assertEqual(set(schema["properties"]), required[name] | optional)
            self.assertEqual(set(schema["required"]), required[name])
            self.assertIs(schema["additionalProperties"], False)
        self.assertEqual(
            schemas["message"]["properties"]["profile_key"]["enum"],
            ["reader", "writer"],
        )
        self.assertEqual(
            schemas["spawn_agent"]["properties"]["profile_key"]["enum"], ["writer"]
        )

        self.respond(
            self.call("empty", "read_file"),
            self.call(
                "peer", "message", profile_key="reader", question="Review", extra=True
            ),
            self.read,
        )
        reads = self.results()
        self.assertEqual(list(reads), ["empty", "peer", "r"])
        self.assertEqual(reads["r"]["text"], "pinned\n")
        self.respond(
            self.call(
                "patch",
                "propose_patch",
                read_receipt=reads["r"]["receipt_id"],
                text="bad",
                reason="Unrequested",
                extra=True,
            ),
            self.memory,
        )
        results = self.results()
        self.assertEqual(results["m"]["document_id"], self.file)
        for denial in (reads["empty"], reads["peer"], results["patch"]):
            self.assertEqual(denial["error"], "invalid_arguments")
            self.assertIn("receipt_id", denial)
        self.respond()
        view = self.finish()
        self.assertNotIn("draft", view)
        self.assertEqual(view["dependents"], [])

    def test_mixed_batch_preserves_owner_receipts_and_provider_order(self):
        self.automate()
        self.begin(profile_key="reader")
        first = self.receive()
        self.assertEqual(
            [tool["function"]["name"] for tool in first["tools"]],
            ["read_file", "memory_for_file"],
        )
        calls = [
            self.call("draft", "propose_patch", text="bad"),
            self.read,
            self.call("invalid", "read_file", document_id=self.file, extra=True),
        ]
        self.respond(*calls)
        followup = self.receive()
        self.assertEqual(followup["tools"], first["tools"])
        messages = followup["messages"]
        self.assertEqual(messages[:-4], first["messages"])
        self.assertEqual(messages[-4]["role"], "assistant")
        self.assertEqual(
            [
                (c["id"], c["function"]["name"], json.loads(c["function"]["arguments"]))
                for c in messages[-4]["tool_calls"]
            ],
            [
                (c["id"], c["function"]["name"], json.loads(c["function"]["arguments"]))
                for c in calls
            ],
        )
        results = [
            (m["tool_call_id"], json.loads(m["content"]))
            for m in messages[-3:]
            if m["role"] == "tool"
        ]
        self.assertEqual([key for key, _ in results], ["draft", "r", "invalid"])
        denied, read, invalid = [value for _, value in results]
        self.assertEqual(denied["error"], "permission_denied")
        self.assertEqual(read["text"], "pinned\n")
        self.assertEqual(invalid["error"], "invalid_arguments")
        self.assertEqual(len({value["receipt_id"] for _, value in results}), 3)
        self.respond()
        self.assertNotIn("draft", self.finish())
        receipts = [e["payload"] for e in self.events() if e["kind"] == "tool.result"]
        self.assertEqual([(r["call_id"], r["result"]) for r in receipts], results)

    def test_unknown_native_sibling_rejects_the_entire_batch(self):
        self.automate()
        self.begin()
        self.receive()
        self.respond(self.read, self.call("unknown", "unregistered"))
        self.finish("failed")
        events = self.events()
        self.assertFalse(any(e["kind"] == "tool.result" for e in events))
        self.assertEqual(events[-1]["payload"]["message"], "invalid_tool_call")

    def check_session_routing(self, events):
        prepared = next(e for e in events if e["kind"] == "acp.request_prepared")
        accepted = next(e for e in events if e["kind"] == "acp.prompt_accepted")
        self.assertNotIn("session_id", self.handle)
        self.assertTrue(all("session_id" not in event for event in events))
        execution = self.handle["run_id"]
        self.assertEqual(prepared["run_id"], execution)
        self.assertEqual(accepted["run_id"], execution)
        conversation = accepted["payload"]["session_id"]
        self.assertEqual(prepared["payload"]["request"]["sessionId"], conversation)
        return conversation

    def test_native_turn_counts_model_calls_separately_from_tool_effects(self):
        self.automate()
        self.begin(limits={"max_model_calls": 1, "max_tool_calls": 2})
        self.receive()
        self.respond(self.read, self.memory)
        self.finish("failed")
        events = self.events()
        native = self.check_session_routing(events)
        self.assertEqual(str(uuid.UUID(native)), native)
        self.assertNotEqual(native, self.handle["run_id"])
        self.assertEqual(events[-1]["payload"]["message"], "budget_exceeded")
        self.assertEqual(
            [e["payload"]["turn"] for e in events if e["kind"] == "model.requested"],
            [1],
        )
        self.assertEqual(
            [e["payload"]["call_id"] for e in events if e["kind"] == "tool.result"],
            ["r", "m"],
        )
        self.assertEqual(
            [
                e["payload"]["success"]
                for e in events
                if e["kind"] == "acp.request_outcome"
            ],
            [False],
        )

    def test_workspace_cutover_preserves_pending_run_and_private_archive(self):
        self.automate()
        self.begin(prompt="copper")
        self.receive()
        run = self.handle["run_id"]
        pinned = next(
            event["payload"]
            for event in self.events()
            if event["kind"] == "run.context_pinned"
        )
        self.client.close(kill=True)
        archive = [BINARY, "archive", "--root", self.root, "--db", self.database]

        def history(*args):
            return json.loads(subprocess.check_output([*archive, *args], timeout=10))

        before = history("events", run)
        self.assertEqual(
            [e["kind"] for e in before["events"][:3]],
            ["buffer.captured", "run.started", "run.context_pinned"],
        )
        self.assertTrue(
            all(e["run_id"] == run and "session_id" not in e for e in before["events"])
        )
        retired = subprocess.run(
            [*archive, "sessions"], capture_output=True, timeout=10
        )
        self.assertNotEqual(retired.returncode, 0)
        self.assertEqual(history("runs")["runs"], [])
        self.assertEqual(history("context", run), pinned)
        helper = REPOSITORY / ".agents/skills/teammates-context/scripts/context.py"
        saved = subprocess.check_output(
            [
                sys.executable,
                helper,
                "--binary",
                BINARY,
                "--db",
                self.database,
                "--root",
                self.root,
                "--run",
                run,
            ],
            timeout=10,
        )
        self.assertEqual(json.loads(saved)["run_context"], pinned)
        self.assertFalse(history("search", "copper")["events"])
        first = history("events", run, "--limit", "1")["events"][0]
        self.assertEqual(
            history("events", run, "--after", str(first["sequence"]))["events"],
            before["events"][1:],
        )
        wrong_root = subprocess.run(
            [
                BINARY,
                "archive",
                "--db",
                self.database,
                "--root",
                self.root.parent,
                "runs",
            ],
            capture_output=True,
            timeout=10,
        )
        self.assertNotEqual(wrong_root.returncode, 0)
        self.assertFalse(wrong_root.stdout)
        with sqlite3.connect(self.database) as connection:
            checkpoints = connection.execute(
                "SELECT subject FROM publications WHERE method='workspace.checkpoint' ORDER BY sequence"
            ).fetchall()
            self.assertEqual(checkpoints, [(None,)] * len(before["events"]))
            self.assertEqual(
                connection.execute("PRAGMA foreign_key_check").fetchall(), []
            )
            sequence = connection.execute(
                "INSERT INTO publications(method,after_frontiers,subject) SELECT 'task.created',frontiers,? FROM workspace_state",
                (run,),
            ).lastrowid
        client = Client(
            self.root,
            self.database,
            binary=BINARY,
            acp_config=self.root / "absent.json",
        )
        self.addCleanup(client.close)
        self.assertNotIn("acp", client.request("hello"))
        for method in (
            "_teammates/jobs.submit",
            "agent.list",
            "annotation.assign",
            "buffer.capture",
            "session.open",
            "session.events",
            "run.context",
            "run.start",
            "run.cancel",
            "permission.respond",
            "task.list",
            "responsibility.list",
            "memory.search",
            "proposal.commit",
        ):
            with self.subTest(method=method):
                self.assertEqual(
                    client.request_raw(method)["error"]["code"], "unknown_method"
                )
        head = client.request("workspace.subscribe")
        page = client.request(
            "workspace.changes", {"stream_id": head["stream_id"], "after": sequence - 1}
        )
        self.assertEqual(
            page["events"],
            [
                {
                    "method": "workspace.checkpoint",
                    "sequence": sequence,
                    "frontiers": head["frontiers"],
                }
            ],
        )
        client.close()
        self.assertEqual(history("events", run), before)
        self.assertEqual(history("context", run), pinned)
        self.automate()
        events = history("events", run)["events"]
        self.assertEqual(events[-1]["kind"], "run.interrupted")
        self.assertEqual(events[-2]["kind"], "acp.request_outcome")
        self.assertEqual(
            events[-2]["payload"],
            {"generation": "0", "success": False, "status": "interrupted"},
        )
        self.assertEqual(events[:-2], before["events"])

    def test_duplicate_request_cannot_change_a_workspace_mutation(self):
        params = dict(op_id=fixture_uuid("second"), path="second", text="one")
        first = self.workspace.request_raw(
            "document.open", params, request_id="same-id"
        )
        self.assertIn("result", first)
        self.assertEqual(
            self.workspace.request_raw("document.open", params, request_id="same-id"),
            first,
        )
        conflict = self.workspace.request_raw(
            "document.open", dict(params, text="two"), request_id="same-id"
        )
        self.assertEqual(conflict["error"]["code"], "request_id_reused")
        view = self.workspace.request(
            "document.read", dict(document_id=first["result"]["document_id"])
        )
        self.assertEqual(view["text"], "one")

    def test_restricted_command_cannot_forge_grants_or_use_a_child_session(self):
        self.config.write_text(
            json.dumps(
                {
                    "agents": {
                        "restricted": dict(backend=stdio_backend("restricted")),
                        "review": dict(
                            backend=stdio_backend("review"),
                            allow_read_file=True,
                            allow_read_context=True,
                        ),
                    }
                }
            )
        )
        self.automate()
        self.assertIn(
            "error",
            self.client.request_raw(
                "_teammates/jobs.submit", dict(self.start, profile_key="missing")
            ),
        )
        self.begin(profile_key="restricted", prompt="Just answer.")
        result = self.finish()
        self.assertEqual(result["answer"], "restricted: access denied")
        self.assertNotIn("draft", result)
        events = self.events()
        self.assertFalse(
            any(
                event["kind"] in {"tool.called", "tool.result", "proposal.created"}
                for event in events
            )
        )
        child = next(
            event["payload"]
            for event in events
            if event["kind"] == "acp.subagent_update"
        )
        self.assertEqual(child["actor"]["parent_id"], self.handle["actor"]["id"])
        self.assertEqual(child["actor"]["name"], "Reviewer")
        self.assertEqual(child["update"]["sessionId"], "child")
        pinned = next(
            event["payload"]
            for event in events
            if event["kind"] == "run.context_pinned"
        )
        self.assertNotIn("selection", pinned)
        self.begin(op_id=fixture_uuid("switch"), profile_key="review")
        self.assertIn("reviewed with 0 prior messages", self.finish()["answer"])

    def test_oversize_capture_denied_before_dispatch_keeps_connection_live(self):
        content = "\x01" * (256 * 1024 + 1)
        oversized = self.workspace.request(
            "document.open",
            dict(op_id=fixture_uuid("large"), path="large", text=content),
        )
        self.automate()
        command = dict(
            self.start,
            document_id=oversized["document_id"],
            frontiers=oversized["frontiers"],
        )
        denied = self.client.request_raw("_teammates/jobs.submit", command)
        self.assertEqual(denied["error"]["code"], "budget_exceeded")
        self.begin()
        self.receive()
        self.respond()
        self.finish()

    def test_scheduled_task_is_reserved_once_across_restart(self):
        self.automate()
        plan = self.schedule(trigger=dict(kind="manual"), allow_drafts=True)
        admitted = self.control("run", plan)
        self.assertEqual(admitted, self.control("run", plan))
        expected = scheduled_task_id(admitted["occurrence_id"])
        self.assertEqual(admitted["task_id"], expected)
        self.scope = dict(
            thread_id=admitted["run_thread_id"], run_id=admitted["run_id"]
        )
        self.receive()
        self.respond()
        self.assertEqual(self.finish()["task_id"], expected)
        self.automate()
        self.assertEqual(self.control("run", plan), admitted)
        self.assertEqual(
            {event["task_id"] for event in self.schedule_events()}, {expected}
        )

    def test_startup_denial_waits_for_verified_attachment(self):
        self.automate()
        plan = self.control("activate", self.schedule())
        self.client.close()
        profiles = json.loads(self.config.read_text())
        profiles["agents"]["review"]["allow_schedules"] = False
        self.config.write_text(json.dumps(profiles))
        with sqlite3.connect(self.database) as database:
            database.execute(
                "UPDATE responsibilities SET next_at=? WHERE id=?",
                (int(time.time()) - 60, plan["responsibility_id"]),
            )
        self.client = Client(
            self.root, self.database, acp_config=self.config, binary=AUTOMATION
        )
        self.addCleanup(self.client.close)
        deadline = time.monotonic() + TIMEOUT
        with sqlite3.connect(self.database) as database:
            while not database.execute(
                "SELECT 1 FROM responsibility_notifications"
            ).fetchone():
                self.assertLess(time.monotonic(), deadline)
                time.sleep(0.01)
        wrong = dict(self.enrollment, stream_id=fixture_uuid("wrong"))
        self.assertIn("error", self.client.request_raw("_teammates/jobs.attach", wrong))
        self.assertEqual(self.client.pending, [])
        self.client.request("_teammates/jobs.attach", self.enrollment)
        denial = self.client.wait_for(
            lambda message: message.get("method") == "_teammates/jobs.schedule_progress"
        )["params"]
        self.assertEqual(denial["denial"], "permission_denied")
        (saved,) = self.schedule_events()
        self.assertEqual(saved["occurrence_id"], denial["occurrence_id"])
        self.assertIsNone(saved["run_id"])
        self.assertEqual(saved["task_id"], scheduled_task_id(denial["occurrence_id"]))

    def test_automation_requires_acp_v2_framing_and_negotiation(self):
        self.client.close()
        for frame, code in [
            (dict(v=1, id="v1", method="hello", params=self.enrollment), -32600),
            (
                job_request("old", "initialize", dict(INITIALIZE, protocolVersion=1)),
                -32022,
            ),
        ]:
            with (
                self.subTest(frame=frame),
                subprocess.Popen(
                    [AUTOMATION, "--root", self.root, "--db", self.database],
                    env={**os.environ, "TEAMMATES_ACP_CONFIG": str(self.config)},
                    stdin=subprocess.PIPE,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                    text=True,
                ) as process,
            ):
                try:
                    process.stdin.write(json.dumps(frame) + "\n")
                    process.stdin.flush()
                    self.assertTrue(select.select([process.stdout], [], [], TIMEOUT)[0])
                    result = json.loads(process.stdout.readline())
                    self.assertEqual(result["jsonrpc"], "2.0")
                    self.assertEqual(result["error"]["code"], code)
                finally:
                    process.terminate()

    def test_private_extension_rejects_unattached_and_unknown_calls(self):
        self.client.close()
        jobs = Client(
            self.root, self.database, acp_config=self.config, binary=AUTOMATION
        )
        self.addCleanup(jobs.close)
        self.assertIn("error", jobs.request_raw("_teammates/jobs.agents"))
        self.assertIn("error", jobs.request_raw("initialize", INITIALIZE))
        self.assertIn(
            "error",
            jobs.request_raw(
                "_teammates/jobs.attach",
                dict(self.enrollment, stream_id=fixture_uuid("wrong")),
            ),
        )
        self.assertEqual(
            jobs.request("_teammates/jobs.attach", self.enrollment)["protocol_version"],
            2,
        )
        for method in [
            "agent.start",
            "hello",
            "permission.respond",
            "session/new",
            "session/prompt",
            "_teammates/agent.start",
            "_teammates/jobs.attach",
            "_teammates/jobs.run.start",
        ]:
            self.assertIn("error", jobs.request_raw(method, self.enrollment))

    def test_automation_cutover(self):
        annotation = self.client.request(
            "annotation.create",
            dict(
                op_id=fixture_uuid("note"),
                document_id=self.file,
                frontiers=self.document["frontiers"],
                start=0,
                end=4,
                body="Check this code",
            ),
        )
        self.automate()
        for method in [
            "session.open",
            "run.start",
            "document.open",
            "workspace.status",
        ]:
            self.assertIn("error", self.client.request_raw(method))
        assignment = dict(
            op_id=fixture_uuid("assign"),
            annotation_id=annotation["annotation_id"],
            profile_key="review",
        )
        self.assertIn(
            "error",
            self.client.request_raw(
                "_teammates/jobs.assign", dict(assignment, mode="direct")
            ),
        )
        for retired in ["actor_id", "agent_id", "execution_label", "id"]:
            self.assertIn(
                "error",
                self.client.request_raw(
                    "_teammates/jobs.assign", dict(assignment, **{retired: "writer"})
                ),
            )
        receipt = self.client.request("_teammates/jobs.assign", assignment)
        self.assertNotIn("id", receipt)
        self.assertEqual(receipt["profile_key"], "review")
        self.assertNotEqual(receipt["profile_key"], receipt["actor"]["id"])
        self.scope = {field: receipt[field] for field in ("run_id", "thread_id")}
        self.assertIn("Check this code", json.dumps(self.receive()))
        self.respond(self.memory)
        self.assertIn("evidence", self.results()["m"])
        self.respond()
        self.assertEqual(self.finish()["status"], "completed")
        self.assertNotEqual(receipt["thread_id"], self.start["thread_id"])
        update = self.client.event(
            "_teammates/jobs.assignment_updated", receipt["run_id"]
        )
        self.assertNotIn("id", update)
        self.assertEqual(update["task_id"], receipt["task_id"])
        self.assertEqual(update["status"], "completed")
        self.assertFalse(update["has_draft"])
        events = self.events()
        self.assertEqual(
            sum(item["kind"] == "acp.request_prepared" for item in events), 1
        )
        self.assertEqual(
            sum(item["kind"] == "acp.prompt_accepted" for item in events), 1
        )
        self.automate()
        self.assertEqual(
            receipt, self.client.request("_teammates/jobs.assign", assignment)
        )
        assigned = self.client.request(
            "_teammates/jobs.assignment", dict(task_id=receipt["task_id"])
        )
        self.assertNotIn("id", assigned)
        self.assertEqual(assigned["status"], "completed")
        self.assertEqual(
            [assigned], self.client.request("_teammates/jobs.assignments")["tasks"]
        )
        request = next(
            item["payload"]["request"]
            for item in events
            if item["kind"] == "acp.request_prepared"
        )
        self.assertEqual(request["idempotencyKey"], receipt["run_id"])
        self.assertIn(
            "error",
            self.client.request_raw(
                "_teammates/jobs.assign", dict(assignment, profile_key="reader")
            ),
        )
        self.begin(limits=dict(max_delegations=2))
        self.receive()
        self.respond(
            self.call(
                "question",
                "message",
                profile_key="reader",
                question="Review the latest edit.",
            )
        )
        self.receive()
        self.respond(answer="Looks good.")
        self.assertIn("Looks good.", json.dumps(self.results()))
        self.respond()
        self.finish()

    def test_automation_command_cancel_and_draft(self):
        self.config = Path(__file__).with_name("agents.json").resolve()
        self.automate()
        self.client.plan.write_text(json.dumps({"observe_cancel": True}))
        self.begin(profile_key="slow")
        for _ in range(200):
            if self.client.plan.with_suffix(".ready").exists():
                break
            time.sleep(0.02)
        self.assertTrue(self.client.plan.with_suffix(".ready").exists())
        for _ in range(100):
            if any(event["kind"] == "acp.prompt_accepted" for event in self.events()):
                break
            time.sleep(0.02)
        else:
            self.fail(
                "The accepted prompt was not recorded while the agent was still running"
            )
        self.client.request(
            "_teammates/jobs.cancel",
            dict(
                self.scope,
                op_id=fixture_uuid("stop"),
                generation=self.handle["generation"],
            ),
        )
        self.finish("cancelled")
        for _ in range(200):
            if self.client.plan.with_suffix(".cancelled").exists():
                break
            time.sleep(0.02)
        self.assertTrue(self.client.plan.with_suffix(".cancelled").exists())
        events = self.events()
        kinds = [event["kind"] for event in events]
        for kind in (
            "acp.request_prepared",
            "acp.prompt_accepted",
            "acp.request_outcome",
        ):
            self.assertEqual(kinds.count(kind), 1)
        self.assertEqual(self.check_session_routing(events), "fixture-slow")
        self.assertEqual(kinds[-2:], ["acp.request_outcome", "run.cancelled"])
        self.assertEqual(
            events[-2]["payload"],
            {"status": "cancelled", "success": False, "generation": "0"},
        )
        self.client.plan.unlink()
        selection = dict(
            document_id=self.file, frontiers=self.start["frontiers"], start=0, end=3
        )
        task = self.client.request(
            "_teammates/jobs.submit",
            dict(
                thread_id=self.start["thread_id"],
                selection=selection,
                prompt="Review",
                profile_key="teammates",
                op_id=fixture_uuid("review"),
            ),
        )
        self.scope = dict(thread_id=task["thread_id"], run_id=task["run_id"])
        result = self.finish()
        self.assertEqual(result["draft"]["mode"], "review")
        self.assertNotEqual(result["thread_id"], self.start["thread_id"])

    def test_automation_plan_transfer_and_selection(self):
        self.automate()
        plan = self.schedule(trigger=dict(kind="manual"), allow_drafts=True)
        self.automate()
        event = self.control("run", plan)
        self.assertEqual(event, self.control("run", plan))
        self.receive()
        self.respond(self.read)
        self.assertIn("receipt_id", self.results()["r"])
        self.respond()
        self.scope = dict(run_id=event["run_id"], thread_id=event["run_thread_id"])
        self.finish()
        selection = dict(
            document_id=self.file, frontiers=self.start["frontiers"], start=0, end=3
        )
        query = dict(
            op_id=fixture_uuid("selection"),
            profile_key="reader",
            thread_id=self.start["thread_id"],
            selection=selection,
            prompt="Explain my selection",
        )
        self.assertIn(
            "error",
            self.client.request_raw(
                "_teammates/jobs.submit", dict(query, source_hash="stale")
            ),
        )
        receipt = self.client.request("_teammates/jobs.submit", query)
        self.scope = {field: receipt[field] for field in ("run_id", "thread_id")}
        self.assertIn("pin", json.dumps(self.receive()))
        self.respond()
        self.finish()


if __name__ == "__main__":
    unittest.main(verbosity=2)
