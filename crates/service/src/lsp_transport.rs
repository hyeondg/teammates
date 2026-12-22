use std::collections::BTreeMap;
use std::path::Path;
use std::process::Stdio;
use std::sync::{Arc, Mutex, MutexGuard};

use anyhow::{Context, Result, bail, ensure};
use coordinates::lsp::Encoding;
use futures_util::StreamExt;
use language::{LspMirror, SyncKind};
use protocol::{MAX_FRAME_BYTES, RandomId};
use serde_json::{Value, json};
use tokio::io::AsyncWriteExt;
use tokio::process::{Child, ChildStdin, Command};
use tokio::sync::mpsc;
use tokio_util::bytes::{Buf, BytesMut};
use tokio_util::codec::{Decoder, FramedRead};
use url::Url;

use super::{Config, Snapshot};

#[derive(Debug)]
pub(super) struct ContentModified;

impl std::fmt::Display for ContentModified {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("content modified")
    }
}

struct Frames;

impl Decoder for Frames {
    type Error = anyhow::Error;
    type Item = Value;

    fn decode(&mut self, bytes: &mut BytesMut) -> Result<Option<Value>> {
        let Some(end) = bytes.windows(4).position(|part| part == b"\r\n\r\n") else {
            ensure!(bytes.len() <= 8192, "oversized LSP header");
            return Ok(None);
        };
        ensure!(end <= 8192, "oversized LSP header");
        let mut length = None;
        for line in std::str::from_utf8(&bytes[..end])?.lines() {
            let (key, value) = line.split_once(':').context("invalid LSP header")?;
            if key.eq_ignore_ascii_case("Content-Length") {
                ensure!(length.is_none(), "duplicate length");
                length = Some(value.trim().parse::<usize>()?);
            }
        }
        let length = length.context("missing content length")?;
        ensure!(length <= MAX_FRAME_BYTES, "oversized LSP frame");
        if bytes.len() < end + 4 + length {
            return Ok(None);
        }
        bytes.advance(end + 4);
        let message: Value = serde_json::from_slice(&bytes.split_to(length))?;
        ensure!(message["jsonrpc"] == "2.0", "invalid LSP message");
        Ok(Some(message))
    }
}

// The reader owns a reference only to its process generation. Never hold
// this lock across I/O or while decoding provider-controlled diagnostics.
#[derive(Clone, Default)]
struct Mirrors(Arc<Mutex<BTreeMap<String, LspMirror>>>);

impl Mirrors {
    fn lock(&self) -> Result<MutexGuard<'_, BTreeMap<String, LspMirror>>> {
        self.0
            .lock()
            .map_err(|_| anyhow::anyhow!("mirror lock poisoned"))
    }

    fn get(&self, uri: &str) -> Option<LspMirror> {
        self.lock().ok()?.get(uri).cloned()
    }

    fn publish(&self, generation: protocol::ServerGenerationId, params: &Value) -> Result<()> {
        let Some(uri) = params["uri"].as_str() else {
            return Ok(());
        };
        let Some(mut candidate) = self.get(uri) else {
            return Ok(());
        };
        if candidate.publish_diagnostics(generation, params)? {
            let mut mirrors = self.lock()?;
            if let Some(current) = mirrors.get_mut(uri)
                && current.version() == candidate.version()
                && current.generation() == generation
                && current.document_id() == candidate.document_id()
            {
                *current = candidate;
            }
        }
        Ok(())
    }
}

pub(super) struct Server {
    child: Child,
    reader: tokio::task::JoinHandle<()>,
    stdin: ChildStdin,
    incoming: mpsc::Receiver<Result<Value>>,
    sequence: u64,
    pub capabilities: Value,
    pub encoding: Encoding,
    pub generation: protocol::ServerGenerationId,
    pub server_version: Option<String>,
    mirrors: Mirrors,
    // Keep one high-water mark even after close. A reopened URI must never
    // accept a delayed notification belonging to a previous document.
    highest_version: i32,
}

impl Drop for Server {
    fn drop(&mut self) {
        // A descendant can retain stdout after the process is killed.
        self.reader.abort();
    }
}

impl Server {
    pub fn mirror(&self, uri: &str) -> Option<LspMirror> {
        self.mirrors.get(uri)
    }

    pub fn exited(&mut self) -> bool {
        self.reader.is_finished() || !matches!(self.child.try_wait(), Ok(None))
    }

    pub async fn start(config: &Config, root: &Path) -> Result<Self> {
        let mut child = Command::new(&config.command)
            .args(&config.args)
            .current_dir(root)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .spawn()?;
        let stdin = child.stdin.take().context("missing LSP stdin")?;
        let stdout = child.stdout.take().context("missing LSP stdout")?;
        let (tx, incoming) = mpsc::channel(8);
        let generation = protocol::ServerGenerationId::random();
        let mirrors = Mirrors::default();
        let publications = mirrors.clone();
        // Drain diagnostics even while idle so a full stdout pipe cannot stall didChange.
        let reader = tokio::spawn(async move {
            let mut stream = FramedRead::new(stdout, Frames);
            while let Some(frame) = stream.next().await {
                if let Ok(message) = &frame
                    && message.get("id").is_none()
                {
                    if message["method"] == "textDocument/publishDiagnostics"
                        && let Err(error) = publications.publish(generation, &message["params"])
                    {
                        eprintln!("rejected LSP diagnostic publication: {error}");
                    }
                    continue;
                }
                if tx.send(frame).await.is_err() {
                    break;
                }
            }
        });
        let mut server = Self {
            child,
            reader,
            stdin,
            incoming,
            sequence: 0,
            capabilities: Value::Null,
            encoding: Encoding::Utf16,
            server_version: None,
            generation,
            mirrors,
            highest_version: 0,
        };
        let root_uri =
            Url::from_directory_path(root).map_err(|_| anyhow::anyhow!("invalid root URI"))?;
        let init = server
      .request(
        "initialize",
        json!({
            "processId":std::process::id(),"rootUri":root_uri.as_str(),
            "clientInfo":{"name":"teammates","version":env!("CARGO_PKG_VERSION")},
            "capabilities":{
                "general":{"positionEncodings":["utf-8","utf-16","utf-32"]},
                "textDocument":{
                    "publishDiagnostics":{"versionSupport":true},
                    "definition":{"linkSupport":true},"declaration":{"linkSupport":true},
                    "typeDefinition":{"linkSupport":true},"implementation":{"linkSupport":true},
                    "hover":{"contentFormat":["plaintext","markdown"]},
                    "documentSymbol":{"hierarchicalDocumentSymbolSupport":true}
                }
            }
        }),
      )
      .await?
      .context("server rejected initialization")?;
        server.server_version = init["serverInfo"]["version"]
            .as_str()
            .map(|value| value.chars().take(128).collect());
        server.capabilities = init["capabilities"].clone();
        server.encoding = Encoding::parse(&server.capabilities["positionEncoding"])?;
        server.notify("initialized", json!({})).await?;
        Ok(server)
    }

    async fn write(&mut self, value: Value) -> Result<()> {
        let body = serde_json::to_vec(&value)?;
        ensure!(body.len() <= MAX_FRAME_BYTES, "oversized LSP request");
        self.stdin
            .write_all(format!("Content-Length: {}\r\n\r\n", body.len()).as_bytes())
            .await?;
        self.stdin.write_all(&body).await?;
        self.stdin.flush().await?;
        Ok(())
    }

    async fn notify(&mut self, method: &str, params: Value) -> Result<()> {
        self.write(json!({"jsonrpc":"2.0","method":method,"params":params}))
            .await
    }

    pub fn supports(&self, capability: &str) -> bool {
        let value = &self.capabilities[capability];
        value == true || value.is_object()
    }

    // None represents a provider error. JSON null is a successful empty lookup.
    pub async fn request(&mut self, method: &str, params: Value) -> Result<Option<Value>> {
        self.sequence += 1;
        self.write(json!({"jsonrpc":"2.0","id":self.sequence,"method":method,"params":params}))
            .await?;
        loop {
            let message = self.incoming.recv().await.context("LSP closed stdout")??;
            if let Some(method) = message["method"].as_str() {
                let id = &message["id"];
                let response = match method {
                    "workspace/configuration" => {
                        let count = message["params"]["items"].as_array().map_or(0, Vec::len);
                        ensure!(count <= 256, "oversized configuration request");
                        json!({"jsonrpc":"2.0","id":id,"result":vec![Value::Null;count]})
                    }
                    "workspace/codeLens/refresh" | "window/workDoneProgress/create" => {
                        json!({"jsonrpc":"2.0","id":id,"result":null})
                    }
                    _ => {
                        json!({"jsonrpc":"2.0","id":id,"error":{"code":-32601,"message":"Unsupported client request"}})
                    }
                };
                self.write(response).await?;
                continue;
            }
            ensure!(message["id"] == self.sequence, "unexpected LSP response ID");
            if message["error"]["code"] == -32801 {
                bail!(ContentModified);
            }
            if message.get("error").is_some() {
                return Ok(None);
            }
            return Ok(Some(
                message.get("result").context("missing LSP result")?.clone(),
            ));
        }
    }

    pub async fn sync(&mut self, config: &Config, snapshot: &Snapshot) -> Result<()> {
        let kind = SyncKind::negotiate(&self.capabilities["textDocumentSync"])?;
        let closed: Vec<_> = {
            let mut mirrors = self.mirrors.lock()?;
            let mut closed = Vec::new();
            mirrors.retain(|uri, old| {
                let keep = snapshot
                    .documents
                    .get(uri)
                    .is_some_and(|new| new.id == old.document_id());
                if !keep {
                    closed.push(uri.clone());
                }
                keep
            });
            closed
        };
        for uri in closed {
            self.notify("textDocument/didClose", json!({"textDocument":{"uri":uri}}))
                .await?;
        }
        let opening_version = self.highest_version.checked_add(1);
        for (uri, doc) in &snapshot.documents {
            let (mirror, method, params) = if let Some(old) = self.mirror(uri) {
                let Some((next, params)) = old.change(doc.snapshot(), kind)? else {
                    continue;
                };
                (next, "textDocument/didChange", params)
            } else {
                let version = opening_version.context("LSP version exhausted")?;
                let mirror = LspMirror::open(
                    self.generation,
                    uri,
                    doc.id,
                    self.encoding,
                    version,
                    doc.snapshot(),
                )?;
                (
                    mirror,
                    "textDocument/didOpen",
                    json!({"textDocument":{"uri":uri,"languageId":config.language_id,"version":version,"text":doc.text()}}),
                )
            };
            // Register before writing so a fast server cannot outrun the reader.
            // Job owns the entire generation until both sync and query succeed.
            self.highest_version = self.highest_version.max(mirror.version());
            self.mirrors.lock()?.insert(uri.clone(), mirror);
            self.notify(method, params).await?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn fragmented_frames_reject_ambiguous_and_oversized_lengths() -> Result<()> {
        let mut frames = Frames;
        let mut bytes = BytesMut::from("Content-Length: 24\r\n\r\n{\"jsonrpc\":\"2.0\",");
        assert!(frames.decode(&mut bytes)?.is_none());
        bytes.extend_from_slice(b"\"id\":1}");
        assert_eq!(
            frames.decode(&mut bytes)?.context("missing frame")?["id"],
            1
        );
        for header in [
            "Content-Length: 999999999",
            "Content-Length: 1\r\nContent-Length: 1",
            "x: 1",
        ] {
            let mut input = BytesMut::from(format!("{header}\r\n\r\n").as_bytes());
            assert!(frames.decode(&mut input).is_err());
        }
        Ok(())
    }
}
