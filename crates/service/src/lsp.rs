//! Opt-in language servers for the private owner. Only immutable document
//! mirrors cross the async boundary. The owner assembles any source evidence.

#[path = "lsp_query.rs"]
mod query;
#[path = "lsp_transport.rs"]
mod transport;

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, ensure};
use coordinates::ByteRange;
use protocol::{MAX_FRAME_BYTES, Method};
use query::Report;
use semantic::SemanticIndex;
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::sync::{Mutex, OwnedMutexGuard};
use transport::Server;
use url::Url;
use workspace::{Document, Workspace};

use super::validate_source_path;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Manifest {
    schema_version: u32,
    servers: Vec<Config>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    language_id: String,
    extensions: Vec<String>,
    command: PathBuf,
    #[serde(default)]
    args: Vec<String>,
    timeout_ms: Option<u64>,
    #[serde(default)]
    references: bool,
}

struct Provider {
    config: Arc<Config>,
    session: Arc<Mutex<Option<Server>>>,
}

#[derive(Default)]
pub struct Manager {
    by_extension: BTreeMap<String, Arc<Provider>>,
}

struct Snapshot {
    operation: Method,
    root: PathBuf,
    frontiers: String,
    documents: BTreeMap<String, Arc<Document>>,
    uri: String,
    selection: ByteRange,
    positions: BTreeSet<usize>,
}

pub struct Job {
    config: Arc<Config>,
    session: OwnedMutexGuard<Option<Server>>,
    snapshot: Snapshot,
}

pub struct Completion {
    // Keep exclusive access until the owner validates this exact mirror.
    session: OwnedMutexGuard<Option<Server>>,
    answer: Value,
    snapshot: Snapshot,
    report: Result<Report>,
}

impl Manager {
    pub fn load(path: Option<&Path>) -> Result<Self> {
        let mut manager = Self::default();
        let Some(path) = path else {
            return Ok(manager);
        };
        let manifest: Manifest =
            serde_json::from_slice(&std::fs::read(path).context("cannot read LSP configuration")?)
                .context("invalid LSP configuration")?;
        ensure!(
            manifest.schema_version == 1,
            "unsupported LSP manifest version"
        );
        for config in manifest.servers {
            ensure!(
                config.command.is_absolute(),
                "LSP command must be an absolute executable path"
            );
            ensure!(
                !config.language_id.is_empty() && !config.extensions.is_empty(),
                "missing LSP language or extensions"
            );
            ensure!(
                (1..=30000).contains(&config.timeout_ms.unwrap_or(1500)),
                "invalid LSP timeout"
            );
            let provider = Arc::new(Provider {
                config: Arc::new(config),
                session: Arc::default(),
            });
            for ext in &provider.config.extensions {
                ensure!(
                    !ext.is_empty() && !ext.contains(['.', '/', '\\']),
                    "invalid LSP extension"
                );
                ensure!(
                    manager
                        .by_extension
                        .insert(ext.clone(), provider.clone())
                        .is_none(),
                    "ambiguous LSP extension: {ext}"
                );
            }
        }
        Ok(manager)
    }

    fn provider(&self, path: &str) -> Option<&Arc<Provider>> {
        self.by_extension
            .get(Path::new(path).extension()?.to_str()?)
    }

    pub fn advertise(&self, result: &mut Value) {
        if !self.by_extension.is_empty()
            && let Some(capabilities) = result.get_mut("capabilities").and_then(Value::as_array_mut)
        {
            capabilities.push("lsp_selection_context".into());
        }
    }

    pub fn prepare(
        &self,
        workspace: &Workspace,
        operation: Method,
        page: &mut Value,
    ) -> Option<Job> {
        if !page["root"].is_object() {
            return None;
        }
        let source = &page["root"];
        let Some(provider) = self.provider(source["path"].as_str()?) else {
            page["coverage"]["lsp"] = "unconfigured".into();
            return None;
        };
        let frontiers = page["frontiers"].as_str()?;
        if frontiers != protocol::encode_frontiers(&workspace.primary().current_frontiers()) {
            page["coverage"]["lsp"] = "historical".into();
            return None;
        }
        if operation == Method::LspReferences && !provider.config.references {
            page["coverage"]["lsp"] = "unsupported".into();
            return None;
        }
        let Ok(mut session) = provider.session.clone().try_lock_owned() else {
            page["coverage"]["lsp"] = "busy".into();
            return None;
        };
        if operation == Method::LspStatus {
            let mut status = json!({"language_id":provider.config.language_id, "references_enabled":provider.config.references});
            if session.as_mut().is_some_and(Server::exited) {
                *session = None;
            }
            let coverage = match session.as_mut() {
                Some(server) => {
                    status["generation"] = json!(server.generation);
                    status["encoding"] = json!(server.encoding.name());
                    status["server_version"] = json!(server.server_version);
                    status["methods"] = json!(server.methods(&provider.config));
                    "ready"
                }
                _ => "configured",
            };
            page["lsp"] = json!({"provider":status});
            page["coverage"]["lsp"] = json!(coverage);
            return None;
        }
        let mut documents = BTreeMap::new();
        let mut source_uri = None;
        let mut bytes = 0;
        let snapshot = match workspace.primary().cached_snapshot() {
            Ok(snapshot) => snapshot,
            Err(error) => {
                eprintln!("failed to prepare LSP workspace snapshot: {error}");
                page["coverage"]["lsp"] = "unavailable".into();
                return None;
            }
        };
        for document in snapshot.unambiguous_documents() {
            let path = document.path.to_str()?;
            if !self
                .provider(path)
                .is_some_and(|other| Arc::ptr_eq(other, provider))
                || validate_source_path(workspace.root(), path).is_err()
            {
                continue;
            }
            bytes += document.byte_length();
            if documents.len() >= 256 || bytes > 16 * 1024 * 1024 {
                page["coverage"]["lsp"] = "mirror_limit".into();
                return None;
            }
            let uri = Url::from_file_path(workspace.root().join(path))
                .ok()?
                .to_string();
            if source["document_id"] == document.id.to_string() {
                source_uri = Some(uri.clone());
            }
            if documents.contains_key(&uri) {
                page["coverage"]["lsp"] = "unavailable_path".into();
                return None;
            }
            documents.insert(uri, Arc::clone(document));
        }
        let Some(uri) = source_uri else {
            page["coverage"]["lsp"] = "unavailable_path".into();
            return None;
        };
        let selection = coordinates::selection(source).ok()?;
        let mut positions = BTreeSet::new();
        if let Some(references) = page["semantic"]["references"].as_array() {
            for reference in references {
                if let Ok(range) = coordinates::selection(&reference["range"]) {
                    positions.insert(range.start);
                }
            }
        }
        if let Some(regions) = page["semantic"]["regions"].as_array() {
            for region in regions {
                if let Ok(range) = coordinates::selection(&region["name_range"])
                    && selection.contains(&range.start)
                {
                    positions.insert(range.start);
                }
            }
        }
        if positions.is_empty() && operation != Method::LspDiagnostics {
            positions.insert(selection.start);
        }
        let snapshot = Snapshot {
            operation,
            root: workspace.root().to_path_buf(),
            frontiers: frontiers.into(),
            documents,
            uri,
            selection,
            positions,
        };
        Some(Job {
            config: provider.config.clone(),
            session,
            snapshot,
        })
    }
}

impl Job {
    pub async fn run(mut self, answer: Value) -> Completion {
        let duration = Duration::from_millis(self.config.timeout_ms.unwrap_or(1500));
        let result = tokio::time::timeout(duration, async {
            // Removing the server before the first await also covers external
            // cancellation. A partial frame or speculative mirror dies with it.
            let mut session = self.session.take();
            let mut server = if session.as_mut().is_none_or(Server::exited) {
                Server::start(&self.config, &self.snapshot.root).await?
            } else {
                session.context("missing LSP session")?
            };
            server.sync(&self.config, &self.snapshot).await?;
            let report = server.query(&self.snapshot, &self.config).await?;
            *self.session = Some(server);
            Ok(report)
        })
        .await;
        let report = match result {
            Ok(report) => report,
            Err(timeout) => Err(timeout.into()),
        };
        Completion {
            session: self.session,
            answer,
            snapshot: self.snapshot,
            report,
        }
    }
}

impl Completion {
    pub fn finish(mut self, workspace: &mut Workspace, semantics: &SemanticIndex) -> Value {
        let snapshot = &self.snapshot;
        let status = if snapshot.frontiers
            != protocol::encode_frontiers(&workspace.primary().current_frontiers())
            || snapshot.documents.values().any(|doc| {
                doc.path_str()
                    .and_then(|path| validate_source_path(workspace.root(), path))
                    .is_err()
            }) {
            "stale"
        } else {
            match self.report {
                Err(error) if error.is::<transport::ContentModified>() => "stale",
                Err(error) if error.is::<tokio::time::error::Elapsed>() => "timeout",
                Err(_) => "unavailable",
                Ok(report)
                    if self.session.as_mut().is_none_or(|server| {
                        server.exited() || !report.current(server, snapshot)
                    }) =>
                {
                    "stale"
                }
                Ok(report) if report.unsupported => "unsupported",
                Ok(report) => match report.expand(workspace, semantics, snapshot) {
                    Ok(value) => {
                        let status = if snapshot.operation == Method::LspDiagnostics
                            && value["diagnostic_status"] == "pending"
                        {
                            "pending"
                        } else if value["partial"] == true {
                            "partial"
                        } else {
                            "ready"
                        };
                        self.answer["lsp"] = value;
                        if serde_json::to_vec(&self.answer)
                            .is_ok_and(|bytes| bytes.len() <= MAX_FRAME_BYTES - 1024)
                        {
                            status
                        } else {
                            self.answer["lsp"] = Value::Null;
                            "frame_limit"
                        }
                    }
                    Err(_) => "unavailable",
                },
            }
        };
        self.answer["coverage"]["lsp"] = json!(status);
        self.answer
    }
}

#[cfg(test)]
mod tests {
    use std::fs;

    use protocol::{OperationId, RandomId};

    use super::*;

    fn prepare(
        manager: &Manager,
        workspace: &Workspace,
        id: &str,
        method: Method,
    ) -> Result<(Job, Value)> {
        let mut page = json!({"frontiers":protocol::encode_frontiers(&workspace.primary().current_frontiers()),
            "root":{"document_id":id,"path":"main.fx","start":0,"end":workspace.primary().document(id,None)?.byte_length()}});
        let job = manager
            .prepare(workspace, method, &mut page)
            .context("expected live LSP job")?;
        Ok((job, page))
    }

    #[tokio::test]
    async fn stdio_diagnostics_follow_the_mirror_and_revalidate_the_workspace() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let root = temp.path().join("project");
        fs::create_dir(&root)?;
        let db = temp.path().join("workspace.sqlite");
        drop(store::Store::open_workspace(&db, &root)?);
        let mut workspace = Workspace::open(&db, &root)?;
        let semantics = SemanticIndex::default();
        let source = workspace.request(
            Method::DocumentOpen,
            json!({"op_id":OperationId::random(),"path":"main.fx","text":"🙂 run()"}),
        )?;
        let id = source["document_id"].as_str().context("document id")?;
        let script = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../tests/lsp.py")
            .canonicalize()?;
        let python = std::env::split_paths(&std::env::var_os("PATH").context("missing PATH")?)
            .map(|path| path.join("python3"))
            .find(|path| path.is_file())
            .context("missing python3")?;
        let manifest = temp.path().join("lsp.json");
        fs::write(
            &manifest,
            serde_json::to_vec(&json!({"schema_version":1,"servers":[{
                "language_id":"fixture","extensions":["fx"],"command":python,"args":[script,"--fixture"],"timeout_ms":5000
            }]}))?,
        )?;
        let manager = Manager::load(Some(&manifest))?;
        // The hover response follows the publication on the same stdout pipe.
        let (job, page) = prepare(&manager, &workspace, id, Method::LspHover)?;
        let hover = job.run(page).await.finish(&mut workspace, &semantics);
        assert_eq!(hover["coverage"]["lsp"], "ready", "{hover}");
        let (job, page) = prepare(&manager, &workspace, id, Method::LspDiagnostics)?;
        let answer = job.run(page).await.finish(&mut workspace, &semantics);
        assert_eq!(
            answer["lsp"]["diagnostics"],
            json!([{"message":"check run","source":"fixture","code":42,"severity":2,"range":{"start":5,"end":8}}])
        );
        let (job, page) = prepare(&manager, &workspace, id, Method::LspDiagnostics)?;
        let stale = job.run(page).await;
        workspace.request(
            Method::DocumentEdit,
            json!({
                "op_id":OperationId::random(),"document_id":id,"base_frontiers":answer["frontiers"],
                "edits":[{"start":5,"end":8,"text":"call"},{"start":10,"end":10,"text":"!"}]
            }),
        )?;
        let rejected = stale.finish(&mut workspace, &semantics);
        assert_eq!(rejected["coverage"]["lsp"], "stale");
        assert!(rejected.get("lsp").is_none());
        let (job, page) = prepare(&manager, &workspace, id, Method::LspHover)?;
        let hover = job.run(page).await.finish(&mut workspace, &semantics);
        assert_eq!(hover["coverage"]["lsp"], "ready", "{hover}");
        let changes: Value = serde_json::from_str(&fs::read_to_string(root.join("changes"))?)?;
        assert_eq!(
            changes["contentChanges"],
            json!([
                {"range":{"start":{"line":0,"character":8},"end":{"line":0,"character":8}},"text":"!"},
                {"range":{"start":{"line":0,"character":3},"end":{"line":0,"character":6}},"text":"call"}
            ])
        );
        let (job, page) = prepare(&manager, &workspace, id, Method::LspDiagnostics)?;
        let current = job.run(page).await.finish(&mut workspace, &semantics);
        assert_eq!(current["lsp"]["provider"]["source_version"], 2);
        assert_eq!(current["lsp"]["diagnostics"], json!([]));
        workspace.request(
            Method::DocumentRename,
            json!({"op_id":OperationId::random(),"document_id":id,"path":"moved.txt"}),
        )?;
        let replacement = workspace.request(
            Method::DocumentOpen,
            json!({"op_id":OperationId::random(),"path":"main.fx","text":"🙂 run()"}),
        )?;
        let reopened = replacement["document_id"]
            .as_str()
            .context("replacement id")?;
        assert_ne!(id, reopened);
        let (job, page) = prepare(&manager, &workspace, reopened, Method::LspHover)?;
        let result = job.run(page).await.finish(&mut workspace, &semantics);
        assert_eq!(
            result["lsp"]["provider"]["generation"],
            current["lsp"]["provider"]["generation"]
        );
        assert_eq!(result["lsp"]["provider"]["source_version"], 3, "{result}");
        assert!(fs::read_to_string(root.join("methods"))?.contains("textDocument/didClose"));
        fs::write(root.join("no-diagnostics"), "")?;
        let restarted = Manager::load(Some(&manifest))?;
        let (job, page) = prepare(&restarted, &workspace, reopened, Method::LspDiagnostics)?;
        let pending = job.run(page).await.finish(&mut workspace, &semantics);
        assert_ne!(
            pending["lsp"]["provider"]["generation"],
            result["lsp"]["provider"]["generation"]
        );
        assert_eq!(pending["coverage"]["lsp"], "pending");
        assert!(pending["lsp"].get("diagnostics").is_none());
        Ok(())
    }
}
