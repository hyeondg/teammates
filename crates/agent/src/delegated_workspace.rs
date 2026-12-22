use std::sync::Arc;

use acp_tool::{
    DocumentReader, DraftStore, ProposePatchTool, ReadFileTool, ToolCallContext, ToolRegistry,
};
use agent_client_protocol::v2::ConnectionTo;
use agent_client_protocol::v2::schema::{self, SessionId, SessionUpdate, StateUpdate};
use agent_client_protocol::{Client, UntypedMessage};
use anyhow::{Context, Result, ensure};
use protocol::{Grants, Permission, ToolPermissionMode};
use schemars::JsonSchema;
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::sync::Mutex;

use crate::Call;
use crate::external_agent::MODEL_EVENT;
use crate::native_tools::RigSchema;
use crate::thread_environment::ThreadEnvironment;
use crate::thread_event::{AuditSink, ModelAudit, Progress};

#[derive(Deserialize)]
struct Checkout {
    workspace_id: protocol::WorkspaceId,
    source_id: protocol::ReviewSourceId,
    content_hash: protocol::ContentHash,
    document_id: protocol::DocumentId,
    thread_id: protocol::ThreadId,
    #[serde(with = "protocol::frontiers")]
    frontiers: protocol::Frontiers,
    path: protocol::ProjectPath,
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(super) struct ReadFileInput {}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub(super) struct ProposePatchInput {
    text: String,
}

// Only tools for the same submission share a read receipt. A later prompt
// in the same ACP session must obtain its own authorization and receipt.
#[derive(Default)]
struct Review {
    receipt: Option<(usize, protocol::ReadReceiptId)>,
    staged: bool,
}

pub(super) struct DelegatedWorkspace {
    session: SessionId,
    client: ConnectionTo<Client>,
    model_events: bool,
    checkout: Option<Checkout>,
    read: ToolPermissionMode,
    stage: ToolPermissionMode,
    review: Mutex<Review>,
    journal: crate::db::Journal,
}

fn negotiated(capability: &Value, method: &str) -> bool {
    capability["version"] == 1
        && capability["methods"]
            .as_array()
            .is_some_and(|methods| methods.iter().any(|name| name == method))
}

impl DelegatedWorkspace {
    pub(super) fn bind(
        session: SessionId,
        client: ConnectionTo<Client>,
        source: &Value,
        capabilities: &Value,
        grants: Grants,
        journal: crate::db::Journal,
    ) -> Result<ThreadEnvironment> {
        // A missing or malformed checkout still allows a text-only conversation.
        let checkout = serde_json::from_value::<Checkout>(source.clone()).ok();
        let meta = &capabilities["_meta"];
        let mut read = ToolPermissionMode::Deny;
        let mut stage = ToolPermissionMode::Deny;
        if let Some(source) = &checkout
            && negotiated(&meta["teammates/workspace"], "document.read")
        {
            read = grants.decision(Permission::ReadFile, source.path.as_str());
            if read != ToolPermissionMode::Deny
                && negotiated(&meta["teammates/candidate"], "candidate.stage")
            {
                stage = grants.decision(Permission::ProposeEdit, source.path.as_str());
            }
        }

        let workspace = Arc::new(Self {
            session: session.clone(),
            client,
            model_events: meta["teammates/model_event"] == true,
            checkout,
            read,
            stage,
            review: Mutex::default(),
            journal,
        });
        let mut tools = ToolRegistry::<RigSchema>::default();
        tools.register(
            ReadFileTool(workspace.clone()),
            read != ToolPermissionMode::Deny,
        )?;
        tools.register(
            ProposePatchTool(workspace.clone()),
            stage != ToolPermissionMode::Deny,
        )?;
        let progress = (meta["teammates/thread_event"] == true).then(|| {
            let client = workspace.client.clone();
            Progress::new(session, move |event| {
                // Notifications cannot acquire a responder or fail the model turn.
                if let Ok(notification) = UntypedMessage::new("_teammates/thread_event", event) {
                    let _ = client.send_notification(notification);
                }
            })
        });
        Ok(ThreadEnvironment::new(
            tools.freeze(None),
            workspace,
            progress,
        ))
    }

    async fn callback(&self, method: &str, mut params: Value) -> Result<Value> {
        params["sessionId"] = json!(self.session);
        let request = UntypedMessage::new(method, params)?;
        self.client
            .send_request(request)
            .block_task()
            .await
            .context("tool_receipt_error")
    }

    async fn authorize(&self, mode: ToolPermissionMode, call: &Call, path: &str) -> Result<bool> {
        match mode {
            ToolPermissionMode::Allow => return Ok(true),
            ToolPermissionMode::Deny => return Ok(false),
            ToolPermissionMode::Confirm => {}
        }
        let permission = acp_tool::permission::request(&self.session, call, path);
        self.state(StateUpdate::RequiresAction(
            schema::RequiresActionStateUpdate::new(),
        ))?;
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(90),
            self.client.send_request(permission).block_task(),
        )
        .await;
        self.state(StateUpdate::Running(schema::RunningStateUpdate::new()))?;
        let Ok(Ok(response)) = result else {
            return Ok(false);
        };
        Ok(acp_tool::permission::allowed(&response))
    }

    fn state(&self, state: StateUpdate) -> Result<()> {
        self.client
            .send_notification(schema::UpdateSessionNotification::new(
                self.session.clone(),
                SessionUpdate::StateUpdate(state),
            ))?;
        Ok(())
    }

    async fn read_document(&self, source: &Checkout) -> Result<(protocol::ReadReceiptId, Value)> {
        let frontiers = protocol::encode_frontiers(&source.frontiers);
        let mut result = self
            .callback(
                "_teammates/document.read",
                json!({"document_id":source.document_id,"frontiers":frontiers}),
            )
            .await?;
        let text = result["text"].as_str().context("source_mismatch")?;
        ensure!(
            result["source"]["workspace_id"] == source.workspace_id.to_string()
                && result["source"]["source_id"] == source.source_id.to_string()
                && result["source"]["content_hash"] == source.content_hash.as_str()
                && result["source"]["document_id"] == source.document_id.to_string()
                && result["source"]["thread_id"] == source.thread_id.to_string()
                && result["source"]["frontiers"] == frontiers
                && result["source"]["path"] == source.path.as_str()
                && source.content_hash.matches(text.as_bytes()),
            "source_mismatch"
        );
        let receipt = protocol::ReadReceiptId::parse(
            result["read_receipt"]
                .as_str()
                .context("missing_read_receipt")?,
            "read_receipt",
        )?;
        Ok((receipt, result["text"].take()))
    }
}

impl AuditSink for DelegatedWorkspace {
    fn record<'a>(
        &'a self,
        audit: ModelAudit<'a>,
    ) -> futures_util::future::BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            if let ModelAudit::Responded { usage, .. } | ModelAudit::Summary { usage, .. } = &audit
            {
                self.journal.usage(usage)?;
            }
            let (kind, payload) = audit.wire()?;
            if self.model_events {
                self.callback(MODEL_EVENT, json!({"kind":kind,"payload":payload}))
                    .await?;
            }
            Ok(())
        })
    }
}

fn denied() -> Value {
    json!({"error":"permission_denied"})
}

impl DocumentReader for DelegatedWorkspace {
    type Input = ReadFileInput;
    type Output = Value;
    const DESCRIPTION: &'static str = "Read the captured file.";

    async fn read(
        &self,
        context: ToolCallContext,
        input: serde_json::Result<Self::Input>,
    ) -> Result<Value> {
        let Some(source) = &self.checkout else {
            return Ok(denied());
        };
        if self.read == ToolPermissionMode::Deny {
            return Ok(denied());
        }
        if input.is_err() {
            return Ok(json!({"error":"invalid_arguments"}));
        }
        if !self
            .authorize(self.read, &context.call, source.path.as_str())
            .await?
        {
            return Ok(denied());
        }
        let invocation = self.journal.begin("read")?;
        let (receipt, text) = self.read_document(source).await?;
        self.journal.acknowledge(invocation, receipt)?;
        self.review.lock().await.receipt = Some((context.turn, receipt));
        Ok(json!({"text":text}))
    }
}

impl DraftStore for DelegatedWorkspace {
    type Input = ProposePatchInput;
    type Output = Value;
    const DESCRIPTION: &'static str = "After reading, draft a complete replacement for review.";

    async fn propose(
        &self,
        context: ToolCallContext,
        input: serde_json::Result<Self::Input>,
    ) -> Result<Value> {
        let Some(source) = &self.checkout else {
            return Ok(denied());
        };
        let review = self.review.lock().await;
        if self.stage == ToolPermissionMode::Deny || review.staged {
            return Ok(denied());
        }
        // The model generated sibling calls before seeing this batch's read.
        let Some((_, receipt)) = review.receipt.filter(|(turn, _)| *turn < context.turn) else {
            return Ok(json!({"error":"prior_read_required"}));
        };
        drop(review);
        let Ok(ProposePatchInput { text }) = input else {
            return Ok(json!({"error":"invalid_patch"}));
        };
        if !self
            .authorize(self.stage, &context.call, source.path.as_str())
            .await?
        {
            return Ok(denied());
        }
        let mut review = self.review.lock().await;
        if review.staged
            || !review
                .receipt
                .is_some_and(|(turn, id)| turn < context.turn && id == receipt)
        {
            return Ok(denied());
        }
        // An interrupted callback can already have staged a candidate.
        review.staged = true;
        drop(review);
        let invocation = self.journal.begin("stage")?;
        let staged = self
            .callback(
                "_teammates/candidate.stage",
                json!({"read_receipt":receipt,"text":text}),
            )
            .await?;
        let candidate = protocol::ReviewCandidateId::parse(
            staged["candidate_id"]
                .as_str()
                .context("invalid_candidate")?,
            "candidate_id",
        )?;
        let digest = staged["digest"].as_str().context("invalid_candidate")?;
        ensure!(
            candidate == protocol::ReviewCandidateId::for_source(source.source_id)
                && staged["status"] == "pending"
                && digest.len() == 64
                && digest.bytes().all(|b| b.is_ascii_hexdigit()),
            "invalid_candidate"
        );
        self.journal.acknowledge(invocation, candidate)?;
        Ok(json!({"status":"pending","candidate_id":candidate,"digest":digest}))
    }
}
