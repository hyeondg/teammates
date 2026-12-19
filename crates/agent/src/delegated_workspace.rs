use crate::model_events::{ModelEventSink, ModelEvents};
use crate::tools::{
    DocumentReader, DraftStore, ProposePatchTool, ReadFileTool, ToolCallContext, ToolSet,
};
use crate::{Call, MODEL_EVENT};
use agent_client_protocol::{
    Client, UntypedMessage,
    v2::{
        ConnectionTo,
        schema::{self, SessionUpdate, StateUpdate},
    },
};
use anyhow::{Context, Result, ensure};
use protocol::{Grants, Permission, ToolPermissionMode};
use schemars::JsonSchema;
use serde::Deserialize;
use serde_json::{Value, json};
use std::sync::Arc;
use tokio::sync::Mutex;

#[derive(Deserialize)]
struct Checkout {
    document_id: protocol::DocumentId,
    thread_id: protocol::ThreadId,
    #[serde(with = "protocol::frontiers")]
    frontiers: protocol::Frontiers,
    path: String,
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
    session: protocol::RigSessionId,
    client: ConnectionTo<Client>,
    model_events: bool,
    checkout: Option<Checkout>,
    read: ToolPermissionMode,
    stage: ToolPermissionMode,
    review: Mutex<Review>,
}

fn negotiated(capability: &Value, method: &str) -> bool {
    capability["version"] == 1
        && capability["methods"]
            .as_array()
            .is_some_and(|methods| methods.iter().any(|name| name == method))
}

impl DelegatedWorkspace {
    pub(super) fn tools(
        session: protocol::RigSessionId,
        client: ConnectionTo<Client>,
        source: &Value,
        capabilities: &Value,
        grants: Grants,
    ) -> Result<(ToolSet, ModelEvents)> {
        // A missing or malformed checkout still allows a text-only conversation.
        let checkout = serde_json::from_value::<Checkout>(source.clone()).ok();
        let meta = &capabilities["_meta"];
        let mut read = ToolPermissionMode::Deny;
        let mut stage = ToolPermissionMode::Deny;
        if let Some(source) = &checkout
            && negotiated(&meta["teammates/workspace"], "document.read")
        {
            read = grants.decision(Permission::ReadFile, &source.path);
            if read != ToolPermissionMode::Deny
                && negotiated(&meta["teammates/candidate"], "candidate.stage")
            {
                stage = grants.decision(Permission::ProposeEdit, &source.path);
            }
        }

        let workspace = Arc::new(Self {
            session,
            client,
            model_events: meta["teammates/model_event"] == true,
            checkout,
            read,
            stage,
            review: Mutex::default(),
        });
        let mut tools = ToolSet::new(16, 8);
        tools.add(
            ReadFileTool(workspace.clone()),
            read != ToolPermissionMode::Deny,
        )?;
        tools.add(
            ProposePatchTool(workspace.clone()),
            stage != ToolPermissionMode::Deny,
        )?;
        Ok((tools, workspace))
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
        let name = &call.name;
        let title = format!("Allow {name} on {path}?");
        let tool =
            schema::ToolCallUpdate::new(schema::ToolCallId::new(protocol::new_acp_prompt_id()))
                .title(title.clone())
                .status(schema::ToolCallStatus::Pending)
                .raw_input(call.arguments.clone());
        let permission = schema::RequestPermissionRequest::new(
            self.session.to_string(),
            title,
            vec![
                schema::PermissionOption::new(
                    "allow-once",
                    "Allow once",
                    schema::PermissionOptionKind::AllowOnce,
                ),
                schema::PermissionOption::new(
                    "reject-once",
                    "Deny",
                    schema::PermissionOptionKind::RejectOnce,
                ),
            ],
        )
        .subject(schema::RequestPermissionSubject::from(
            schema::ToolCallPermissionSubject::new(tool),
        ));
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
        Ok(matches!(
            response.outcome,
            schema::RequestPermissionOutcome::Selected(option)
                if option.option_id.0.as_ref() == "allow-once"
        ))
    }

    fn state(&self, state: StateUpdate) -> Result<()> {
        self.client
            .send_notification(schema::UpdateSessionNotification::new(
                self.session.to_string(),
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
        ensure!(
            result["source"]["document_id"] == source.document_id.to_string()
                && result["source"]["thread_id"] == source.thread_id.to_string()
                && result["source"]["frontiers"] == frontiers
                && result["source"]["path"] == source.path
                && result["text"].is_string(),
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

impl ModelEventSink for DelegatedWorkspace {
    fn record(
        &self,
        kind: &'static str,
        payload: Value,
    ) -> futures_util::future::BoxFuture<'_, Result<()>> {
        Box::pin(async move {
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

impl DocumentReader for Arc<DelegatedWorkspace> {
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
            .authorize(self.read, &context.call, &source.path)
            .await?
        {
            return Ok(denied());
        }
        let (receipt, text) = self.read_document(source).await?;
        self.review.lock().await.receipt = Some((context.turn, receipt));
        Ok(json!({"text":text}))
    }
}

impl DraftStore for Arc<DelegatedWorkspace> {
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
        let mut review = self.review.lock().await;
        if self.stage == ToolPermissionMode::Deny || review.staged {
            return Ok(denied());
        }
        // The model generated sibling calls before seeing this batch's read.
        let Some((_, receipt)) = review.receipt.filter(|(turn, _)| *turn < context.turn) else {
            return Ok(json!({"error":"prior_read_required"}));
        };
        let Ok(ProposePatchInput { text }) = input else {
            return Ok(json!({"error":"invalid_patch"}));
        };
        if !self
            .authorize(self.stage, &context.call, &source.path)
            .await?
        {
            return Ok(denied());
        }
        // An interrupted callback can already have staged a candidate.
        review.staged = true;
        drop(review);
        self.callback(
            "_teammates/candidate.stage",
            json!({"read_receipt":receipt,"text":text}),
        )
        .await
    }
}
