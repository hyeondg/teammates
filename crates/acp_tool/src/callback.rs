//! Teammates tool extension requests, distinct from ACP tool-call notifications.
use std::path::PathBuf;

use anyhow::{Context, Result, bail, ensure};
use protocol::{DocumentId, InvocationReceiptId, Permission};
use serde_json::{Value, json};

use crate::Call;

pub const READ_FILE: &str = "_teammates/read_text_file";
pub const PROPOSE_EDIT: &str = "_teammates/propose_edit";
pub const CONTEXT: &str = "_teammates/context";
pub const TASK_TOOLS: &str = "_teammates/tools";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ToolCallback {
    Batch,
    ReadFile,
    ProposeEdit,
    Context,
}

/// One root session's captured source. Only a successful host response
/// to a full-file read can supply the receipt for a later replacement.
pub struct CallbackContext {
    path: PathBuf,
    document_id: DocumentId,
    last_read: Option<InvocationReceiptId>,
}

impl CallbackContext {
    pub fn new(path: PathBuf, document_id: DocumentId) -> Self {
        Self {
            path,
            document_id,
            last_read: None,
        }
    }
}

impl ToolCallback {
    pub fn from_method(method: &str) -> Result<Self> {
        Ok(match method {
            TASK_TOOLS => Self::Batch,
            READ_FILE => Self::ReadFile,
            PROPOSE_EDIT => Self::ProposeEdit,
            CONTEXT => Self::Context,
            _ => bail!("unsupported ACP task callback"),
        })
    }

    /// Batches require independent owner decisions for each contained call.
    pub fn permission(self) -> Option<Permission> {
        match self {
            Self::Batch => None,
            Self::ReadFile => Some(Permission::ReadFile),
            Self::ProposeEdit => Some(Permission::ProposeEdit),
            Self::Context => Some(Permission::ReadContext),
        }
    }

    /// Decode without consuming a budget or dispatching work. Admission validates
    /// the entire batch before reserving a turn, including provider call IDs.
    pub fn decode(
        self,
        params: &Value,
        source: &CallbackContext,
        previous_batch: usize,
    ) -> Result<Vec<Call>> {
        if matches!(self, Self::ReadFile | Self::ProposeEdit) {
            ensure!(
                params["path"].is_string() && params["path"].as_str() == source.path.to_str(),
                "only the captured document is available"
            );
        }
        let (name, arguments) = match self {
            Self::Batch => return Ok(serde_json::from_value(params["calls"].clone())?),
            Self::Context => {
                ensure!(
                    params["name"] == crate::memory_for_file_tool::WIRE_NAME,
                    "unsupported task context query"
                );
                (
                    crate::memory_for_file_tool::WIRE_NAME,
                    params["arguments"].clone(),
                )
            }
            Self::ReadFile => {
                ensure!(
                    (params["line"].is_null() || params["line"] == 1) && params["limit"].is_null(),
                    "request the full captured file"
                );
                (
                    crate::read_file_tool::WIRE_NAME,
                    json!({"document_id":source.document_id}),
                )
            }
            Self::ProposeEdit => {
                let receipt = source
                    .last_read
                    .context("read the snapshot before proposing edits")?;
                let text = params["content"]
                    .as_str()
                    .context("missing replacement")?
                    .replace("\r\n", "\n");
                (
                    crate::propose_patch_tool::WIRE_NAME,
                    json!({"read_receipt":receipt,"text":text,"reason":"ACP agent proposed a replacement"}),
                )
            }
        };
        Ok(vec![Call {
            call_id: format!("acp-{previous_batch}"),
            name: name.into(),
            arguments,
        }])
    }

    /// Project the owner's results back to the same extension method. A batch
    /// returns ordered receipts and never changes the single-file read binding.
    pub fn encode(self, results: Vec<Value>, source: &mut CallbackContext) -> Result<Value> {
        fn single(results: Vec<Value>) -> Result<Value> {
            let [result]: [Value; 1] = results
                .try_into()
                .map_err(|_| anyhow::anyhow!("expected one tool result"))?;
            if let Some(error) = result["error"].as_str() {
                bail!("{error}");
            }
            Ok(result)
        }
        match self {
            Self::Batch => Ok(Value::Array(results)),
            Self::Context => single(results),
            Self::ProposeEdit => {
                single(results)?;
                Ok(json!({"status":"draft","applied":false}))
            }
            Self::ReadFile => {
                let result = single(results)?;
                source.last_read = result["receipt_id"]
                    .as_str()
                    .map(|id| InvocationReceiptId::parse(id, "receipt_id"))
                    .transpose()?;
                Ok(json!({"content":result["text"]}))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use protocol::RandomId;

    use super::*;

    #[test]
    fn callbacks_use_the_bound_capture_and_read_receipt() -> Result<()> {
        let id = DocumentId::random();
        let receipt = InvocationReceiptId::random();
        let mut source = CallbackContext::new("/project/main.rs".into(), id);
        let params = json!({"path":"/project/main.rs","content":"a\r\nb","read_receipt":"forged"});
        assert!(
            ToolCallback::ProposeEdit
                .decode(&params, &source, 2)
                .is_err()
        );
        let reply = ToolCallback::ReadFile.encode(
            vec![json!({"receipt_id":receipt,"text":"body"})],
            &mut source,
        )?;
        assert_eq!(reply, json!({"content":"body"}));
        let edit = ToolCallback::ProposeEdit
            .decode(&params, &source, 3)?
            .pop()
            .unwrap();
        assert_eq!(edit.arguments["read_receipt"], receipt.to_string());
        assert_eq!(edit.arguments["text"], "a\nb");
        assert_eq!(edit.call_id, "acp-3");
        assert_eq!(
            ToolCallback::ProposeEdit.encode(vec![json!({})], &mut source)?,
            json!({"status":"draft","applied":false})
        );
        let read = ToolCallback::ReadFile
            .decode(&params, &source, 2)?
            .pop()
            .unwrap();
        assert_eq!(read.arguments, json!({"document_id":id}));
        assert!(
            ToolCallback::ReadFile
                .decode(&json!({"path":"/other"}), &source, 2)
                .is_err()
        );
        assert!(ToolCallback::from_method("session/update").is_err());
        assert!(
      ToolCallback::Batch
        .decode(
          &json!({"calls":[{"call_id":"a","name":"read_file","arguments":{},"extra":true}]}),
          &source,
          2
        )
        .is_err()
    );
        Ok(())
    }
}
