use std::collections::HashMap;

use agent_client_protocol::schema::MaybeUndefined;
use agent_client_protocol::v2::schema::{ToolCallContentChunk, ToolCallId, ToolCallUpdate};
use anyhow::{Result, ensure};
use protocol::MAX_FRAME_BYTES;

/// Projected state for one tool within one conversation. The SDK preserves
/// omitted fields, explicit nulls and the top-level metadata patch rules.
#[derive(Debug)]
pub struct ToolCall {
    state: ToolCallUpdate,
    bytes: usize,
}

impl ToolCall {
    pub fn state(&self) -> &ToolCallUpdate {
        &self.state
    }
}

/// Pure display state. Limit retained data even across many small updates.
#[derive(Default)]
pub struct ToolCalls {
    calls: HashMap<ToolCallId, ToolCall>,
    bytes: usize,
}

impl ToolCalls {
    pub fn get(&self, id: &ToolCallId) -> Option<&ToolCall> {
        self.calls.get(id)
    }

    fn check_id(&self, id: &ToolCallId) -> Result<()> {
        ensure!(
            !id.0.is_empty() && id.0.len() <= 1024,
            "invalid ACP tool call ID"
        );
        ensure!(
            self.calls.len() < 4096 || self.calls.contains_key(id),
            "ACP tool call limit exceeded"
        );
        Ok(())
    }

    pub fn apply_update(&mut self, patch: ToolCallUpdate) -> Result<()> {
        let id = patch.tool_call_id.clone();
        self.check_id(&id)?;
        let previous = self.calls.get(&id);
        let mut state = previous.map_or_else(
            || ToolCallUpdate::new(id.clone()),
            |call| call.state.clone(),
        );
        state.apply_update(patch);
        let bytes = serde_json::to_vec(&state)?.len();
        let total = self.bytes - previous.map_or(0, |call| call.bytes) + bytes;
        ensure!(total <= MAX_FRAME_BYTES, "ACP tool state exceeds limit");
        self.calls.insert(id, ToolCall { state, bytes });
        self.bytes = total;
        Ok(())
    }

    /// A chunk may precede the first patch. For subsequent chunks, account for
    /// just the new array item and separator instead of rebuilding the stream.
    pub fn append_content(&mut self, chunk: ToolCallContentChunk) -> Result<()> {
        let id = chunk.tool_call_id;
        let Some(call) = self.calls.get_mut(&id) else {
            return self.apply_update(ToolCallUpdate::new(id).content(vec![chunk.content]));
        };
        let MaybeUndefined::Value(items) = &mut call.state.content else {
            return self.apply_update(ToolCallUpdate::new(id).content(vec![chunk.content]));
        };
        let added = serde_json::to_vec(&chunk.content)?.len() + usize::from(!items.is_empty());
        ensure!(
            self.bytes + added <= MAX_FRAME_BYTES,
            "ACP tool state exceeds limit"
        );
        items.push(chunk.content);
        call.bytes += added;
        self.bytes += added;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use agent_client_protocol::v2::schema::ToolCallStatus;
    use serde_json::json;

    use super::*;

    #[test]
    fn chunks_and_patches_are_scoped_and_preserve_omissions() -> Result<()> {
        let mut calls = ToolCalls::default();
        let id = ToolCallId::new("a");
        let other = ToolCallId::new("b");
        calls.append_content(ToolCallContentChunk::new(id.clone(), "first"))?;
        calls.apply_update(serde_json::from_value(json!({
          "toolCallId":"a","title":"Read","_meta":{"keep":1,"remove":true}
        }))?)?;
        calls.apply_update(ToolCallUpdate::new(other.clone()).title("other"))?;
        calls.append_content(ToolCallContentChunk::new(id.clone(), "second"))?;
        calls.apply_update(serde_json::from_value(json!({
          "toolCallId":"a","status":"completed","_meta":{"remove":null}
        }))?)?;
        let state = calls.get(&id).unwrap().state();
        assert_eq!(state.title.as_opt_deref(), Some(Some("Read")));
        assert_eq!(
            state.status,
            MaybeUndefined::Value(ToolCallStatus::Completed)
        );
        let wire = serde_json::to_value(state)?;
        assert_eq!(wire["_meta"], json!({"keep":1}));
        assert_eq!(wire["content"].as_array().unwrap().len(), 2);
        calls.apply_update(ToolCallUpdate::new(id.clone()).content(vec!["replacement".into()]))?;
        assert_eq!(
            calls.get(&id).unwrap().state().content,
            MaybeUndefined::Value(vec!["replacement".into()])
        );
        calls.apply_update(serde_json::from_value(
            json!({"toolCallId":"a","title":null,"content":null}),
        )?)?;
        calls.append_content(ToolCallContentChunk::new(id.clone(), "third"))?;
        assert_eq!(calls.get(&id).unwrap().state().title, MaybeUndefined::Null);
        assert_eq!(
            calls.get(&id).unwrap().state().content,
            MaybeUndefined::Value(vec!["third".into()])
        );
        assert_eq!(
            calls.get(&other).unwrap().state().title.as_opt_deref(),
            Some(Some("other"))
        );
        assert_eq!(
            calls.bytes,
            calls
                .calls
                .values()
                .map(|c| serde_json::to_vec(c.state()).unwrap().len())
                .sum::<usize>()
        );
        Ok(())
    }

    #[test]
    fn rejected_updates_leave_state_intact() -> Result<()> {
        let mut calls = ToolCalls::default();
        assert!(calls.apply_update(ToolCallUpdate::new("")).is_err());
        let id = ToolCallId::new("tool");
        calls.apply_update(ToolCallUpdate::new(id.clone()).title("original"))?;
        assert!(
            calls
                .apply_update(ToolCallUpdate::new(id.clone()).title("x".repeat(MAX_FRAME_BYTES)))
                .is_err()
        );
        assert_eq!(
            calls.get(&id).unwrap().state().title.as_opt_deref(),
            Some(Some("original"))
        );
        Ok(())
    }
}
