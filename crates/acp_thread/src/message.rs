use std::collections::HashMap;

use agent_client_protocol::schema::MaybeUndefined;
use agent_client_protocol::v2::schema::{ContentBlock, MessageId};
use anyhow::{Result, ensure};
use protocol::MAX_BUFFER_BYTES;

/// First appearance fixes display order, even if a later patch clears the text.
#[derive(Default)]
pub(super) struct Messages {
    order: Vec<MessageId>,
    text: HashMap<MessageId, String>,
    bytes: usize,
}

impl Messages {
    fn entry(&mut self, id: MessageId, total: usize) -> Result<&mut String> {
        ensure!(total <= MAX_BUFFER_BYTES, "ACP answer exceeds limit");
        if !self.text.contains_key(&id) {
            ensure!(
                self.order.len() < 4096 && id.0.len() <= 1024,
                "ACP message limit exceeded"
            );
            self.order.push(id.clone());
        }
        self.bytes = total;
        Ok(self.text.entry(id).or_default())
    }

    pub(super) fn chunk(&mut self, id: MessageId, content: ContentBlock) -> Result<()> {
        let value: &str = match &content {
            ContentBlock::Text(block) => &block.text,
            _ => "",
        };
        self.entry(id, self.bytes + value.len())?.push_str(value);
        Ok(())
    }

    pub(super) fn patch(
        &mut self,
        id: MessageId,
        content: MaybeUndefined<Vec<ContentBlock>>,
    ) -> Result<()> {
        let mut text = String::new();
        match content {
            MaybeUndefined::Undefined => {
                self.entry(id, self.bytes)?;
                return Ok(());
            }
            MaybeUndefined::Null => (),
            MaybeUndefined::Value(blocks) => {
                for block in blocks {
                    if let ContentBlock::Text(value) = block {
                        text.push_str(&value.text);
                    }
                }
            }
        }
        let total = self.bytes - self.text.get(&id).map_or(0, String::len) + text.len();
        *self.entry(id, total)? = text;
        Ok(())
    }

    pub(super) fn answer(self) -> String {
        self.order
            .iter()
            .filter_map(|id| self.text.get(id))
            .map(String::as_str)
            .collect()
    }
}
