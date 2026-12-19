use anyhow::Result;
use futures_util::future::BoxFuture;
use serde_json::Value;
use std::sync::Arc;
use tokio::sync::mpsc;

use crate::{AgentEvent, record};

pub(super) type ModelEvents = Arc<dyn ModelEventSink>;

/// The model loop awaits the host's acknowledgement before releasing the
/// dependent effect, even in a turn with no tools.
pub(super) trait ModelEventSink: Send + Sync {
    fn record(&self, kind: &'static str, payload: Value) -> BoxFuture<'_, Result<()>>;
}

impl ModelEventSink for mpsc::Sender<AgentEvent> {
    fn record(&self, kind: &'static str, payload: Value) -> BoxFuture<'_, Result<()>> {
        Box::pin(async move {
            record(self, kind, payload).await?;
            Ok(())
        })
    }
}
