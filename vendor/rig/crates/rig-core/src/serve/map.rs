//! A handler whose completion streams are rewritten item by item, and
//! recorded as rewritten: [`ErasedHandler::map_stream`].

use std::sync::Arc;

use futures::future::Either;
use futures::{StreamExt, stream};

use super::layer::Around;
use super::{Dispatch, ErasedHandler, Reply};
use crate::effect::{Answered, EffectKind};
use crate::streaming::Relayed;
use crate::tool::PublishedContext;
use crate::wasm_compat::{WasmCompatSend, WasmCompatSync};
#[cfg(test)]
use crate::{effect::HandlerDescriptor, serve::Serve};

/// A fresh stream rewrite per reply.
pub(super) struct MapStream<M> {
    pub(super) name: String,
    pub(super) make: M,
}

impl<M, F> Around for MapStream<M>
where
    M: Fn(Arc<PublishedContext>) -> F + WasmCompatSend + WasmCompatSync + 'static,
    F: FnMut(Relayed) -> Vec<Relayed> + WasmCompatSend + 'static,
{
    fn layer_name(&self) -> String {
        self.name.clone()
    }

    async fn around(&self, inner: &ErasedHandler, kind: EffectKind, dispatch: Dispatch) -> Reply {
        // A driver that reads no facts attached none: they go nowhere.
        let published = dispatch.scope::<PublishedContext>().unwrap_or_default();
        // Recorded here, the outermost handler: the record keeps the
        // rewritten reply.
        let events = match inner.handle(kind, dispatch).await {
            Reply::Stream(events) => events,
            completion @ Reply::Outcome(Ok(Answered::Completion(_))) => completion.into_stream(),
            other => return other,
        };
        let mut map = (self.make)(published);
        Reply::Stream(Box::pin(events.flat_map(move |item| match item {
            Ok(relayed) => Either::Left(stream::iter(map(relayed).into_iter().map(Ok))),
            Err(report) => Either::Right(stream::iter([Err(report)])),
        })))
    }
}

#[cfg(test)]
mod tests;
