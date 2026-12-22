use std::collections::HashMap;
use std::sync::Arc;

use anyhow::{Context, Result, ensure};
use futures_util::future::BoxFuture;
use schemars::JsonSchema;
use serde::Deserialize;
use serde::de::DeserializeOwned;
use serde_json::Value;
use tokio::sync::oneshot;

use crate::{Call, ORDER, built_in};

/// Preserve the provider's arguments for receipt fingerprints. Even a malformed
/// invocation has an identity and needs an owner-issued result in automation.
pub struct ToolCallContext {
    pub call: Call,
    pub turn: usize,
}

pub type PendingReceipt = oneshot::Receiver<Result<Value>>;

pub enum ToolReply {
    Ready(Value),
    Pending(PendingReceipt),
}

impl From<Value> for ToolReply {
    fn from(value: Value) -> Self {
        Self::Ready(value)
    }
}

impl From<PendingReceipt> for ToolReply {
    fn from(receipt: PendingReceipt) -> Self {
        Self::Pending(receipt)
    }
}

impl ToolReply {
    pub(crate) async fn resolve(self) -> Result<Value> {
        match self {
            Self::Ready(value) => Ok(value),
            Self::Pending(receiver) => receiver.await.context("missing tool receipt")?,
        }
    }
}

pub trait AgentTool: Send + Sync + 'static {
    type Input: DeserializeOwned + JsonSchema + Send;
    type Output: Into<ToolReply>;
    const NAME: &'static str;
    const DESCRIPTION: &'static str;

    /// Refine the host's normalized schema with this submission's allowed targets.
    fn configure_parameters(&self, _schema: &mut Value) {}

    fn run(
        &self,
        context: ToolCallContext,
        input: serde_json::Result<Self::Input>,
    ) -> impl Future<Output = Result<Self::Output>> + Send;
}

pub trait AnyAgentTool: Send + Sync {
    fn invoke(&self, context: ToolCallContext) -> BoxFuture<'_, Result<ToolReply>>;
}

impl<T: AgentTool> AnyAgentTool for T {
    fn invoke(&self, context: ToolCallContext) -> BoxFuture<'_, Result<ToolReply>> {
        // Serde also accepts positional arrays for structs, which would bypass
        // the named fields in the advertised object schema.
        let input = if context.call.arguments.is_object() {
            T::Input::deserialize(&context.call.arguments)
        } else {
            Err(serde::de::Error::custom("expected an argument object"))
        };
        Box::pin(async move { self.run(context, input).await.map(Into::into) })
    }
}

/// Hosts normalize the input schema before tool-specific constraints are applied.
/// Only enabled bindings construct a provider definition, once per submission.
pub trait ToolSchema {
    type Definition;
    fn parameters<T: JsonSchema>() -> Value;
    fn definition(
        name: &'static str,
        description: &'static str,
        parameters: Value,
    ) -> Result<Self::Definition>;
}

pub struct ToolRegistry<S: ToolSchema> {
    definitions: Vec<(&'static str, Arc<S::Definition>)>,
    bindings: HashMap<&'static str, Option<Box<dyn AnyAgentTool>>>,
}

impl<S: ToolSchema> Default for ToolRegistry<S> {
    fn default() -> Self {
        Self {
            definitions: Vec::new(),
            bindings: HashMap::new(),
        }
    }
}

impl<S: ToolSchema> ToolRegistry<S> {
    /// A withheld name is still reserved. Rebinding it would bypass the host's grant decision.
    pub fn register<T: AgentTool>(&mut self, tool: T, enabled: bool) -> Result<()> {
        ensure!(built_in(T::NAME), "unregistered tool: {}", T::NAME);
        ensure!(
            !self.bindings.contains_key(T::NAME),
            "duplicate tool: {}",
            T::NAME
        );
        let handler = if enabled {
            let mut parameters = S::parameters::<T::Input>();
            tool.configure_parameters(&mut parameters);
            let definition = S::definition(T::NAME, T::DESCRIPTION, parameters)?;
            self.definitions.push((T::NAME, Arc::new(definition)));
            Some(Box::new(tool) as Box<dyn AnyAgentTool>)
        } else {
            None
        };
        self.bindings.insert(T::NAME, handler);
        Ok(())
    }

    pub fn freeze(mut self, denial: Option<Arc<dyn AnyAgentTool>>) -> ToolSet<S::Definition> {
        self.definitions
            .sort_by_key(|(name, _)| ORDER.iter().position(|key| key == name));
        ToolSet {
            definitions: self
                .definitions
                .into_iter()
                .map(|(_, definition)| definition)
                .collect(),
            bindings: self.bindings,
            denial,
        }
    }
}

/// A withheld name has a binding but no handler or advertised definition.
/// No caller can replace a binding once the turn starts.
pub struct ToolSet<D> {
    definitions: Vec<Arc<D>>,
    bindings: HashMap<&'static str, Option<Box<dyn AnyAgentTool>>>,
    denial: Option<Arc<dyn AnyAgentTool>>,
}

impl<D> ToolSet<D> {
    pub fn definitions(&self) -> impl Iterator<Item = Arc<D>> + '_ {
        self.definitions.iter().cloned()
    }

    pub fn recognizes(&self, name: &str) -> bool {
        self.bindings.contains_key(name)
    }

    pub(crate) fn handler(&self, name: &str) -> Option<&dyn AnyAgentTool> {
        self.bindings
            .get(name)
            .and_then(Option::as_deref)
            .or(self.denial.as_deref())
    }
}
