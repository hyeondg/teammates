use std::sync::Arc;

use acp_tool::{
    BatchBudget, Call, DocumentReader, DraftStore, PendingReceipt, ProposePatchTool, ReadFileTool,
    ToolCallContext, ToolRegistry, ToolSchema, ValidatedCalls,
};
use anyhow::{Result, ensure};
use schemars::JsonSchema;
use serde_json::{Value, json};
use tokio::sync::{mpsc, oneshot};

struct Schema;

impl ToolSchema for Schema {
    type Definition = &'static str;

    fn parameters<T: JsonSchema>() -> Value {
        schemars::schema_for!(T).to_value()
    }

    fn definition(name: &'static str, _: &'static str, _: Value) -> Result<Self::Definition> {
        Ok(name)
    }
}

#[derive(Default)]
struct Budget(Vec<(usize, usize)>);

impl BatchBudget for Budget {
    fn reserve_batch(&mut self, round: usize, count: usize) -> Result<()> {
        self.0.push((round, count));
        Ok(())
    }
}

struct Workspace(mpsc::Sender<(String, oneshot::Sender<Result<Value>>)>);

impl DocumentReader for Workspace {
    type Input = Value;
    type Output = PendingReceipt;
    const DESCRIPTION: &'static str = "Read";

    async fn read(
        &self,
        context: ToolCallContext,
        input: serde_json::Result<Value>,
    ) -> Result<PendingReceipt> {
        assert_eq!(input?, context.call.arguments);
        let (tx, rx) = oneshot::channel();
        self.0.try_send((context.call.call_id, tx))?;
        Ok(rx)
    }
}

impl DraftStore for Workspace {
    type Input = Value;
    type Output = Value;
    const DESCRIPTION: &'static str = "Propose";

    async fn propose(&self, _: ToolCallContext, input: serde_json::Result<Value>) -> Result<Value> {
        Ok(input?)
    }
}

fn call(id: &str, name: &str) -> Call {
    Call {
        call_id: id.into(),
        name: name.into(),
        arguments: json!({"input":id}),
    }
}

#[test]
fn catalogue_order_survives_reverse_binding_and_repeated_projection() -> Result<()> {
    let workspace = Arc::new(Workspace(mpsc::channel(1).0));
    let mut registry = ToolRegistry::<Schema>::default();
    registry.register(ProposePatchTool(workspace.clone()), true)?;
    registry.register(ReadFileTool(workspace), true)?;
    let tools = registry.freeze(None);
    let definitions = tools.definitions().collect::<Vec<_>>();
    assert_eq!(
        definitions.iter().map(|name| **name).collect::<Vec<_>>(),
        ["read_file", "propose_patch"]
    );
    assert!(
        tools
            .definitions()
            .zip(&definitions)
            .all(|(a, b)| Arc::ptr_eq(&a, b))
    );
    Ok(())
}

#[tokio::test]
async fn native_rejection_precedes_reservation_and_acp_denials_consume_capacity() -> Result<()> {
    let (tx, mut reads) = mpsc::channel(1);
    let workspace = Arc::new(Workspace(tx));
    let mut registry = ToolRegistry::<Schema>::default();
    registry.register(ReadFileTool(workspace.clone()), false)?;
    assert!(registry.register(ReadFileTool(workspace), true).is_err());
    let tools = registry.freeze(None);
    assert_eq!(tools.definitions().count(), 0);
    let mut budget = Budget::default();
    let calls = || vec![call("a", "read_file"), call("b", "unknown")];
    assert!(
        tools
            .admit_native(ValidatedCalls::new(calls())?, 1, &mut budget)
            .is_err()
    );
    assert!(
        tools
            .admit_acp(
                vec![call("a", "read_file"), call("a", "unknown")],
                1,
                &mut budget
            )
            .is_err()
    );
    assert!(budget.0.is_empty());
    let denial = json!({"error":"permission_denied"});
    assert_eq!(
        tools.admit_acp(calls(), 1, &mut budget)?.execute().await?,
        [denial.clone(), denial]
    );
    let withheld = ValidatedCalls::new(vec![call("c", "read_file")])?;
    drop(tools.admit_native(withheld, 2, &mut budget)?);
    assert_eq!(budget.0, [(1, 2), (2, 1)]);
    assert!(reads.try_recv().is_err());
    Ok(())
}

#[tokio::test]
async fn pending_and_inline_replies_keep_input_order_and_missing_receipts_fail_the_batch()
-> Result<()> {
    let (tx, mut reads) = mpsc::channel(2);
    let workspace = Arc::new(Workspace(tx));
    let mut registry = ToolRegistry::<Schema>::default();
    registry.register(ReadFileTool(workspace.clone()), true)?;
    registry.register(ProposePatchTool(workspace), true)?;
    let tools = registry.freeze(None);
    let mut budget = Budget::default();
    let calls = ValidatedCalls::new(vec![
        call("z", "read_file"),
        call("b", "propose_patch"),
        call("a", "read_file"),
    ])?;
    let execution = tools.admit_native(calls, 1, &mut budget)?.execute();
    tokio::pin!(execution);
    assert!(futures_util::poll!(execution.as_mut()).is_pending());
    let (first, one) = reads.try_recv()?;
    let (second, two) = reads.try_recv()?;
    ensure!(two.send(Ok(json!(second))).is_ok());
    assert!(futures_util::poll!(execution.as_mut()).is_pending());
    ensure!(one.send(Ok(json!(first))).is_ok());
    assert_eq!(
        execution.await?,
        [json!("z"), json!({"input":"b"}), json!("a")]
    );

    let failed = tools
        .admit_acp(
            vec![call("x", "propose_patch"), call("y", "read_file")],
            2,
            &mut budget,
        )?
        .execute();
    tokio::pin!(failed);
    assert!(futures_util::poll!(failed.as_mut()).is_pending());
    drop(reads.try_recv()?);
    assert!(failed.await.is_err());
    assert_eq!(budget.0, [(1, 3), (2, 2)]);
    Ok(())
}
