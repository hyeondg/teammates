use std::process::Command;

use anyhow::{Result, ensure};

#[test]
fn workspace_binary_has_no_execution_runtime() -> Result<()> {
    let graph = Command::new(env!("CARGO"))
        .args([
            "tree",
            "--locked",
            "--offline",
            "-p",
            "teammates",
            "--edges",
            "normal",
            "--prefix",
            "none",
        ])
        .output()?;
    ensure!(
        graph.status.success(),
        "{}",
        String::from_utf8_lossy(&graph.stderr)
    );
    for line in std::str::from_utf8(&graph.stdout)?.lines() {
        ensure!(
            !matches!(
                line.split_whitespace().next(),
                Some("agent" | "assignment" | "teammates-automation" | "rig-core" | "rig-agent")
            ),
            "unexpected owner dependency {line}"
        );
    }
    Ok(())
}

#[test]
fn only_protocol_depends_directly_on_uuid() -> Result<()> {
    let graph = Command::new(env!("CARGO"))
        .args([
            "tree",
            "--workspace",
            "--locked",
            "--offline",
            "--depth",
            "1",
            "--prefix",
            "depth",
            "--no-dedupe",
            "--edges",
            "normal,build,dev",
        ])
        .output()?;
    ensure!(
        graph.status.success(),
        "{}",
        String::from_utf8_lossy(&graph.stderr)
    );
    let mut owners = Vec::new();
    let mut member = "";
    for line in std::str::from_utf8(&graph.stdout)?.lines() {
        if let Some(name) = line.strip_prefix('0') {
            member = name.split_whitespace().next().unwrap_or_default();
        } else if line.starts_with("1uuid ") {
            owners.push(member);
        }
    }
    assert_eq!(
        owners,
        ["protocol"],
        "keep raw UUIDs in protocol/src/identity.rs"
    );
    Ok(())
}

#[test]
fn only_agent_uses_vendored_rig_core() -> Result<()> {
    let graph = Command::new(env!("CARGO"))
        .args([
            "tree",
            "--workspace",
            "--locked",
            "--offline",
            "--prefix",
            "depth",
            "--edges",
            "normal,build,dev",
        ])
        .output()?;
    ensure!(
        graph.status.success(),
        "{}",
        String::from_utf8_lossy(&graph.stderr)
    );
    let mut parent = Vec::new();
    let mut found = false;
    for line in std::str::from_utf8(&graph.stdout)?.lines() {
        let Some((depth, name)) = line.split_whitespace().next().and_then(|node| {
            node.find(|c: char| !c.is_ascii_digit())
                .map(|i| node.split_at(i))
        }) else {
            continue;
        };
        parent.truncate(depth.parse()?);
        match name {
            "gpui" | "gpui_platform" | "language_model" | "language-model" | "rig" => {
                anyhow::bail!("unexpected UI runtime or model wrapper: {line}");
            }
            "rig-core" => {
                assert_eq!(parent.last(), Some(&"agent"));
                ensure!(
                    line.replace('\\', "/")
                        .contains("/vendor/rig/crates/rig-core)"),
                    "unexpected Rig source: {line}"
                );
                found = true;
            }
            "rig-http" => {
                assert_eq!(parent.last(), Some(&"rig-core"));
                ensure!(
                    line.replace('\\', "/")
                        .contains("/vendor/rig/crates/rig-http)"),
                    "unexpected Rig HTTP source: {line}"
                );
            }
            other => ensure!(
                !other.starts_with("rig-"),
                "unexpected Rig dependency {other}"
            ),
        }
        parent.push(name);
    }
    ensure!(found, "missing provider dependency");
    Ok(())
}
