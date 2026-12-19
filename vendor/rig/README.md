# Rig source snapshot

Upstream [0xPlaygrounds/rig](https://github.com/0xPlaygrounds/rig/tree/23ceeb4d6368b5269715150a2ac63fdce639a097)
at commit `23ceeb4d6368b5269715150a2ac63fdce639a097` supplies version
`0.48.0-rc.2` under the [MIT license](LICENSE). The Teammates workspace
excludes this nested workspace and uses a path dependency with default
features disabled. Only the [agent](../../crates/agent/README.md#native-execution)
imports `rig-core`. It supplies its own HTTP transport.

## Snapshot boundaries

- The complete upstream directories `crates/rig-core`, `crates/rig-http`,
  `crates/rig-reqwest`, and `test-support/rig-live-fakes` are unchanged.
  The last directory satisfies an upstream test path dependency.
- `crates/rig-derive/src` is unchanged. Its manifest stops before the
  development dependencies and examples, which require the upstream agent.
- The local workspace manifest selects these directories and inherits
  upstream package settings, dependency versions and Clippy policies.
  The production graph enables only `rig-core` and `rig-http`. The agent's
  development dependency enables Rig's `test-utils` feature.

## Updating

Pin one upstream commit for the whole snapshot. Replace the listed directories,
refresh the inherited manifest sections and retain the license. Compare the
unmodified directories against the pinned checkout with `diff -qr`. Review the
[transport](../../crates/agent/src/transport.rs) and
[execution loop](../../crates/agent/src/model_execution_loop.rs) for API changes.
Regenerate the root lockfile, then run the root workspace tests, Clippy and the
provider and ACP integration suites. Keep Teammates policy outside this snapshot.
