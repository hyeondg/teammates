// SPDX-License-Identifier: GPL-3.0-or-later

use std::fmt::Write;
use std::hint::black_box;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use coordinates::lsp::Encoding;
use coordinates::{Edit, EditBatch, overlaps};
use language::{BufferSnapshot, Language, LspMirror, SyncKind};
use protocol::{DocumentId, RandomId, ServerGenerationId};
use serde_json::json;
use text::{Buffer, BufferId, ReplicaId};

const SAMPLES: usize = 11;
const BUDGET: Duration = Duration::from_secs(10);

// Keep wall-clock comparisons out of the correctness suite. Batch short
// operations so that reading the clock is a small fraction of each sample.
fn median<T>(iterations: u32, mut operation: impl FnMut() -> Result<T>) -> Result<Duration> {
    black_box(operation()?);
    let mut times = [Duration::ZERO; SAMPLES];
    for time in &mut times {
        let start = Instant::now();
        for _ in 0..iterations {
            black_box(operation()?);
        }
        *time = start.elapsed() / iterations;
    }
    times.sort_unstable();
    Ok(times[SAMPLES / 2])
}

#[test]
#[ignore = "run with --release --test performance -- --ignored --nocapture"]
fn revision_costs() -> Result<()> {
    let language = Arc::new(Language::new("rust", tree_sitter_rust::LANGUAGE.into())?);
    for lines in [512, 8192] {
        let mut source = String::new();
        for line in 0..lines {
            writeln!(source, "fn f{line:05}() {{ let value = 1; }}")?;
        }
        let offset = source.rfind('1').context("missing literal")?;
        let plain = BufferSnapshot::plain(
            Buffer::new(ReplicaId::LOCAL, BufferId::new(1)?, source).into_snapshot(),
        );
        let before = plain.parsed(language.clone(), None, BUDGET)?;
        let mut edits = [Edit {
            range: offset..offset + 1,
            replacement: "2",
        }];
        let batch = EditBatch::new(plain.text(), &mut edits, 1024 * 1024)?;
        let after = plain.edited(&batch, Duration::ZERO)?;
        let cold = median(1, || after.parsed(language.clone(), None, BUDGET))?;
        let incremental = median(5, || after.parsed(language.clone(), Some(&before), BUDGET))?;
        let snapshot = median(10_000, || Ok(black_box(&before).clone()))?;
        let generation = ServerGenerationId::random();
        let uri = "file:///project/large.rs";
        let mut mirror = LspMirror::open(
            generation,
            uri,
            DocumentId::random(),
            Encoding::Utf16,
            1,
            &before,
        )?;
        let diagnostics = (0..512).map(|index| {
            let row = index * (lines / 512);
            json!({"range":{"start":{"line":row,"character":3},"end":{"line":row,"character":9}},"message":"name"})
        }).collect::<Vec<_>>();
        assert!(mirror.publish_diagnostics(
            generation,
            &json!({"uri":uri,"version":1,"diagnostics":diagnostics})
        )?);
        let set = mirror.snapshot().diagnostics().context("publication")?;
        let range = 3..9;
        let indexed = median(1000, || Ok(set.in_range(black_box(range.clone())).count()))?;
        let scan = median(1000, || {
            let range = black_box(range.clone());
            Ok(set
                .iter()
                .filter(|entry| overlaps(&entry.range, &range))
                .count())
        })?;
        assert_eq!(set.in_range(range).count(), 1);
        let sync = median(100, || mirror.change(&after, SyncKind::Incremental))?;
        let (_, change) = mirror
            .change(&after, SyncKind::Incremental)?
            .context("missing edit")?;
        let (_, full) = mirror
            .change(&after, SyncKind::Full)?
            .context("missing full change")?;
        let bytes = serde_json::to_vec(&change)?.len();
        let full_bytes = serde_json::to_vec(&full)?.len();
        assert_eq!(change["contentChanges"][0]["text"], "2");
        assert!(bytes < 256);
        println!(
            "source={}B snapshot={snapshot:?} cold={cold:?} incremental={incremental:?} \
             sync={sync:?} params={bytes}/{full_bytes}B indexed={indexed:?} scan={scan:?}",
            plain.text().len()
        );
    }
    Ok(())
}
