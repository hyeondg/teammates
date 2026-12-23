use std::time::Duration;

use anyhow::{Context, Result};
use coordinates::lsp::Encoding;
use coordinates::{Edit, EditBatch};
use language::{BufferSnapshot, LspMirror, SyncKind};
use protocol::{DocumentId, RandomId, ServerGenerationId};
use serde_json::{Value, json};
use text::{Buffer, BufferId, ReplicaId};

const URI: &str = "file:///sample.rs";

fn projection(source: &str) -> Result<BufferSnapshot> {
    Ok(BufferSnapshot::plain(
        Buffer::new(ReplicaId::LOCAL, BufferId::new(1)?, source).into_snapshot(),
    ))
}

fn open(input: &BufferSnapshot, encoding: Encoding) -> Result<LspMirror> {
    LspMirror::open(
        ServerGenerationId::random(),
        URI,
        DocumentId::random(),
        encoding,
        1,
        input,
    )
}

#[test]
fn incremental_changes_replay_in_negotiated_units_and_descending_order() -> Result<()> {
    let base = projection("🙂a한\nxy\n")?;
    let mut edits = [
        Edit {
            range: 4..5,
            replacement: "long\n👋",
        },
        Edit {
            range: 5..8,
            replacement: "",
        },
        Edit {
            range: 10..10,
            replacement: "λ",
        },
        Edit {
            range: 12..12,
            replacement: "!",
        },
    ];
    let next = base.edited(
        &EditBatch::new(base.text(), &mut edits, 1024)?,
        Duration::ZERO,
    )?;
    for (encoding, column) in [
        (Encoding::Utf8, 4),
        (Encoding::Utf16, 2),
        (Encoding::Utf32, 1),
    ] {
        let mirror = open(&base, encoding)?;
        let (advanced, params) = mirror
            .change(&next, SyncKind::Incremental)?
            .context("change")?;
        assert_eq!(advanced.version(), 2);
        assert_eq!(params["textDocument"], json!({"uri":URI,"version":2}));
        let mut replay = base.text().text();
        let changes = params["contentChanges"].as_array().context("changes")?;
        assert_eq!(changes.len(), 4);
        assert_eq!(
            changes.last().context("first edit")?["range"]["start"]["character"],
            column
        );
        for change in changes {
            let range = encoding
                .range_from_lsp(projection(&replay)?.text(), &change["range"])
                .context("invalid change")?;
            replay.replace_range(range, change["text"].as_str().context("text")?);
        }
        assert_eq!(replay, "🙂long\n👋\nxλy\n!");
        assert_eq!(next.text().text(), replay);
        assert!(
            advanced
                .change(&projection(&replay)?, SyncKind::Incremental)?
                .is_none()
        );
        let (_, full) = mirror.change(&next, SyncKind::Full)?.context("full")?;
        assert_eq!(full["contentChanges"], json!([{"text":replay}]));
        let unrelated = open(&projection(&base.text().text())?, encoding)?;
        let (_, fallback) = unrelated
            .change(&next, SyncKind::Incremental)?
            .context("fallback")?;
        assert_eq!(
            fallback["contentChanges"],
            json!([{"range":encoding.range_to_lsp(base.text(), 0..base.text().len())?,"text":replay}])
        );
    }
    Ok(())
}

#[test]
fn diagnostics_are_atomic_indexed_and_revision_local() -> Result<()> {
    let input = projection("a🙂b")?;
    let mut mirror = open(&input, Encoding::Utf16)?;
    let generation = mirror.generation();
    let item = |start, end| {
        json!({"range":{"start":{"line":0,"character":start},"end":{"line":0,"character":end}},
        "severity":2,"message":"warning","code":42,"source":"fixture","data":"secret"})
    };
    let publish = |diagnostics: Value| json!({"uri":URI,"version":1,"diagnostics":diagnostics});
    let clear = publish(json!([]));
    let good = publish(json!([item(4, 4), item(1, 3), item(0, 4)]));
    assert!(mirror.publish_diagnostics(generation, &good)?);
    assert!(input.diagnostics().is_none());
    let pinned = mirror.snapshot().clone();
    let set = pinned.diagnostics().context("missing diagnostics")?;
    assert_eq!(set.document_id, mirror.document_id());
    assert_eq!(
        set.in_range(1..5)
            .map(|entry| entry.range.clone())
            .collect::<Vec<_>>(),
        [0..6, 1..5]
    );
    assert_eq!(set.in_range(6..6).count(), 1);
    assert_eq!(set.in_range(5..6).count(), 1);
    assert!(!serde_json::to_string(&set.iter().collect::<Vec<_>>())?.contains("secret"));
    assert!(!mirror.publish_diagnostics(ServerGenerationId::random(), &clear)?);
    for invalid in [
        json!({"uri":URI,"diagnostics":[]}),
        json!({"uri":URI,"version":2,"diagnostics":[]}),
        json!({"uri":"file:///other","version":1,"diagnostics":[]}),
    ] {
        assert!(!mirror.publish_diagnostics(generation, &invalid)?);
    }
    let mut oversized = item(0, 1);
    oversized["message"] = json!("x".repeat(65537));
    for invalid in [
        json!([oversized]),
        json!([item(0, 1), item(1, 2)]),
        json!([item(3, 1)]),
        json!(vec![item(0, 1); 513]),
        Value::Null,
    ] {
        assert!(
            mirror
                .publish_diagnostics(generation, &publish(invalid))
                .is_err()
        );
    }
    assert_eq!(
        mirror
            .snapshot()
            .diagnostics()
            .context("last valid")?
            .iter()
            .count(),
        3
    );
    let mut edits = [Edit {
        range: 1..5,
        replacement: "Z",
    }];
    let newer = pinned.edited(
        &EditBatch::new(pinned.text(), &mut edits, 1024)?,
        Duration::ZERO,
    )?;
    assert!(newer.diagnostics().is_none());
    let (mut next, _) = mirror
        .change(&newer, SyncKind::Incremental)?
        .context("change")?;
    assert!(!next.publish_diagnostics(generation, &good)?);
    assert!(next.snapshot().diagnostics().is_none());
    assert!(mirror.publish_diagnostics(generation, &clear)?);
    assert_eq!(
        mirror
            .snapshot()
            .diagnostics()
            .context("cleared")?
            .iter()
            .count(),
        0
    );
    assert_eq!(set.iter().count(), 3);
    Ok(())
}

#[test]
fn sync_capabilities_and_version_exhaustion_fail_closed() -> Result<()> {
    for sync in [
        json!(0),
        json!(3),
        json!({"change":1}),
        json!({"openClose":true,"change":0}),
    ] {
        assert!(SyncKind::negotiate(&sync).is_err());
    }
    assert!(matches!(SyncKind::negotiate(&json!(1))?, SyncKind::Full));
    assert!(matches!(
        SyncKind::negotiate(&json!({"openClose":true,"change":2}))?,
        SyncKind::Incremental
    ));
    let mirror = LspMirror::open(
        ServerGenerationId::random(),
        URI,
        DocumentId::random(),
        Encoding::Utf8,
        i32::MAX,
        &projection("")?,
    )?;
    assert!(mirror.change(&projection("new")?, SyncKind::Full).is_err());
    Ok(())
}

#[test]
fn equal_length_sync_compares_the_whole_affected_interval() -> Result<()> {
    let base = projection("prefix 한abc한 suffix")?;
    let mirror = open(&base, Encoding::Utf16)?;
    let replace = |first, second| {
        let mut edits = [
            Edit {
                range: 10..11,
                replacement: first,
            },
            Edit {
                range: 12..13,
                replacement: second,
            },
        ];
        base.edited(
            &EditBatch::new(base.text(), &mut edits, 1024)?,
            Duration::ZERO,
        )
    };
    for kind in [SyncKind::Full, SyncKind::Incremental] {
        assert!(mirror.change(&replace("a", "c")?, kind)?.is_none());
        for (first, second) in [("a", "x"), ("x", "c"), ("ab", "")] {
            let next = replace(first, second)?;
            assert_eq!(next.text().len(), base.text().len());
            assert!(mirror.change(&next, kind)?.is_some());
        }
        // Two adjacent replacements can cancel even when neither is a no-op.
        let mut cancelling = [
            Edit {
                range: 10..11,
                replacement: "ab",
            },
            Edit {
                range: 11..12,
                replacement: "",
            },
        ];
        let identical = base.edited(
            &EditBatch::new(base.text(), &mut cancelling, 1024)?,
            Duration::ZERO,
        )?;
        assert_eq!(identical.text().text(), base.text().text());
        assert!(mirror.change(&identical, kind)?.is_none());
        let foreign = projection("Prefix 한abc한 suffix")?;
        assert!(mirror.change(&foreign, kind)?.is_some());
    }
    Ok(())
}
