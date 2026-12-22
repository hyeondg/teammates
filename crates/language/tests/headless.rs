use std::time::Duration;

use anyhow::{Context, Result};
use coordinates::lsp::Encoding;
use coordinates::{Edit, EditBatch, syntax, text_in};
use language::{ParseTimeout, SyntaxLayer, range_to_lsp};
use serde_json::json;
use text::{Buffer, BufferId, BufferSnapshot, ReplicaId};

const BUDGET: Duration = Duration::from_secs(5);
const NAMES: &str = "(function_item name: (identifier) @name)";

fn snapshot(source: impl Into<String>) -> Result<BufferSnapshot> {
    Ok(Buffer::new(ReplicaId::LOCAL, BufferId::new(1)?, source).into_snapshot())
}

#[test]
fn predicates_read_the_exact_bytes_across_rope_chunks() -> Result<()> {
    let name = "long".repeat(1024);
    let text = snapshot(format!("fn first() {{}}\nfn {name}() {{}}\nfn last() {{}}"))?;
    let grammar = tree_sitter_rust::LANGUAGE.into();
    let layer = SyntaxLayer::parse(&text, &grammar, BUDGET)?;
    assert!(!layer.node().has_error());
    assert!(std::ptr::eq(layer.text(), &text));
    let query = format!(r#"((identifier) @name (#eq? @name "{name}"))"#);
    let captures = layer.captures(&query, 0..text.len(), BUDGET, 1)?;
    let capture = captures.first().context("missing long identifier")?;
    assert_eq!(&*capture.name, "name");
    let range = syntax::range(capture.node);
    assert!(text.as_rope().chunks_in_range(range.clone()).count() > 1);
    assert_eq!(text_in(text.as_rope(), range)?, name);
    Ok(())
}

#[test]
fn a_later_projection_cannot_retarget_existing_captures() -> Result<()> {
    let before = snapshot("/*🙂*/ fn café() {}")?;
    let grammar = tree_sitter_rust::LANGUAGE.into();
    let old = SyntaxLayer::parse(&before, &grammar, BUDGET)?;
    let names = old.captures(NAMES, 0..before.len(), BUDGET, 1)?;
    let original = names.first().context("missing original name")?;

    let mut edits = [
        Edit {
            range: 17..17,
            replacement: "_new",
        },
        Edit {
            range: 0..0,
            replacement: "// 한\n",
        },
    ];
    let after = EditBatch::new(&before, &mut edits, 1024)?.snapshot()?;
    let new = SyntaxLayer::parse(&after, &grammar, BUDGET)?;
    let updated = new.captures(NAMES, 0..after.len(), BUDGET, 1)?;
    let renamed = updated.first().context("missing updated name")?;
    assert_eq!(syntax::range(original.node), 12..17);
    assert_eq!(syntax::range(renamed.node), 19..28);
    for (layer, capture, line, word) in
        [(&old, original, 0, "café"), (&new, renamed, 1, "café_new")]
    {
        let bytes = syntax::range(capture.node);
        assert_eq!(text_in(layer.text().as_rope(), bytes.clone())?, word);
        for (encoding, column) in [
            (Encoding::Utf8, 12),
            (Encoding::Utf16, 10),
            (Encoding::Utf32, 9),
        ] {
            let wire = range_to_lsp(layer.text(), encoding, bytes.clone())?;
            assert_eq!(wire["start"], json!({"line":line,"character":column}));
            assert_eq!(
                encoding.range_from_lsp(layer.text(), &wire),
                Some(bytes.clone())
            );
        }
    }
    Ok(())
}

#[test]
fn empty_ranges_invalid_boundaries_and_exhaustion_do_not_leak_results() -> Result<()> {
    let text = snapshot("fn café() {} fn other() {}")?;
    let grammar = tree_sitter_rust::LANGUAGE.into();
    assert!(
        matches!(SyntaxLayer::parse(&text,&grammar,Duration::ZERO),Err(error) if error.is::<ParseTimeout>())
    );
    let layer = SyntaxLayer::parse(&text, &grammar, BUDGET)?;
    assert!(layer.captures(NAMES, 0..0, BUDGET, 0)?.is_empty());
    assert!(layer.captures(NAMES, 0..7, BUDGET, 2).is_err());
    assert!(
        layer
            .captures(NAMES, 0..text.len(), Duration::ZERO, 2)
            .is_err()
    );
    assert!(layer.captures(NAMES, 0..text.len(), BUDGET, 1).is_err());
    assert!(
        layer
            .captures("(not_a_rust_node) @invalid", 0..text.len(), BUDGET, 2)
            .is_err()
    );
    let first = layer.captures(NAMES, 3..4, BUDGET, 1)?;
    assert_eq!(
        syntax::range(first.first().context("missing first name")?.node),
        3..8
    );
    assert_eq!(layer.captures(NAMES, 0..text.len(), BUDGET, 2)?.len(), 2);
    Ok(())
}

#[test]
fn plain_text_ranges_need_no_parser_or_language_server() -> Result<()> {
    let text = snapshot("a🙂b\n")?;
    assert_eq!(
        range_to_lsp(&text, Encoding::Utf16, 1..5)?,
        json!({
            "start":{"line":0,"character":1},"end":{"line":0,"character":3}
        })
    );
    let end = text.len();
    assert_eq!(
        range_to_lsp(&text, Encoding::Utf16, end..end)?["start"],
        json!({"line":1,"character":0})
    );
    for range in [1..2, end..1, 0..end + 1] {
        assert!(range_to_lsp(&text, Encoding::Utf16, range).is_err());
    }
    Ok(())
}
