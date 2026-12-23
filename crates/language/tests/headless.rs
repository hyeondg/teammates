use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use coordinates::lsp::Encoding;
use coordinates::{Edit, EditBatch, text_in};
use language::{Buffer, Language, LanguageRegistry, ParseTimeout};
use serde_json::json;
use text::{BufferId, BufferSnapshot, ReplicaId};

const BUDGET: Duration = Duration::from_secs(5);
const NAMES: &str = "(function_item name: (identifier) @name)";

fn snapshot(source: impl Into<String>) -> Result<BufferSnapshot> {
    Ok(text::Buffer::new(ReplicaId::LOCAL, BufferId::new(1)?, source).into_snapshot())
}

fn rust() -> Result<Arc<Language>> {
    Ok(Arc::new(Language::new(
        "rust",
        tree_sitter_rust::LANGUAGE.into(),
    )?))
}

#[test]
fn predicates_read_the_exact_bytes_across_rope_chunks() -> Result<()> {
    let name = "long".repeat(1024);
    let text = snapshot(format!("fn first() {{}}\nfn {name}() {{}}\nfn last() {{}}"))?;
    let parsed = Buffer::new(text, Some(rust()?), BUDGET)?.snapshot();
    let text = parsed.text();
    let layer = parsed.syntax().context("missing syntax")?;
    assert!(!layer.node().has_error());
    assert!(std::ptr::eq(layer.text(), text));
    let query = format!(r#"((identifier) @name (#eq? @name "{name}"))"#);
    let captures = layer.captures(&query, 0..text.len(), BUDGET, 1)?;
    let capture = captures.first().context("missing long identifier")?;
    assert_eq!(&*capture.name, "name");
    let range = capture.node.byte_range();
    assert!(text.as_rope().chunks_in_range(range.clone()).count() > 1);
    assert_eq!(text_in(text.as_rope(), range)?, name);
    Ok(())
}

#[test]
fn a_later_projection_cannot_retarget_existing_captures() -> Result<()> {
    let before = snapshot("/*🙂*/ fn café() {}")?;
    let mut buffer = Buffer::new(before, Some(rust()?), BUDGET)?;
    let before = buffer.snapshot();
    let old = before.syntax().context("missing prior tree")?;
    let names = old.captures(NAMES, 0..before.text().len(), BUDGET, 1)?;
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
    let batch = EditBatch::new(before.text(), &mut edits, 1024)?;
    buffer.apply_edits(&batch, BUDGET)?;
    let after = buffer.snapshot();
    let new = after.syntax().context("missing new tree")?;
    let updated = new.captures(NAMES, 0..after.text().len(), BUDGET, 1)?;
    let renamed = updated.first().context("missing updated name")?;
    assert_eq!(original.node.byte_range(), 12..17);
    assert_eq!(renamed.node.byte_range(), 19..28);
    for (layer, capture, line, word) in [(old, original, 0, "café"), (new, renamed, 1, "café_new")]
    {
        let bytes = capture.node.byte_range();
        assert_eq!(text_in(layer.text().as_rope(), bytes.clone())?, word);
        for (encoding, column) in [
            (Encoding::Utf8, 12),
            (Encoding::Utf16, 10),
            (Encoding::Utf32, 9),
        ] {
            let wire = encoding.range_to_lsp(layer.text(), bytes.clone())?;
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
    let grammar = rust()?;
    assert!(
        matches!(Buffer::new(text.clone(),Some(grammar.clone()),Duration::ZERO),Err(error) if error.is::<ParseTimeout>())
    );
    let parsed = Buffer::new(text, Some(grammar), BUDGET)?.snapshot();
    let layer = parsed.syntax().context("no syntax")?;
    let text = parsed.text();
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
        first
            .first()
            .context("missing first name")?
            .node
            .byte_range(),
        3..8
    );
    assert_eq!(layer.captures(NAMES, 0..text.len(), BUDGET, 2)?.len(), 2);
    Ok(())
}

#[test]
fn plain_text_ranges_need_no_parser_or_language_server() -> Result<()> {
    let text = snapshot("a🙂b\n")?;
    assert_eq!(
        Encoding::Utf16.range_to_lsp(&text, 1..5)?,
        json!({
            "start":{"line":0,"character":1},"end":{"line":0,"character":3}
        })
    );
    let end = text.len();
    assert_eq!(
        Encoding::Utf16.range_to_lsp(&text, end..end)?["start"],
        json!({"line":1,"character":0})
    );
    for range in [1..2, end..1, 0..end + 1] {
        assert!(Encoding::Utf16.range_to_lsp(&text, range).is_err());
    }
    Ok(())
}

#[test]
fn registry_resolves_specificity_and_leaves_ambiguity_explicit() -> Result<()> {
    let mut registry = LanguageRegistry::default();
    let lang = |name: &str| Language::new(name, tree_sitter_rust::LANGUAGE.into());
    assert!(registry.register(lang("bad")?, &["dir/a"], &[]).is_err());
    assert!(registry.language_for_name("bad").is_none());
    let first = registry.register(lang("first")?, &["build.rs"], &[".rs", "rust.in"])?;
    let second = registry.register(lang("second")?, &[], &["rs"])?;
    assert!(registry.register(lang("first")?, &[], &[]).is_err());
    assert!(registry.language_for_path("lib.rs").is_err());
    assert!(registry.language_for_path("a.txt")?.is_none());
    assert!(Arc::ptr_eq(
        &first,
        &registry
            .language_for_path("src/build.rs")?
            .context("filename")?
    ));
    assert!(Arc::ptr_eq(
        &first,
        &registry.language_for_path("a.rust.in")?.context("suffix")?
    ));
    registry.bind_path("src/build.rs", Some("second"))?;
    assert!(registry.bind_path("src/build.rs", Some("missing")).is_err());
    assert!(registry.bind_path("../a", Some("first")).is_err());
    assert!(Arc::ptr_eq(
        &second,
        &registry
            .language_for_path("src/build.rs")?
            .context("override")?
    ));
    registry.bind_path("src/build.rs", None)?;
    assert!(Arc::ptr_eq(
        &first,
        &registry
            .language_for_path("src/build.rs")?
            .context("restored")?
    ));
    Ok(())
}

#[test]
fn failed_reparse_is_atomic_and_equal_length_foreign_or_replayed_edits_are_rejected() -> Result<()>
{
    let mut buffer = Buffer::new(snapshot("fn a() {}")?, Some(rust()?), BUDGET)?;
    let before = buffer.snapshot();
    let mut edits = [Edit {
        range: 3..4,
        replacement: "b",
    }];
    let batch = EditBatch::new(before.text(), &mut edits, 100)?;
    let mut foreign = Buffer::new(before.text().clone(), None, Duration::ZERO)?;
    assert!(foreign.apply_edits(&batch, BUDGET).is_err());
    assert!(matches!(buffer.apply_edits(&batch,Duration::ZERO),Err(e) if e.is::<ParseTimeout>()));
    let failed = buffer.snapshot();
    assert!(std::ptr::eq(before.text(), failed.text()));
    assert!(std::ptr::eq(
        before.syntax().context("preimage")?,
        failed.syntax().context("retained tree")?
    ));
    buffer.apply_edits(&batch, BUDGET)?;
    assert!(buffer.apply_edits(&batch, BUDGET).is_err());
    assert_eq!(buffer.snapshot().text().text(), "fn b() {}");
    assert_eq!(before.text().text(), "fn a() {}");
    Ok(())
}

#[test]
fn language_changes_preserve_text_and_old_snapshots_pin_native_owners() -> Result<()> {
    let owner = Arc::new(());
    let alive = Arc::downgrade(&owner);
    let original = Arc::new(Language::with_owner(
        "rust",
        tree_sitter_rust::LANGUAGE.into(),
        owner,
    )?);
    let mut buffer = Buffer::new(snapshot("fn old() {}")?, None, Duration::ZERO)?;
    let plain = buffer.snapshot();
    let mut edits = [Edit {
        range: 3..6,
        replacement: "new",
    }];
    let batch = EditBatch::new(plain.text(), &mut edits, 100)?;
    buffer.set_language(Some(original.clone()), BUDGET)?;
    buffer.set_language(Some(original), Duration::ZERO)?;
    let parsed = buffer.snapshot();
    assert!(std::ptr::eq(plain.text(), parsed.text()));
    assert!(buffer.set_language(Some(rust()?), Duration::ZERO).is_err());
    buffer.apply_edits(&batch, BUDGET)?;
    buffer.set_language(Some(rust()?), BUDGET)?;
    assert!(alive.upgrade().is_some());
    assert_eq!(parsed.text().text(), "fn old() {}");
    assert_eq!(buffer.snapshot().text().text(), "fn new() {}");
    drop(parsed);
    assert!(alive.upgrade().is_none());
    buffer.set_language(None, Duration::ZERO)?;
    let cleared = buffer.snapshot();
    assert!(cleared.syntax().is_none());
    let mut edits = [Edit {
        range: 0..cleared.text().len(),
        replacement: "plain",
    }];
    buffer.apply_edits(
        &EditBatch::new(cleared.text(), &mut edits, 100)?,
        Duration::ZERO,
    )?;
    assert_eq!(buffer.snapshot().text().text(), "plain");
    assert!(buffer.snapshot().language().is_none());
    Ok(())
}

fn assert_same_tree(a: tree_sitter::Node<'_>, b: tree_sitter::Node<'_>) -> Result<()> {
    assert_eq!(a.kind(), b.kind());
    assert_eq!(a.is_missing(), b.is_missing());
    assert_eq!(a.has_error(), b.has_error());
    assert_eq!(a.byte_range(), b.byte_range());
    assert_eq!(a.start_position(), b.start_position());
    assert_eq!(a.end_position(), b.end_position());
    assert_eq!(a.child_count(), b.child_count());
    for i in 0..a.child_count() {
        assert_eq!(a.field_name_for_child(i), b.field_name_for_child(i));
        assert_same_tree(
            a.child(i).context("incremental child")?,
            b.child(i).context("fresh child")?,
        )?;
    }
    Ok(())
}

#[test]
fn incremental_edits_reuse_an_unchanged_subtree_and_match_a_fresh_parse() -> Result<()> {
    let mut buffer = Buffer::new(
        snapshot("fn a() {}\nfn b() {}\nfn c() {}\nfn d() {}\n")?,
        Some(rust()?),
        BUDGET,
    )?;
    let initial = buffer.snapshot();
    let unchanged = initial
        .syntax()
        .context("initial tree")?
        .node()
        .named_child(2)
        .context("third function")?;
    let mut edits = [Edit {
        range: 3..4,
        replacement: "café",
    }];
    buffer.apply_edits(&EditBatch::new(initial.text(), &mut edits, 4096)?, BUDGET)?;
    let next = buffer.snapshot();
    let moved = next
        .syntax()
        .context("reparsed tree")?
        .node()
        .named_child(2)
        .context("third function")?;
    // Within these two live trees a shared node proves reuse. Its ID is never persisted.
    assert_eq!(unchanged.id(), moved.id());
    assert_eq!(unchanged.start_byte() + 4, moved.start_byte());

    let mut expected = String::from("fn café() {}\nfn b() {}\nfn c() {}\nfn d() {}\n");
    let replacements = ["한", "🙂", "\n", "\r", "/*é*/", "", "fn x() {}\n", "a", " "];
    for step in 0..72 {
        let before = buffer.snapshot();
        assert_eq!(before.text().text(), expected);
        let boundaries = expected
            .char_indices()
            .map(|(i, _)| i)
            .chain([expected.len()])
            .collect::<Vec<_>>();
        let mut edits = Vec::new();
        for i in (0..boundaries.len())
            .skip(step % 5)
            .step_by(9)
            .rev()
            .take(4)
        {
            let end = (i + (step + i) % 3).min(boundaries.len() - 1);
            edits.push(Edit {
                range: boundaries[i]..boundaries[end],
                replacement: replacements[(step + edits.len() * 2) % replacements.len()],
            });
        }
        if edits.is_empty() {
            edits.push(Edit {
                range: 0..0,
                replacement: "fn reset() {}",
            });
        }
        for edit in &edits {
            expected.replace_range(edit.range.clone(), edit.replacement);
        }
        let batch = EditBatch::new(before.text(), &mut edits, 65536)?;
        buffer.apply_edits(&batch, BUDGET)?;
        let after = buffer.snapshot();
        assert_eq!(after.text().text(), expected);
        let fresh = Buffer::new(after.text().clone(), Some(rust()?), BUDGET)?.snapshot();
        assert_same_tree(
            after.syntax().context("edited tree")?.node(),
            fresh.syntax().context("reference tree")?.node(),
        )?;
    }
    assert_eq!(
        initial.text().text(),
        "fn a() {}\nfn b() {}\nfn c() {}\nfn d() {}\n"
    );
    Ok(())
}

#[test]
fn deferred_syntax_requires_exact_text_and_grammar_identity() -> Result<()> {
    let grammar = rust()?;
    let plain = language::BufferSnapshot::plain(snapshot("fn old() {}")?);
    let first = plain.parsed(grammar.clone(), None, BUDGET)?;
    let hit = plain.parsed(grammar.clone(), Some(&first), Duration::ZERO)?;
    assert!(std::ptr::eq(
        hit.syntax().context("hit")?,
        first.syntax().context("first")?
    ));
    assert!(plain.parsed(rust()?, Some(&first), Duration::ZERO).is_err());
    let independent = language::BufferSnapshot::plain(snapshot("fn old() {}")?);
    assert!(
        independent
            .parsed(grammar.clone(), Some(&first), Duration::ZERO)
            .is_err()
    );

    let replace = |base: &language::BufferSnapshot, range, replacement| {
        let mut edits = [Edit { range, replacement }];
        let batch = EditBatch::new(base.text(), &mut edits, 1024)?;
        base.edited(&batch, Duration::ZERO)
    };
    let second = replace(&plain, 0..11, "struct Example;")?;
    let third = replace(&second, 7..14, "Revised")?;
    assert!(
        second
            .parsed(grammar.clone(), Some(&first), Duration::ZERO)
            .is_err()
    );
    assert!(second.syntax().is_none());
    let skipped = third.parsed(grammar.clone(), Some(&first), BUDGET)?;
    let cold = third.parsed(grammar, None, BUDGET)?;
    assert_eq!(
        skipped.syntax().context("skipped")?.node().to_sexp(),
        cold.syntax().context("cold")?.node().to_sexp()
    );
    assert_eq!(first.text().text(), "fn old() {}");
    Ok(())
}

#[test]
fn unavailable_grammar_preserves_selector_precedence_and_ambiguity() -> Result<()> {
    let mut registry = LanguageRegistry::default();
    registry.declare("missing", &["build.rs"], &["rs"])?;
    registry.register(
        Language::new("rust", tree_sitter_rust::LANGUAGE.into())?,
        &[],
        &["rs"],
    )?;
    assert_eq!(
        registry.language_name_for_path("src/build.rs")?,
        Some("missing")
    );
    assert!(registry.language_for_path("src/build.rs").is_err());
    assert!(registry.language_name_for_path("src/main.rs").is_err());
    registry.bind_path("src/main.rs", Some("rust"))?;
    assert_eq!(
        registry.language_name_for_path("src/main.rs")?,
        Some("rust")
    );
    assert!(
        registry
            .install(Language::new("rust", tree_sitter_rust::LANGUAGE.into())?)
            .is_err()
    );
    Ok(())
}
