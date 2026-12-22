// Adapted from Zed crates/language/src/language.rs. See ../README.md.
// SPDX-License-Identifier: GPL-3.0-or-later

#![doc = include_str!("../README.md")]
#![forbid(unsafe_code)]

mod syntax_map;

use anyhow::Result;
use coordinates::ByteRange;
use coordinates::lsp::Encoding;
use serde_json::{Value, json};
pub use syntax_map::{ParseTimeout, SyntaxLayer, SyntaxMapCapture};
use text::BufferSnapshot;

/// Convert a validated UTF-8 range on one snapshot to its negotiated LSP range.
/// This also works on plain text with no grammar. For the reverse conversion
/// use [Encoding::range_from_lsp].
pub fn range_to_lsp(text: &BufferSnapshot, encoding: Encoding, range: ByteRange) -> Result<Value> {
    coordinates::validate(text.as_rope(), &range)?;
    Ok(json!({
        "start": encoding.point_to_lsp(text, range.start)?,
        "end": encoding.point_to_lsp(text, range.end)?,
    }))
}
