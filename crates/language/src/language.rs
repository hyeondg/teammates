// Adapted from Zed crates/language/src/language.rs. See ../README.md.
// SPDX-License-Identifier: GPL-3.0-or-later

#![doc = include_str!("../README.md")]
#![forbid(unsafe_code)]

mod buffer;
mod diagnostic_set;
mod language_registry;
mod lsp_mirror;
mod syntax_map;

use std::sync::Arc;

use anyhow::{Result, ensure};
pub use buffer::{Buffer, BufferSnapshot};
pub use diagnostic_set::{DiagnosticEntry, DiagnosticSet};
pub use language_registry::LanguageRegistry;
pub use lsp_mirror::{LspMirror, SyncKind};
pub use syntax_map::{ParseTimeout, SyntaxMap, SyntaxMapCapture};

/// An immutable, named native grammar. A replacement is a new allocation,
/// even when its name is identical. Existing snapshots keep the original.
pub struct Language {
    name: String,
    grammar: tree_sitter::Language,
    // Native libraries must be dropped after their grammar and all derived trees.
    _owner: Option<Arc<dyn Send + Sync>>,
}

impl Language {
    /// Construct a language backed by a statically linked grammar.
    pub fn new(name: impl Into<String>, grammar: tree_sitter::Language) -> Result<Self> {
        let name = name.into();
        Self::validate_name(&name)?;
        tree_sitter::Parser::new().set_language(&grammar)?;
        Ok(Self {
            name,
            grammar,
            _owner: None,
        })
    }

    /// For a dynamically loaded grammar, retain its library before sharing
    /// the language. The host is responsible for loading the matching library.
    pub fn with_owner(
        name: impl Into<String>,
        grammar: tree_sitter::Language,
        owner: Arc<dyn Send + Sync>,
    ) -> Result<Self> {
        let mut language = Self::new(name, grammar)?;
        language._owner = Some(owner);
        Ok(language)
    }

    pub fn validate_name(name: &str) -> Result<()> {
        ensure!(
            !name.is_empty()
                && name.len() <= 128
                && name
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-')),
            "invalid language name"
        );
        Ok(())
    }

    pub fn abi_version(&self) -> usize {
        self.grammar.abi_version()
    }

    pub fn name(&self) -> &str {
        &self.name
    }
}
