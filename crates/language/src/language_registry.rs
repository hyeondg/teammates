// Adapted from Zed crates/language/src/language_registry.rs. See ../README.md.
// SPDX-License-Identifier: GPL-3.0-or-later

use std::collections::BTreeMap;
use std::sync::Arc;

use anyhow::{Context, Result, ensure};

use crate::Language;

/// A headless registry of native grammars. Lookups never read files, start
/// servers or guess between languages with equally specific selectors.
#[derive(Default)]
pub struct LanguageRegistry {
    languages: BTreeMap<String, Registration>,
    paths: BTreeMap<String, Arc<Language>>,
}

struct Registration {
    language: Arc<Language>,
    filenames: Vec<String>,
    suffixes: Vec<String>,
}

impl LanguageRegistry {
    /// Extensions may include a leading dot or multiple components, such as
    /// `d.ts`. All selectors are case sensitive, as in the semantic manifest.
    pub fn register(
        &mut self,
        language: Language,
        filenames: &[&str],
        extensions: &[&str],
    ) -> Result<Arc<Language>> {
        ensure!(
            !self.languages.contains_key(language.name()),
            "duplicate language name"
        );
        let valid =
            |s: &str| !s.is_empty() && !s.contains(['/', '\\']) && !s.chars().any(char::is_control);
        ensure!(
            filenames.iter().all(|name| valid(name)),
            "invalid filename selector"
        );
        let suffixes = extensions
            .iter()
            .map(|extension| {
                let ext = extension.trim_start_matches('.');
                ensure!(valid(ext), "invalid extension selector");
                Ok(format!(".{ext}"))
            })
            .collect::<Result<Vec<_>>>()?;
        let language = Arc::new(language);
        self.languages.insert(
            language.name().to_owned(),
            Registration {
                language: Arc::clone(&language),
                filenames: filenames.iter().map(|name| (*name).to_owned()).collect(),
                suffixes,
            },
        );
        Ok(language)
    }

    pub fn language_for_name(&self, name: &str) -> Option<Arc<Language>> {
        self.languages
            .get(name)
            .map(|entry| Arc::clone(&entry.language))
    }

    /// Bind a project-relative path. Removing a binding restores automatic selection.
    /// Existing snapshots retain the language chosen when they were built.
    pub fn bind_path(&mut self, path: &str, name: Option<&str>) -> Result<()> {
        ensure!(
            !path.contains('\\') && !path.split('/').any(|s| matches!(s, "" | "." | "..")),
            "expected a clean project-relative path"
        );
        if let Some(name) = name {
            let language = self.language_for_name(name).context("unknown language")?;
            self.paths.insert(path.to_owned(), language);
        } else {
            self.paths.remove(path);
        }
        Ok(())
    }

    /// A document-specific choice can bypass lookup by supplying its language
    /// directly to the buffer. Otherwise path, filename and suffix win in order.
    pub fn language_for_path(&self, path: &str) -> Result<Option<Arc<Language>>> {
        if let Some(language) = self.paths.get(path) {
            return Ok(Some(Arc::clone(language)));
        }
        let filename = path.rsplit('/').next().unwrap_or(path);
        let by_filename =
            |entry: &&Registration| entry.filenames.iter().any(|name| name == filename);
        let exact = self.languages.values().filter(by_filename);
        if let Some(language) = unique(exact, path)? {
            return Ok(Some(language));
        }
        let suffix = self.languages.values().filter(|entry| {
            entry
                .suffixes
                .iter()
                .any(|suffix| filename.ends_with(suffix))
        });
        unique(suffix, path)
    }
}

fn unique<'a>(
    mut matches: impl Iterator<Item = &'a Registration>,
    path: &str,
) -> Result<Option<Arc<Language>>> {
    let first = matches.next();
    ensure!(
        matches.next().is_none(),
        "ambiguous language for {path}, bind a language explicitly"
    );
    Ok(first.map(|entry| Arc::clone(&entry.language)))
}
