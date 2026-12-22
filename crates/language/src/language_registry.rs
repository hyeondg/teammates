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
    paths: BTreeMap<String, String>,
}

struct Registration {
    language: Option<Arc<Language>>,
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
        self.declare(language.name(), filenames, extensions)?;
        self.install(language)
    }

    /// Reserve selectors before native loading. Failed grammars must still
    /// win an exact filename or make a suffix ambiguous.
    pub fn declare(&mut self, name: &str, filenames: &[&str], extensions: &[&str]) -> Result<()> {
        Language::validate_name(name)?;
        ensure!(
            !self.languages.contains_key(name),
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
        self.languages.insert(
            name.to_owned(),
            Registration {
                language: None,
                filenames: filenames.iter().map(|name| (*name).to_owned()).collect(),
                suffixes,
            },
        );
        Ok(())
    }

    /// Attach the validated native language exactly once.
    pub fn install(&mut self, language: Language) -> Result<Arc<Language>> {
        let entry = self
            .languages
            .get_mut(language.name())
            .context("undeclared language")?;
        ensure!(
            entry.language.is_none(),
            "duplicate language implementation"
        );
        let language = Arc::new(language);
        entry.language = Some(Arc::clone(&language));
        Ok(language)
    }

    pub fn language_for_name(&self, name: &str) -> Option<Arc<Language>> {
        self.languages
            .get(name)
            .and_then(|entry| entry.language.clone())
    }

    /// Bind a project-relative path. Removing a binding restores automatic selection.
    /// Existing snapshots retain the language chosen when they were built.
    pub fn bind_path(&mut self, path: &str, name: Option<&str>) -> Result<()> {
        ensure!(
            !path.contains('\\') && !path.split('/').any(|s| matches!(s, "" | "." | "..")),
            "expected a clean project-relative path"
        );
        if let Some(name) = name {
            ensure!(self.languages.contains_key(name), "unknown language");
            self.paths.insert(path.to_owned(), name.to_owned());
        } else {
            self.paths.remove(path);
        }
        Ok(())
    }

    /// A document-specific choice can bypass lookup by supplying its language
    /// directly to the buffer. Otherwise path, filename and suffix win in order.
    pub fn language_for_path(&self, path: &str) -> Result<Option<Arc<Language>>> {
        self.language_name_for_path(path)?
            .map(|name| self.language_for_name(name).context("language unavailable"))
            .transpose()
    }

    /// Return the selected name even when the native grammar failed to load.
    pub fn language_name_for_path(&self, path: &str) -> Result<Option<&str>> {
        if let Some(name) = self.paths.get(path) {
            return Ok(Some(name));
        }
        let filename = path.rsplit('/').next().unwrap_or(path);
        let exact = self
            .languages
            .iter()
            .filter(|(_, entry)| entry.filenames.iter().any(|name| name == filename));
        if let Some(name) = unique(exact, path)? {
            return Ok(Some(name));
        }
        let suffix = self.languages.iter().filter(|(_, entry)| {
            entry
                .suffixes
                .iter()
                .any(|suffix| filename.ends_with(suffix))
        });
        unique(suffix, path)
    }
}

fn unique<'a>(
    mut matches: impl Iterator<Item = (&'a String, &'a Registration)>,
    path: &str,
) -> Result<Option<&'a str>> {
    let first = matches.next();
    ensure!(
        matches.next().is_none(),
        "ambiguous language for {path}, bind a language explicitly"
    );
    Ok(first.map(|(name, _)| name.as_str()))
}
