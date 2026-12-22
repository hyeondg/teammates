use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};

/// Lexical project path. Filesystem containment is checked separately by the store.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "String")]
pub struct ProjectPath(String);

impl ProjectPath {
    pub fn validate(raw: &str) -> Result<()> {
        ensure!(
            raw.len() <= 4096
                && !raw.contains(['\\', '\0'])
                && !raw.split('/').any(|part| matches!(part, "" | "." | ".."))
                && std::path::Path::new(raw)
                    .components()
                    .all(|c| matches!(c, std::path::Component::Normal(_))),
            "invalid_params: path must be a clean relative project path"
        );
        Ok(())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl TryFrom<String> for ProjectPath {
    type Error = anyhow::Error;
    fn try_from(value: String) -> Result<Self> {
        Self::validate(&value)?;
        Ok(Self(value))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lexical_rules_apply_to_wire_and_local_paths() -> Result<()> {
        for bad in [
            "",
            "/a",
            "../a",
            "a//b",
            "a/./b",
            "a/",
            "a\\b",
            "a\0b",
            &"x".repeat(4097),
        ] {
            assert!(ProjectPath::validate(bad).is_err());
            assert!(serde_json::from_value::<ProjectPath>(serde_json::json!(bad)).is_err());
        }
        assert_eq!(
            ProjectPath::try_from("src/한.rs".to_owned())?.as_str(),
            "src/한.rs"
        );
        Ok(())
    }
}
