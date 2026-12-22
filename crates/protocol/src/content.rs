use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

/// SHA-256 over exact bytes. No path, Unicode or line-ending normalization.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "String")]
pub struct ContentHash(String);

impl ContentHash {
    pub fn digest(bytes: &[u8]) -> Self {
        Self::finish(Sha256::new().chain_update(bytes))
    }

    /// Finalize a streamed document without flattening its rope.
    pub fn finish(digest: Sha256) -> Self {
        Self(format!("{:x}", digest.finalize()))
    }
    pub fn as_str(&self) -> &str {
        &self.0
    }
    pub fn into_string(self) -> String {
        self.0
    }
    pub fn matches(&self, bytes: &[u8]) -> bool {
        *self == Self::digest(bytes)
    }
}

impl TryFrom<String> for ContentHash {
    type Error = anyhow::Error;
    fn try_from(value: String) -> Result<Self> {
        ensure!(
            value.len() == 64 && value.bytes().all(|b| matches!(b,b'0'..=b'9'|b'a'..=b'f')),
            "invalid_params: expected lowercase SHA-256"
        );
        Ok(Self(value))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn digest_covers_final_newline_and_requires_canonical_hex() -> Result<()> {
        let hash = ContentHash::digest(b"abc");
        assert_eq!(
            hash.as_str(),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
        assert_eq!(
            ContentHash::finish(Sha256::new().chain_update(b"a").chain_update(b"bc")),
            hash
        );
        assert!(!hash.matches(b"abc\n"));
        assert_eq!(
            serde_json::from_value::<ContentHash>(serde_json::json!(hash))?,
            hash
        );
        for invalid in [hash.as_str().to_uppercase(), "a".repeat(63), "g".repeat(64)] {
            assert!(ContentHash::try_from(invalid).is_err());
        }
        Ok(())
    }
}
