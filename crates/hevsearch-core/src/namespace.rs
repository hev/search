//! Namespace identifiers and validation.

use serde::{Deserialize, Deserializer, Serialize};

use crate::HevSearchError;

/// Maximum length of a namespace identifier, in ASCII bytes.
///
/// Matches Turbopuffer v2/v3 namespace length limits (`1..=128`).
pub const MAX_NAMESPACE_LEN: usize = 128;

/// A validated namespace identifier.
///
/// Namespace names are 1..=128 ASCII bytes matching `[A-Za-z0-9._-]`,
/// excluding `.` and `..` so every namespace is a single safe,
/// unreserved path/URI segment. Validation happens once at construction
/// (including deserialization); thereafter the value is guaranteed
/// well-formed.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize)]
pub struct NamespaceId(String);

impl<'de> Deserialize<'de> for NamespaceId {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let raw = String::deserialize(deserializer)?;
        Self::new(raw).map_err(serde::de::Error::custom)
    }
}

impl NamespaceId {
    /// Parse and validate a namespace name.
    pub fn new(name: impl Into<String>) -> Result<Self, HevSearchError> {
        let name = name.into();
        if name.is_empty() || name.len() > MAX_NAMESPACE_LEN || matches!(name.as_str(), "." | "..")
        {
            return Err(HevSearchError::InvalidNamespace(name));
        }
        if !name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
        {
            return Err(HevSearchError::InvalidNamespace(name));
        }
        Ok(Self(name))
    }

    /// Return the raw string form of this namespace id.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Display for NamespaceId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_valid_names() {
        let max_len = "A".repeat(MAX_NAMESPACE_LEN);
        let valid_names = [
            "acme",
            "acme-prod",
            "ns-2026",
            "a",
            "A",
            "0",
            "_",
            "-",
            "Acme",
            "NOT_LOWERCASE",
            "ns_underscore",
            "org.team.prod",
            "tpufbench_cohere_1m_v3.parity-Run01",
            ".hidden",
            "a..b",
            "...",
            "-leading-and-trailing-",
            "_leading_and_trailing_",
            max_len.as_str(),
        ];
        for name in valid_names {
            let parsed = NamespaceId::new(name).unwrap_or_else(|e| {
                panic!("should accept {name:?}: {e}");
            });
            assert_eq!(parsed.as_str(), name, "must preserve exact bytes/casing");
        }
    }

    #[test]
    fn preserves_case_distinction() {
        let upper = NamespaceId::new("TpufBench_Cohere").unwrap();
        let lower = NamespaceId::new("tpufbench_cohere").unwrap();
        assert_ne!(upper, lower);
        assert_eq!(upper.as_str(), "TpufBench_Cohere");
        assert_eq!(lower.as_str(), "tpufbench_cohere");
    }

    #[test]
    fn rejects_empty() {
        assert!(NamespaceId::new("").is_err());
    }

    #[test]
    fn rejects_over_max_length() {
        assert!(NamespaceId::new("a".repeat(MAX_NAMESPACE_LEN)).is_ok());
        assert!(NamespaceId::new("a".repeat(MAX_NAMESPACE_LEN + 1)).is_err());
    }

    #[test]
    fn rejects_dot_traversal_segments() {
        assert!(NamespaceId::new(".").is_err());
        assert!(NamespaceId::new("..").is_err());
    }

    #[test]
    fn rejects_slashes_control_whitespace_and_invalid_chars() {
        let invalid_names = [
            "a/b",
            "/leading",
            "trailing/",
            "../escape",
            "./current",
            "a\\b",
            "a\0b",
            "a b",
            " leading",
            "trailing ",
            "a\tb",
            "a\nb",
            "a\rb",
            "a\x01b",
            "a\x7fb",
            "a:b",
            "a?b",
            "a#b",
            "a%20b",
            "a~b",
            "a@b",
            "bad!ns",
            "café",
            "ns-🚀",
        ];
        for name in invalid_names {
            assert!(
                NamespaceId::new(name).is_err(),
                "should reject invalid namespace {name:?}"
            );
        }
    }

    #[test]
    fn serde_roundtrip_validates_namespace() {
        let original = NamespaceId::new("tpufbench_Cohere.1M-v3").unwrap();
        let json = serde_json::to_string(&original).unwrap();
        assert_eq!(json, "\"tpufbench_Cohere.1M-v3\"");
        let decoded: NamespaceId = serde_json::from_str(&json).unwrap();
        assert_eq!(decoded, original);

        for invalid in ["\"\"", "\".\"", "\"..\"", "\"a/b\"", "\"bad!ns\""] {
            assert!(
                serde_json::from_str::<NamespaceId>(invalid).is_err(),
                "serde must reject {invalid}"
            );
        }
        let over_max = format!("\"{}\"", "x".repeat(MAX_NAMESPACE_LEN + 1));
        assert!(serde_json::from_str::<NamespaceId>(&over_max).is_err());
    }
}
