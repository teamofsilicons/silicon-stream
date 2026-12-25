//! Accounts: [`AccountKind`], [`AccountRef`] (output form) and [`AccountSelector`] (input form).

use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::consts::MAX_ACCOUNT_HANDLE_LEN;
use crate::error::{ProtoError, codes};

/// The permanent Accounts subject. Older and organization work accounts can have a
/// case-sensitive alphanumeric subject instead of a hyphenated UUID.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct AccountUuid(AccountKey);

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
enum AccountKey {
    Standard(Uuid),
    Legacy { text: [u8; 12], len: u8 },
}

impl AccountUuid {
    /// Parses a permanent Accounts key, retaining case for legacy subjects.
    pub fn parse_str(value: &str) -> Result<Self, &'static str> {
        if value.len() == 36
            && let Ok(uuid) = Uuid::parse_str(value)
        {
            return Ok(uuid.into());
        }
        if (3..=12).contains(&value.len()) && value.bytes().all(|c| c.is_ascii_alphanumeric()) {
            let mut text = [0; 12];
            text[..value.len()].copy_from_slice(value.as_bytes());
            return Ok(Self(AccountKey::Legacy {
                text,
                len: value.len() as u8,
            }));
        }
        Err("invalid permanent Accounts identifier")
    }
}

impl From<Uuid> for AccountUuid {
    fn from(value: Uuid) -> Self {
        Self(AccountKey::Standard(value))
    }
}
impl PartialEq<Uuid> for AccountUuid {
    fn eq(&self, uuid: &Uuid) -> bool {
        self.0 == AccountKey::Standard(*uuid)
    }
}
impl fmt::Display for AccountUuid {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.0 {
            AccountKey::Standard(uuid) => uuid.fmt(f),
            AccountKey::Legacy { text, len } => f.write_str(
                std::str::from_utf8(&text[..usize::from(*len)]).map_err(|_| fmt::Error)?,
            ),
        }
    }
}
impl Serialize for AccountUuid {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}
impl<'de> Deserialize<'de> for AccountUuid {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        Self::parse_str(&String::deserialize(deserializer)?).map_err(serde::de::Error::custom)
    }
}

/// Carbon (human) or Silicon (agent). JSON: `"carbon"` / `"silicon"`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum AccountKind {
    /// A human account; ids start with `c:`.
    Carbon,
    /// An agent account; ids start with `si:`.
    Silicon,
}

impl AccountKind {
    /// `"carbon"` or `"silicon"`.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Carbon => "carbon",
            Self::Silicon => "silicon",
        }
    }

    /// The id prefix: `"c:"` or `"si:"`.
    pub fn prefix(self) -> &'static str {
        match self {
            Self::Carbon => "c:",
            Self::Silicon => "si:",
        }
    }

    /// The kind an id's prefix names (`c:…` → Carbon, `si:…` → Silicon), case-insensitively.
    pub fn from_id(id: &str) -> Option<Self> {
        let lower = |n: usize| id.get(..n).map(str::to_ascii_lowercase);
        if lower(3).as_deref() == Some("si:") {
            Some(Self::Silicon)
        } else if lower(2).as_deref() == Some("c:") {
            Some(Self::Carbon)
        } else {
            None
        }
    }
}

impl fmt::Display for AccountKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// An account as the server reports it: `{"uuid": "…", "id": "si:alice", "kind": "silicon"}`.
///
/// `uuid` is permanent and is what everything is keyed by; `id` is the current public id
/// (it can change).
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct AccountRef {
    /// The Silicon Accounts uuid (token `sub`).
    pub uuid: AccountUuid,
    /// The current `c:` / `si:` id.
    pub id: String,
    /// Carbon or Silicon.
    pub kind: AccountKind,
}

impl fmt::Display for AccountRef {
    /// The id, or the uuid when the id is unknown (empty).
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.id.is_empty() {
            write!(f, "{}", self.uuid)
        } else {
            f.write_str(&self.id)
        }
    }
}

/// An account as a person or a request names it: a uuid, `c:handle` or `si:handle`.
///
/// Parsing checks the shape only and normalizes to lowercase; whether the account exists is
/// for Silicon Accounts to say (`422 unknown_account`). Serializes as its string form.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub enum AccountSelector {
    /// A permanent standard or legacy Accounts subject.
    Uuid(AccountUuid),
    /// A lowercase `c:handle` or `si:handle`.
    Id(String),
}

impl AccountSelector {
    /// Parses and normalizes an account reference (see [`crate::parse_account_ref`]).
    pub fn parse(s: &str) -> Result<Self, ProtoError> {
        let s = s.trim();
        if s.is_empty() {
            return Err(ProtoError::invalid(
                codes::INVALID_ACCOUNT,
                "an account is empty: use a uuid, c:<handle> or si:<handle>",
            ));
        }
        if let Some(kind) = AccountKind::from_id(s) {
            let handle = &s[kind.prefix().len()..];
            let valid_chars = handle
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.'));
            if handle.split('.').any(str::is_empty)
                || handle.len() > MAX_ACCOUNT_HANDLE_LEN
                || !valid_chars
            {
                return Err(ProtoError::invalid(
                    codes::INVALID_ACCOUNT,
                    format!(
                        "{s:?} is not a valid account id: after `{}` use 1 to {MAX_ACCOUNT_HANDLE_LEN} characters of a-z, 0-9, `-`, `_` and dot-separated organization names",
                        kind.prefix()
                    ),
                ));
            }
            return Ok(Self::Id(format!(
                "{}{}",
                kind.prefix(),
                handle.to_ascii_lowercase()
            )));
        }
        if let Ok(uuid) = AccountUuid::parse_str(s) {
            return Ok(Self::Uuid(uuid));
        }
        let hint = if s.contains(':') {
            String::new()
        } else {
            format!(" (did you mean si:{0} or c:{0}?)", s.to_ascii_lowercase())
        };
        Err(ProtoError::invalid(
            codes::INVALID_ACCOUNT,
            format!("{s:?} is not an account: use a uuid, c:<handle> or si:<handle>{hint}"),
        ))
    }

    /// The kind, when the selector is an id.
    pub fn kind(&self) -> Option<AccountKind> {
        match self {
            Self::Uuid(_) => None,
            Self::Id(id) => AccountKind::from_id(id),
        }
    }
}

impl fmt::Display for AccountSelector {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Uuid(uuid) => write!(f, "{uuid}"),
            Self::Id(id) => f.write_str(id),
        }
    }
}

impl FromStr for AccountSelector {
    type Err = ProtoError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::parse(s)
    }
}

impl TryFrom<String> for AccountSelector {
    type Error = ProtoError;

    fn try_from(s: String) -> Result<Self, Self::Error> {
        Self::parse(&s)
    }
}

impl From<AccountSelector> for String {
    fn from(s: AccountSelector) -> Self {
        s.to_string()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const U: &str = "550e8400-e29b-41d4-a716-446655440000";

    #[test]
    fn kind_serde_and_prefixes() {
        assert_eq!(
            serde_json::to_string(&AccountKind::Carbon).unwrap(),
            "\"carbon\""
        );
        assert_eq!(
            serde_json::from_str::<AccountKind>("\"silicon\"").unwrap(),
            AccountKind::Silicon
        );
        assert!(serde_json::from_str::<AccountKind>("\"robot\"").is_err());
        assert_eq!(AccountKind::from_id("si:x"), Some(AccountKind::Silicon));
        assert_eq!(AccountKind::from_id("SI:x"), Some(AccountKind::Silicon));
        assert_eq!(AccountKind::from_id("c:x"), Some(AccountKind::Carbon));
        assert_eq!(AccountKind::from_id("s:x"), None);
        assert_eq!(AccountKind::from_id("c"), None);
        assert_eq!(AccountKind::from_id(""), None);
        // multi-byte input must not panic on the prefix slice
        assert_eq!(AccountKind::from_id("é"), None);
        assert_eq!(AccountKind::from_id("sé:x"), None);
    }

    #[test]
    fn account_ref_json_and_display() {
        let a = AccountRef {
            uuid: AccountUuid::parse_str(U).unwrap(),
            id: "si:alice".into(),
            kind: AccountKind::Silicon,
        };
        let json = serde_json::to_value(&a).unwrap();
        assert_eq!(
            json,
            serde_json::json!({"uuid": U, "id": "si:alice", "kind": "silicon"})
        );
        assert_eq!(serde_json::from_value::<AccountRef>(json).unwrap(), a);
        assert_eq!(a.to_string(), "si:alice");
        let anon = AccountRef {
            id: String::new(),
            ..a
        };
        assert_eq!(anon.to_string(), U);
    }

    #[test]
    fn selector_parses_and_normalizes() {
        assert_eq!(
            AccountSelector::parse(" si:Alice ").unwrap(),
            AccountSelector::Id("si:alice".into())
        );
        assert_eq!(
            AccountSelector::parse("C:bob_2-x").unwrap(),
            AccountSelector::Id("c:bob_2-x".into())
        );
        let upper = U.to_ascii_uppercase();
        assert_eq!(
            AccountSelector::parse(&upper).unwrap(),
            AccountSelector::Uuid(AccountUuid::parse_str(U).unwrap())
        );
        assert_eq!(AccountSelector::parse(&upper).unwrap().to_string(), U);
        assert_eq!(
            AccountSelector::parse("si:a").unwrap().kind(),
            Some(AccountKind::Silicon)
        );
        assert_eq!(AccountSelector::parse(U).unwrap().kind(), None);
    }

    #[test]
    fn selector_rejects_bad_shapes() {
        for bad in [
            "",
            "   ",
            "si:",
            "c:",
            "si:has space",
            "si:double..dot",
            "si:é",
            "x:abc",
            "@alice",
            "{550e8400-e29b-41d4-a716-446655440000}",
            "550e8400-e29b-41d4-a716-44665544000g",
        ] {
            let err = AccountSelector::parse(bad).unwrap_err();
            assert_eq!(err.code(), codes::INVALID_ACCOUNT, "{bad:?}");
        }
        assert!(AccountSelector::parse("si:scout.studio").is_ok());
        let long = format!("si:{}", "a".repeat(MAX_ACCOUNT_HANDLE_LEN + 1));
        assert!(AccountSelector::parse(&long).is_err());
        let ok = format!("si:{}", "a".repeat(MAX_ACCOUNT_HANDLE_LEN));
        assert!(AccountSelector::parse(&ok).is_ok());
        assert_ne!(
            AccountSelector::parse("AbC").unwrap(),
            AccountSelector::parse("abc").unwrap()
        );
    }

    #[test]
    fn selector_serde_is_a_string() {
        let s: AccountSelector = serde_json::from_str("\"SI:Bob\"").unwrap();
        assert_eq!(s, AccountSelector::Id("si:bob".into()));
        assert_eq!(serde_json::to_string(&s).unwrap(), "\"si:bob\"");
        let err = serde_json::from_str::<AccountSelector>("\"@bob\"").unwrap_err();
        assert!(err.to_string().contains("not an account"), "{err}");
    }
}
