//! Validation helpers shared by the server (authoritative) and clients (early, friendly errors).

use crate::account::AccountSelector;
use crate::consts::{
    MAX_CONTENT_TYPE_LEN, MAX_ROOM_NAME_CHARS, MAX_RULE_ACCOUNTS, MAX_TRACK_NAME_LEN,
};
use crate::error::{ProtoError, codes};
use crate::rule::Rule;

/// Track names: 1 to 64 characters of `A-Z a-z 0-9 . _ -`. Code `invalid_track_name`.
pub fn validate_track_name(name: &str) -> Result<(), ProtoError> {
    let ok = !name.is_empty()
        && name.len() <= MAX_TRACK_NAME_LEN
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'));
    if ok {
        Ok(())
    } else {
        Err(ProtoError::invalid(
            codes::INVALID_TRACK_NAME,
            format!(
                "track name {name:?} is invalid: use 1 to {MAX_TRACK_NAME_LEN} characters of A-Z, a-z, 0-9, `.`, `_` and `-`"
            ),
        ))
    }
}

/// Content types: 1 to 127 characters of printable ASCII (space through `~`), e.g.
/// `audio/opus`, `text/plain; charset=utf-8`. Code `invalid_content_type`. Leave the content
/// type out rather than sending an empty one.
pub fn validate_content_type(content_type: &str) -> Result<(), ProtoError> {
    let ok = !content_type.is_empty()
        && content_type.len() <= MAX_CONTENT_TYPE_LEN
        && content_type.bytes().all(|b| (0x20..=0x7e).contains(&b));
    if ok {
        Ok(())
    } else {
        Err(ProtoError::invalid(
            codes::INVALID_CONTENT_TYPE,
            format!(
                "content type {content_type:?} is invalid: use 1 to {MAX_CONTENT_TYPE_LEN} printable ASCII characters, e.g. text/plain"
            ),
        ))
    }
}

/// Room names: at most 100 characters (Unicode scalar values), no control characters
/// (newlines, tabs…). Empty means unnamed. Code `invalid_room_name`.
pub fn validate_room_name(name: &str) -> Result<(), ProtoError> {
    let chars = name.chars().count();
    if chars > MAX_ROOM_NAME_CHARS {
        return Err(ProtoError::invalid(
            codes::INVALID_ROOM_NAME,
            format!(
                "the room name is {chars} characters; at most {MAX_ROOM_NAME_CHARS} are allowed"
            ),
        ));
    }
    if name.chars().any(char::is_control) {
        return Err(ProtoError::invalid(
            codes::INVALID_ROOM_NAME,
            "the room name contains control characters (newlines, tabs…); use plain text",
        ));
    }
    Ok(())
}

/// Rule lists: at most 1000 accounts. Code `too_many_accounts`.
pub fn validate_rule_size<A>(rule: &Rule<A>) -> Result<(), ProtoError> {
    let n = rule.accounts().len();
    if n > MAX_RULE_ACCOUNTS {
        return Err(ProtoError::invalid(
            codes::TOO_MANY_ACCOUNTS,
            format!("the rule lists {n} accounts; at most {MAX_RULE_ACCOUNTS} are allowed"),
        ));
    }
    Ok(())
}

/// An account reference: a uuid (36 characters), `c:handle` or `si:handle` (handle: 1 to 64
/// of `a-z 0-9 - _`, case-insensitive). Returns it normalized to lowercase. Code
/// `invalid_account`. Existence is checked by Silicon Accounts, not here.
pub fn parse_account_ref(s: &str) -> Result<AccountSelector, ProtoError> {
    AccountSelector::parse(s)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn track_names() {
        for ok in [
            "a",
            "chat",
            "audio.opus",
            "v-1_2",
            &"x".repeat(64),
            "ABC.def-9_",
        ] {
            assert!(validate_track_name(ok).is_ok(), "{ok:?}");
        }
        for bad in [
            "",
            "has space",
            "slash/no",
            "ünï",
            "tab\t",
            &"x".repeat(65),
            "a:b",
            "a,b",
        ] {
            let err = validate_track_name(bad).unwrap_err();
            assert_eq!(err.code(), codes::INVALID_TRACK_NAME, "{bad:?}");
        }
        // the message escapes what it echoes
        let msg = validate_track_name("a\nb").unwrap_err().to_string();
        assert!(msg.contains("\"a\\nb\""), "{msg}");
    }

    #[test]
    fn content_types() {
        for ok in [
            "audio/opus",
            "text/plain; charset=utf-8",
            "a",
            &"x".repeat(127),
            "application/vnd.x+json",
        ] {
            assert!(validate_content_type(ok).is_ok(), "{ok:?}");
        }
        for bad in [
            "",
            &"x".repeat(128),
            "text/\u{7f}",
            "text/plain\n",
            "tëxt/plain",
            "\t",
        ] {
            let err = validate_content_type(bad).unwrap_err();
            assert_eq!(err.code(), codes::INVALID_CONTENT_TYPE, "{bad:?}");
        }
    }

    #[test]
    fn room_names() {
        for ok in ["", "demo", "Démo room 🎥", &"é".repeat(100)] {
            assert!(validate_room_name(ok).is_ok(), "{ok:?}");
        }
        for bad in [
            &"a".repeat(101),
            "two\nlines",
            "tab\there",
            "nul\0",
            "bell\u{7}",
            "c1\u{85}",
        ] {
            let err = validate_room_name(bad).unwrap_err();
            assert_eq!(err.code(), codes::INVALID_ROOM_NAME, "{bad:?}");
        }
    }

    #[test]
    fn rule_sizes() {
        let max: Rule<u32> = Rule::only(0..MAX_RULE_ACCOUNTS as u32);
        assert!(validate_rule_size(&max).is_ok());
        let over: Rule<u32> = Rule::except(0..=MAX_RULE_ACCOUNTS as u32);
        assert_eq!(
            validate_rule_size(&over).unwrap_err().code(),
            codes::TOO_MANY_ACCOUNTS
        );
        assert!(validate_rule_size(&Rule::<u32>::Everyone).is_ok());
    }

    #[test]
    fn account_refs() {
        assert_eq!(parse_account_ref("si:X").unwrap().to_string(), "si:x");
        assert_eq!(
            parse_account_ref("nope!").unwrap_err().code(),
            codes::INVALID_ACCOUNT
        );
    }
}
