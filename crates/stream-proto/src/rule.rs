//! Access rules (`join` / `send`): the JSON form and the CLI syntax.
//!
//! [`Rule<A>`] is generic over how an account is written:
//! - [`RuleSpec`] = `Rule<String>`: the input form in request bodies (`"si:alice"`, a uuid…).
//!   Validate it with [`RuleSpec::parse_accounts`].
//! - `Rule` = `Rule<AccountRef>`: the output form in responses (`{"uuid","id","kind"}`).
//! - The server stores `Rule<Uuid>` and converts with [`Rule::map`] / [`Rule::with_accounts`].
//!
//! The owner may always join and send; rules never need to list the owner.

use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Serialize};

use crate::account::{AccountRef, AccountSelector};
use crate::consts::MAX_RULE_ACCOUNTS;
use crate::error::{ProtoError, codes};
use crate::validate::validate_rule_size;

/// Who may join or send. JSON: `{"mode":"everyone"}`, `{"mode":"only","accounts":[…]}`,
/// `{"mode":"except","accounts":[…]}`. A missing `accounts` reads as `[]`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case")]
pub enum Rule<A = AccountRef> {
    /// Every signed-in Carbon or Silicon.
    Everyone,
    /// Only these accounts (and the owner). `Only { accounts: [] }` is "owner only".
    Only {
        /// The allowed accounts.
        #[serde(default = "Vec::new")]
        accounts: Vec<A>,
    },
    /// Everyone except these accounts (the owner is never excluded).
    Except {
        /// The excluded accounts.
        #[serde(default = "Vec::new")]
        accounts: Vec<A>,
    },
}

/// The input form of a rule: accounts as strings (uuid, `c:id`, `si:id`).
pub type RuleSpec = Rule<String>;

impl<A> Rule<A> {
    /// `{"mode":"everyone"}`.
    pub fn everyone() -> Self {
        Self::Everyone
    }

    /// `{"mode":"only","accounts":[]}`: nobody but the owner (the default `join` rule).
    pub fn owner_only() -> Self {
        Self::Only {
            accounts: Vec::new(),
        }
    }

    /// `{"mode":"only","accounts":[…]}`.
    pub fn only(accounts: impl IntoIterator<Item = A>) -> Self {
        Self::Only {
            accounts: accounts.into_iter().collect(),
        }
    }

    /// `{"mode":"except","accounts":[…]}`.
    pub fn except(accounts: impl IntoIterator<Item = A>) -> Self {
        Self::Except {
            accounts: accounts.into_iter().collect(),
        }
    }

    /// `"everyone"`, `"only"` or `"except"`.
    pub fn mode(&self) -> &'static str {
        match self {
            Self::Everyone => "everyone",
            Self::Only { .. } => "only",
            Self::Except { .. } => "except",
        }
    }

    /// The listed accounts (empty for `everyone`).
    pub fn accounts(&self) -> &[A] {
        match self {
            Self::Everyone => &[],
            Self::Only { accounts } | Self::Except { accounts } => accounts,
        }
    }

    /// Whether an account passes the rule, given whether it is listed. Does not know about
    /// the owner: the caller checks "is owner" first.
    pub fn allows_by(&self, is_listed: impl Fn(&A) -> bool) -> bool {
        match self {
            Self::Everyone => true,
            Self::Only { accounts } => accounts.iter().any(is_listed),
            Self::Except { accounts } => !accounts.iter().any(is_listed),
        }
    }

    /// Whether `who` passes the rule (by equality). Does not know about the owner.
    pub fn allows(&self, who: &A) -> bool
    where
        A: PartialEq,
    {
        self.allows_by(|a| a == who)
    }

    /// The same rule with each account converted.
    pub fn map<B>(self, f: impl FnMut(A) -> B) -> Rule<B> {
        match self {
            Self::Everyone => Rule::Everyone,
            Self::Only { accounts } => Rule::Only {
                accounts: accounts.into_iter().map(f).collect(),
            },
            Self::Except { accounts } => Rule::Except {
                accounts: accounts.into_iter().map(f).collect(),
            },
        }
    }

    /// The same mode with a replacement account list (e.g. after resolving
    /// [`accounts`](Rule::accounts) asynchronously). `everyone` ignores `accounts`.
    pub fn with_accounts<B>(&self, accounts: Vec<B>) -> Rule<B> {
        match self {
            Self::Everyone => Rule::Everyone,
            Self::Only { .. } => Rule::Only { accounts },
            Self::Except { .. } => Rule::Except { accounts },
        }
    }
}

impl RuleSpec {
    /// Validates an input rule: list size, and every entry a uuid, `c:id` or `si:id`
    /// (normalized to lowercase). The first bad entry is named in the error.
    pub fn parse_accounts(&self) -> Result<Rule<AccountSelector>, ProtoError> {
        validate_rule_size(self)?;
        let accounts = self
            .accounts()
            .iter()
            .map(|a| AccountSelector::parse(a))
            .collect::<Result<Vec<_>, _>>()?;
        Ok(self.with_accounts(accounts))
    }
}

/// CLI syntax: `everyone`, `owner`, `only:si:a,c:b`, `except:si:x`.
///
/// `except` with no accounts prints as `everyone` (it means the same).
impl<A: fmt::Display> fmt::Display for Rule<A> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (prefix, accounts) = match self {
            Self::Everyone => return f.write_str("everyone"),
            Self::Only { accounts } if accounts.is_empty() => return f.write_str("owner"),
            Self::Except { accounts } if accounts.is_empty() => return f.write_str("everyone"),
            Self::Only { accounts } => ("only:", accounts),
            Self::Except { accounts } => ("except:", accounts),
        };
        f.write_str(prefix)?;
        for (i, a) in accounts.iter().enumerate() {
            if i > 0 {
                f.write_str(",")?;
            }
            write!(f, "{a}")?;
        }
        Ok(())
    }
}

const RULE_SYNTAX: &str = "use `everyone`, `owner`, `only:<accounts>` or `except:<accounts>`, where <accounts> is a comma-separated list of uuids, c:<handle> and si:<handle> (e.g. only:si:alice,c:bob)";

/// Parses the CLI rule syntax into a validated, normalized [`RuleSpec`].
///
/// | input | rule |
/// |---|---|
/// | `everyone` | `{"mode":"everyone"}` |
/// | `owner` | `{"mode":"only","accounts":[]}` |
/// | `only:si:a,c:b` | `{"mode":"only","accounts":["si:a","c:b"]}` |
/// | `except:si:x` | `{"mode":"except","accounts":["si:x"]}` |
///
/// Keywords are case-insensitive. The mode ends at the first `:`; the rest is split on `,`
/// (ids themselves contain `:`). Spaces around entries are ignored; empty entries, unknown
/// modes, malformed accounts and lists over [`MAX_RULE_ACCOUNTS`] are errors (`invalid_rule`,
/// `invalid_account`, `too_many_accounts`).
pub fn parse_rule(input: &str) -> Result<RuleSpec, ProtoError> {
    let s = input.trim();
    let invalid = |message: String| ProtoError::invalid(codes::INVALID_RULE, message);
    let (keyword, list) = match s.split_once(':') {
        Some((keyword, list)) => (keyword.trim(), Some(list)),
        None => (s, None),
    };
    let keyword = keyword.to_ascii_lowercase();
    let only = match (keyword.as_str(), list) {
        ("everyone", None) => return Ok(Rule::Everyone),
        ("owner", None) => return Ok(Rule::owner_only()),
        ("everyone" | "owner", Some(_)) => {
            return Err(invalid(format!(
                "`{keyword}` takes no accounts (got {s:?}); {RULE_SYNTAX}"
            )));
        }
        ("only", None) => {
            return Err(invalid(format!(
                "`only` needs accounts, e.g. only:si:alice,c:bob (use `owner` for nobody but the owner); {RULE_SYNTAX}"
            )));
        }
        ("except", None) => {
            return Err(invalid(format!(
                "`except` needs accounts, e.g. except:si:mallory (use `everyone` to exclude nobody); {RULE_SYNTAX}"
            )));
        }
        ("only", Some(_)) => true,
        ("except", Some(_)) => false,
        ("", _) => return Err(invalid(format!("the rule is empty; {RULE_SYNTAX}"))),
        ("c" | "si", Some(_)) => {
            return Err(invalid(format!(
                "{s:?} looks like an account, not a rule; did you mean `only:{s}`? {RULE_SYNTAX}"
            )));
        }
        _ => return Err(invalid(format!("unknown rule {s:?}; {RULE_SYNTAX}"))),
    };
    let list = list.unwrap_or_default();
    if list.trim().is_empty() {
        let fix = if only {
            "use `owner` for nobody but the owner"
        } else {
            "use `everyone` to exclude nobody"
        };
        return Err(invalid(format!(
            "`{keyword}:` lists no accounts; {fix}, or list them, e.g. {keyword}:si:alice,c:bob"
        )));
    }
    let mut accounts = Vec::new();
    for (i, entry) in list.split(',').enumerate() {
        let entry = entry.trim();
        if entry.is_empty() {
            return Err(invalid(format!(
                "account {} in {s:?} is empty (check for a doubled or trailing comma)",
                i + 1
            )));
        }
        accounts.push(AccountSelector::parse(entry)?.to_string());
        if accounts.len() > MAX_RULE_ACCOUNTS {
            return Err(ProtoError::invalid(
                codes::TOO_MANY_ACCOUNTS,
                format!("the rule lists more than {MAX_RULE_ACCOUNTS} accounts"),
            ));
        }
    }
    Ok(if only {
        Rule::Only { accounts }
    } else {
        Rule::Except { accounts }
    })
}

impl FromStr for RuleSpec {
    type Err = ProtoError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        parse_rule(s)
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;
    use uuid::Uuid;

    use super::*;
    use crate::account::AccountKind;

    const U: &str = "550e8400-e29b-41d4-a716-446655440000";

    fn spec(mode: &str, accounts: &[&str]) -> RuleSpec {
        let accounts = accounts.iter().map(|a| a.to_string());
        match mode {
            "only" => Rule::only(accounts),
            "except" => Rule::except(accounts),
            _ => Rule::Everyone,
        }
    }

    #[test]
    fn json_forms() {
        let cases = [
            (RuleSpec::everyone(), json!({"mode": "everyone"})),
            (
                RuleSpec::owner_only(),
                json!({"mode": "only", "accounts": []}),
            ),
            (
                spec("only", &["si:alice", "c:bob", U]),
                json!({"mode": "only", "accounts": ["si:alice", "c:bob", U]}),
            ),
            (
                spec("except", &["si:mallory"]),
                json!({"mode": "except", "accounts": ["si:mallory"]}),
            ),
        ];
        for (rule, value) in cases {
            assert_eq!(serde_json::to_value(&rule).unwrap(), value);
            assert_eq!(serde_json::from_value::<RuleSpec>(value).unwrap(), rule);
        }
    }

    #[test]
    fn json_lenient_and_strict_parts() {
        // missing accounts = empty list
        assert_eq!(
            serde_json::from_value::<RuleSpec>(json!({"mode": "only"})).unwrap(),
            RuleSpec::owner_only()
        );
        // accounts on everyone are ignored
        assert_eq!(
            serde_json::from_value::<RuleSpec>(json!({"mode": "everyone", "accounts": ["x"]}))
                .unwrap(),
            RuleSpec::Everyone
        );
        for bad in [
            json!({"mode": "nobody"}),
            json!({"accounts": []}),
            json!({"mode": "only", "accounts": "si:a"}),
            json!({"mode": "only", "accounts": [1]}),
            json!("everyone"),
        ] {
            assert!(
                serde_json::from_value::<RuleSpec>(bad.clone()).is_err(),
                "{bad}"
            );
        }
    }

    #[test]
    fn output_form_uses_account_refs() {
        let alice = AccountRef {
            uuid: Uuid::parse_str(U).unwrap().into(),
            id: "si:alice".into(),
            kind: AccountKind::Silicon,
        };
        let rule: Rule = Rule::only([alice.clone()]);
        let value = serde_json::to_value(&rule).unwrap();
        assert_eq!(
            value,
            json!({"mode": "only", "accounts": [{"uuid": U, "id": "si:alice", "kind": "silicon"}]})
        );
        assert_eq!(serde_json::from_value::<Rule>(value).unwrap(), rule);
        assert_eq!(rule.to_string(), "only:si:alice");
        // map to the stored form and evaluate
        let stored: Rule<crate::AccountUuid> = rule.map(|a| a.uuid);
        assert!(stored.allows(&alice.uuid));
        assert!(!stored.allows(&Uuid::nil().into()));
    }

    #[test]
    fn allows_semantics() {
        let only = spec("only", &["si:a"]);
        let except = spec("except", &["si:a"]);
        let a = "si:a".to_string();
        let b = "si:b".to_string();
        assert!(RuleSpec::Everyone.allows(&a));
        assert!(only.allows(&a) && !only.allows(&b));
        assert!(!except.allows(&a) && except.allows(&b));
        assert!(!RuleSpec::owner_only().allows(&a));
        assert!(RuleSpec::except(Vec::new()).allows(&a));
        assert!(only.allows_by(|x| x.starts_with("si:")));
    }

    #[test]
    fn with_accounts_and_mode() {
        let r = spec("except", &["si:a", "si:b"]);
        let resolved: Rule<u8> = r.with_accounts(vec![1, 2]);
        assert_eq!(
            resolved,
            Rule::Except {
                accounts: vec![1, 2]
            }
        );
        assert_eq!(r.mode(), "except");
        assert_eq!(RuleSpec::Everyone.with_accounts(vec![1u8]), Rule::Everyone);
        assert!(RuleSpec::Everyone.accounts().is_empty());
    }

    #[test]
    fn parse_cli_syntax() {
        assert_eq!(parse_rule("everyone").unwrap(), RuleSpec::Everyone);
        assert_eq!(parse_rule("  Everyone ").unwrap(), RuleSpec::Everyone);
        assert_eq!(parse_rule("owner").unwrap(), RuleSpec::owner_only());
        assert_eq!(parse_rule("OWNER").unwrap(), RuleSpec::owner_only());
        assert_eq!(
            parse_rule("only:si:a,c:b").unwrap(),
            spec("only", &["si:a", "c:b"])
        );
        assert_eq!(
            parse_rule("only: si:A , C:b ").unwrap(),
            spec("only", &["si:a", "c:b"])
        );
        assert_eq!(
            parse_rule("except:si:mallory").unwrap(),
            spec("except", &["si:mallory"])
        );
        let upper = U.to_ascii_uppercase();
        assert_eq!(
            parse_rule(&format!("only:{upper},si:x")).unwrap(),
            spec("only", &[U, "si:x"])
        );
        assert_eq!(
            "Only:si:a".parse::<RuleSpec>().unwrap(),
            spec("only", &["si:a"])
        );
    }

    #[test]
    fn parse_cli_errors() {
        let cases = [
            ("", codes::INVALID_RULE, "empty"),
            ("   ", codes::INVALID_RULE, "empty"),
            ("nobody", codes::INVALID_RULE, "unknown rule"),
            ("only", codes::INVALID_RULE, "needs accounts"),
            ("except", codes::INVALID_RULE, "needs accounts"),
            ("only:", codes::INVALID_RULE, "use `owner`"),
            ("except: ", codes::INVALID_RULE, "use `everyone`"),
            ("everyone:si:a", codes::INVALID_RULE, "takes no accounts"),
            ("owner:si:a", codes::INVALID_RULE, "takes no accounts"),
            (
                "si:alice",
                codes::INVALID_RULE,
                "did you mean `only:si:alice`",
            ),
            ("only:si:a,,c:b", codes::INVALID_RULE, "account 2"),
            ("only:si:a,", codes::INVALID_RULE, "trailing comma"),
            (
                "only:alice!",
                codes::INVALID_ACCOUNT,
                "did you mean si:alice",
            ),
            (
                "only:si:a b",
                codes::INVALID_ACCOUNT,
                "not a valid account id",
            ),
            ("only=si:a", codes::INVALID_RULE, "unknown rule"),
        ];
        for (input, code, needle) in cases {
            let err = parse_rule(input).unwrap_err();
            assert_eq!(err.code(), code, "{input:?}: {err}");
            assert!(err.to_string().contains(needle), "{input:?}: {err}");
        }
        let many = (0..=MAX_RULE_ACCOUNTS)
            .map(|i| format!("si:a{i}"))
            .collect::<Vec<_>>()
            .join(",");
        let err = parse_rule(&format!("only:{many}")).unwrap_err();
        assert_eq!(err.code(), codes::TOO_MANY_ACCOUNTS);
        let max = (0..MAX_RULE_ACCOUNTS)
            .map(|i| format!("si:a{i}"))
            .collect::<Vec<_>>()
            .join(",");
        assert_eq!(
            parse_rule(&format!("only:{max}")).unwrap().accounts().len(),
            MAX_RULE_ACCOUNTS
        );
    }

    #[test]
    fn format_round_trips() {
        for text in [
            "everyone",
            "owner",
            "only:si:a,c:b",
            "except:si:mallory",
            &format!("only:{U}"),
        ] {
            let rule = parse_rule(text).unwrap();
            assert_eq!(rule.to_string(), text);
            assert_eq!(parse_rule(&rule.to_string()).unwrap(), rule);
        }
        assert_eq!(RuleSpec::except(Vec::new()).to_string(), "everyone");
    }

    #[test]
    fn parse_accounts_validates_json_input() {
        let ok = spec("only", &["SI:Alice", U]).parse_accounts().unwrap();
        assert_eq!(
            ok,
            Rule::Only {
                accounts: vec![
                    AccountSelector::Id("si:alice".into()),
                    AccountSelector::Uuid(Uuid::parse_str(U).unwrap().into())
                ]
            }
        );
        let err = spec("except", &["si:ok", "nope!"])
            .parse_accounts()
            .unwrap_err();
        assert_eq!(err.code(), codes::INVALID_ACCOUNT);
        assert!(err.to_string().contains("\"nope!\""), "{err}");
        let too_many = RuleSpec::only((0..=MAX_RULE_ACCOUNTS).map(|i| format!("si:a{i}")));
        assert_eq!(
            too_many.parse_accounts().unwrap_err().code(),
            codes::TOO_MANY_ACCOUNTS
        );
        assert_eq!(RuleSpec::Everyone.parse_accounts().unwrap(), Rule::Everyone);
    }
}
