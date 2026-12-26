//! Saved settings: `config.json` next to the sign-in, written by `silicon-stream config`.
//!
//! An address comes from its flag, else the environment, else here, else the default in
//! `silicon_stream::proto::endpoints`. The sign-in never decides it: a sign-in is only used
//! at the addresses it was made with.

use clap::{Subcommand, ValueEnum};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};

use crate::ctx::{Ctx, check_url, clean, session_matches};
use crate::error::CliResult;

/// What `config.json` holds.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default, rename_all = "kebab-case")]
pub struct Settings {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stream_backend_url: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub accounts_backend_url: Option<String>,
    /// Settings of another version, kept as they are.
    #[serde(flatten)]
    pub other: Map<String, Value>,
}

/// A setting's name, as in `config set NAME`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum Name {
    /// The Silicon Stream service
    StreamBackendUrl,
    /// The Silicon Accounts service
    AccountsBackendUrl,
}

impl Name {
    fn as_str(self) -> &'static str {
        match self {
            Self::StreamBackendUrl => "stream-backend-url",
            Self::AccountsBackendUrl => "accounts-backend-url",
        }
    }

    fn slot(self, settings: &mut Settings) -> &mut Option<String> {
        match self {
            Self::StreamBackendUrl => &mut settings.stream_backend_url,
            Self::AccountsBackendUrl => &mut settings.accounts_backend_url,
        }
    }
}

#[derive(Subcommand)]
pub enum ConfigCmd {
    /// Show the addresses in use and where each one comes from
    Show,
    /// Save an address for every later command
    Set {
        name: Name,
        /// https://…, or http:// only for this machine
        url: String,
    },
    /// Forget a saved address
    Unset { name: Name },
}

pub fn run(ctx: &Ctx, command: ConfigCmd) -> CliResult<()> {
    match command {
        ConfigCmd::Show => {
            let row = |url: &str, source: &str| json!({"value": url, "source": source});
            let value = json!({
                "stream-backend-url": row(&ctx.api_url, ctx.api_url_source),
                "accounts-backend-url": row(&ctx.accounts_url, ctx.accounts_url_source),
                "file": ctx.store.settings_path().display().to_string(),
            });
            ctx.emit(&value, || {
                format!(
                    "stream-backend-url    {} ({})\naccounts-backend-url  {} ({})\nsaved in              {}",
                    ctx.api_url,
                    ctx.api_url_source,
                    ctx.accounts_url,
                    ctx.accounts_url_source,
                    ctx.store.settings_path().display()
                )
            });
            Ok(())
        }
        ConfigCmd::Set { name, url } => {
            let url = clean(Some(url)).unwrap_or_default();
            check_url(name.as_str(), &url)?;
            change(ctx, name, Some(url))
        }
        ConfigCmd::Unset { name } => change(ctx, name, None),
    }
}

fn change(ctx: &Ctx, name: Name, url: Option<String>) -> CliResult<()> {
    let mut settings = ctx.store.settings()?;
    *name.slot(&mut settings) = url.clone();
    ctx.store.save_settings(&settings)?;
    ctx.emit(
        &json!({"name": name.as_str(), "value": url}),
        || match &url {
            Some(url) => format!("Saved {} {url}.", name.as_str()),
            None => format!("Forgot the saved {}.", name.as_str()),
        },
    );
    // Said now rather than at the next command: a sign-in is not taken along.
    let next = crate::ctx::Addresses::pick(None, None, &settings);
    if let Ok(Some(s)) = ctx.store.load()
        && !session_matches(&s, &next.stream, &next.accounts)
    {
        ctx.note(format!(
            "Your sign-in as {} was made at {} (Silicon Accounts {}), so it is not used with the saved addresses. Sign in there with silicon-stream login --force.",
            s.account.id, s.api_url, s.accounts_url
        ));
    }
    Ok(())
}
