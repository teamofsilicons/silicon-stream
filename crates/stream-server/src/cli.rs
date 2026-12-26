//! The commands of `stream-server`: `serve` (also when no command is given), `migrate` and
//! `move-data`.

use std::ffi::OsString;
use std::path::PathBuf;

use clap::{Args, Parser, Subcommand};

use crate::config::Config;
use crate::db::DatabaseUrl;

/// `stream-server`'s command line.
#[derive(Debug, Parser)]
#[command(
    name = "stream-server",
    version,
    about = "Silicon Stream relay server: QUIC, WebSocket and HTTP (see docs/DESIGN.md)",
    after_help = "Without a command it serves: `stream-server --dev` is `stream-server serve --dev`."
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

/// What to do.
#[derive(Debug, Subcommand)]
pub enum Command {
    /// Run the server until SIGINT or SIGTERM.
    Serve(Box<Config>),
    /// Bring the tables in Postgres up to this version, then exit. Run it once before an update.
    Migrate(Database),
    /// Copy the rooms of an old STREAM_STATE_FILE into Postgres, then exit.
    MoveData {
        /// Where to.
        #[command(flatten)]
        database: Database,
        /// The state file. It is only read.
        #[arg(long)]
        from: PathBuf,
        /// Also remove the rooms an earlier run copied that are no longer in the file.
        #[arg(long)]
        remove_missing: bool,
    },
}

/// Which database a command works on.
#[derive(Debug, Args)]
pub struct Database {
    /// Postgres, as postgres://user:password@host/database.
    #[arg(long, env = "DATABASE_URL", hide_env_values = true)]
    pub database_url: DatabaseUrl,
}

impl Command {
    /// Reads a command line (the program's name first). Flags without a command are for `serve`.
    pub fn parse(args: impl IntoIterator<Item = OsString>) -> Result<Self, clap::Error> {
        let mut args: Vec<OsString> = args.into_iter().collect();
        let serve = match args.get(1) {
            None => true,
            Some(first) => {
                let first = first.to_string_lossy();
                first.starts_with('-') && !matches!(&*first, "-h" | "--help" | "-V" | "--version")
            }
        };
        if serve {
            args.insert(args.len().min(1), "serve".into());
        }
        Cli::try_parse_from(args).map(|cli| cli.command)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(args: &[&str]) -> Result<Command, clap::Error> {
        Command::parse(args.iter().map(OsString::from))
    }

    #[test]
    fn serve_is_the_command_when_none_is_named() {
        for args in [
            &["stream-server", "--dev"][..],
            &["stream-server", "serve", "--dev"],
        ] {
            assert!(
                matches!(parse(args), Ok(Command::Serve(c)) if c.dev),
                "{args:?}"
            );
        }
        assert!(matches!(parse(&["stream-server"]), Ok(Command::Serve(c)) if !c.dev));
        assert!(parse(&["stream-server", "nonsense"]).is_err());
        let help = parse(&["stream-server", "--help"]).unwrap_err().to_string();
        assert!(
            help.contains("migrate") && help.contains("move-data"),
            "{help}"
        );
    }

    #[test]
    fn the_other_commands_name_their_database() {
        let url = "postgres://someone:hidden@db.example/stream";
        assert!(matches!(
            parse(&["stream-server", "migrate", "--database-url", url]),
            Ok(Command::Migrate(_))
        ));
        let moved = parse(&[
            "stream-server",
            "move-data",
            "--from",
            "/old/rooms.json",
            "--database-url",
            url,
        ])
        .unwrap();
        assert!(!format!("{moved:?}").contains("hidden"));
        assert!(matches!(
            moved,
            Command::MoveData { from, remove_missing: false, .. } if from.ends_with("rooms.json")
        ));
    }
}
