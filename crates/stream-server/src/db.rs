//! Postgres: the address, the connections and the migrations (`migrations/`).
//!
//! Migrations run once before an update, with `stream-server migrate`. `serve` only checks that
//! they ran: with several copies starting at once, none of them may change the tables.

use std::fmt;
use std::str::FromStr;
use std::time::Duration;

use anyhow::Context;
use sqlx::migrate::Migrator;
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use sqlx::{Connection, PgPool};

/// How long a request waits for a free connection (and a connection for Postgres to answer)
/// before it is told to try again.
pub const ACQUIRE_TIMEOUT: Duration = Duration::from_secs(3);

/// The migrations this program was built with.
static MIGRATIONS: Migrator = sqlx::migrate!("../../migrations");

/// `DATABASE_URL`. It holds a password, so `Debug` never shows it.
#[derive(Clone, PartialEq, Eq)]
pub struct DatabaseUrl(String);

impl DatabaseUrl {
    /// Wraps an address such as `postgres://user:password@host/database`.
    pub fn new(url: impl Into<String>) -> Self {
        Self(url.into())
    }

    /// What sqlx connects with. The error never repeats the address.
    pub fn options(&self) -> anyhow::Result<PgConnectOptions> {
        PgConnectOptions::from_str(self.0.trim())
            .map(|options| options.application_name("silicon-stream"))
            .map_err(|_| anyhow::anyhow!("DATABASE_URL is not a valid Postgres address"))
    }
}

impl fmt::Debug for DatabaseUrl {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("DatabaseUrl(<redacted>)")
    }
}

impl FromStr for DatabaseUrl {
    type Err = std::convert::Infallible;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Ok(Self(s.trim().to_owned()))
    }
}

/// Opens at most `max` connections, the first one now.
pub async fn connect(url: &DatabaseUrl, max: u32) -> anyhow::Result<PgPool> {
    PgPoolOptions::new()
        .max_connections(max.max(1))
        .acquire_timeout(ACQUIRE_TIMEOUT)
        .after_release(|connection, _| {
            // A question that was given up leaves the connection in use until its answer came.
            // Without this limit, a connection that broke without a word would keep its place
            // in the pool for many minutes.
            Box::pin(async move {
                tokio::time::timeout(ACQUIRE_TIMEOUT, connection.ping())
                    .await
                    .unwrap_or(Err(sqlx::Error::PoolTimedOut))
                    .map(|()| true)
            })
        })
        .connect_with(url.options()?)
        .await
        .context("connecting to Postgres (DATABASE_URL)")
}

/// `stream-server migrate`: brings the tables up to this version. Running it again changes
/// nothing. Newer migrations that this version does not know stay as they are.
pub async fn migrate(pool: &PgPool) -> anyhow::Result<()> {
    let migrations = Migrator {
        migrations: MIGRATIONS.migrations.clone(),
        ignore_missing: true,
        ..Migrator::DEFAULT
    };
    migrations
        .run(pool)
        .await
        .context("running the database migrations")
}

/// Whether every migration this version needs has run. Newer ones are fine: during an update
/// the old and the new version run side by side.
pub async fn migrated(pool: &PgPool) -> anyhow::Result<bool> {
    let table: Option<String> = sqlx::query_scalar("SELECT to_regclass('_sqlx_migrations')::text")
        .fetch_one(pool)
        .await
        .context("asking Postgres for the migrations")?;
    if table.is_none() {
        return Ok(false);
    }
    let done: Vec<(i64, Vec<u8>)> =
        sqlx::query_as("SELECT version, checksum FROM _sqlx_migrations WHERE success")
            .fetch_all(pool)
            .await
            .context("asking Postgres for the migrations")?;
    Ok(MIGRATIONS.iter().all(|needed| {
        done.iter()
            .any(|(version, sum)| *version == needed.version && sum[..] == needed.checksum[..])
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_address_says_how_to_check_the_certificate() {
        let url = "postgres://stream:x@db.example/stream?sslmode=verify-full&sslrootcert=/certificates/rds.pem";
        let options = DatabaseUrl::new(url).options().unwrap();
        assert!(matches!(
            options.get_ssl_mode(),
            sqlx::postgres::PgSslMode::VerifyFull
        ));
        let read = sqlx::ConnectOptions::to_url_lossy(&options).to_string();
        let read = read.replace("%2F", "/");
        assert!(read.contains("sslrootcert=/certificates/rds.pem"), "{read}");
        assert_eq!(options.get_application_name(), Some("silicon-stream"));
    }

    #[test]
    fn the_address_never_shows() {
        let url = DatabaseUrl::new("postgres://someone:hidden@db.example/stream");
        assert!(!format!("{url:?}").contains("hidden"));
        url.options().unwrap();
        let bad = DatabaseUrl::new("postgres://someone:hidden@db.example:port/stream");
        assert!(!format!("{:#}", bad.options().unwrap_err()).contains("hidden"));
    }
}
