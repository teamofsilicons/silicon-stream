//! `stream-server move-data --from PATH`: copies the rooms of the old state file into Postgres.

use std::path::Path;

use sqlx::PgPool;

/// Copies every room of the state file at `from` into Postgres, or nothing at all.
/// `remove_missing`: a room that an earlier run moved and that is no longer in the file goes.
pub async fn run(_pool: &PgPool, _from: &Path, _remove_missing: bool) -> anyhow::Result<()> {
    anyhow::bail!("move-data is not written yet")
}
