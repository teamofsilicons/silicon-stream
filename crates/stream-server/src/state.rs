//! `STREAM_STATE_FILE`: a JSON snapshot of every room's configuration (never live state,
//! never stream data), written atomically (temp file + rename, mode 0600) after every
//! change and loaded at start.

use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::Context;
use serde::{Deserialize, Serialize};
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

use crate::rooms::{Registry, RoomConfig};

const FORMAT_VERSION: u32 = 1;

#[derive(Serialize, Deserialize)]
struct StateFile {
    version: u32,
    rooms: Vec<RoomConfig>,
}

/// Reads the state file; a missing file is an empty state.
pub fn load(path: &Path) -> anyhow::Result<Vec<RoomConfig>> {
    let data = match fs::read(path) {
        Ok(data) => data,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => {
            return Err(e).with_context(|| format!("reading the state file {}", path.display()));
        }
    };
    let state: StateFile = serde_json::from_slice(&data).with_context(|| {
        format!(
            "the state file {} is not valid; fix or remove it",
            path.display()
        )
    })?;
    if state.version != FORMAT_VERSION {
        anyhow::bail!(
            "the state file {} has format version {}, this server reads {FORMAT_VERSION}",
            path.display(),
            state.version
        );
    }
    Ok(state.rooms)
}

/// Writes `data` to `path` atomically, readable by the owner only.
pub fn write_atomic(path: &Path, data: &[u8]) -> io::Result<()> {
    let dir = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let name = path
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_else(|| "state".to_owned());
    let tmp = dir.join(format!(".{name}.tmp-{}", std::process::id()));
    let mut options = OpenOptions::new();
    options.write(true).create(true).truncate(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let result = (|| {
        let mut file = options.open(&tmp)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            file.set_permissions(fs::Permissions::from_mode(0o600))?;
        }
        file.write_all(data)?;
        file.sync_all()?;
        drop(file);
        fs::rename(&tmp, path)
    })();
    if result.is_err() {
        let _ = fs::remove_file(&tmp);
    }
    result?;
    // Make the rename durable (best effort; not every platform can open directories).
    if let Ok(dir) = File::open(dir) {
        let _ = dir.sync_all();
    }
    Ok(())
}

/// Writes the state file in the background whenever asked; requests made while a write is
/// running coalesce into one more write.
pub struct Saver {
    path: Option<PathBuf>,
    rooms: Arc<Registry>,
    wake: Notify,
    writing: tokio::sync::Mutex<()>,
}

impl Saver {
    /// A saver for `path` (`None`: rooms are not persisted).
    pub fn new(path: Option<PathBuf>, rooms: Arc<Registry>) -> Self {
        Self {
            path,
            rooms,
            wake: Notify::new(),
            writing: tokio::sync::Mutex::new(()),
        }
    }

    /// Asks for a snapshot after a change.
    pub fn request(&self) {
        if self.path.is_some() {
            self.wake.notify_one();
        }
    }

    /// Writes snapshots on request until shutdown.
    pub async fn run(self: Arc<Self>, shutdown: CancellationToken) {
        if self.path.is_none() {
            return;
        }
        loop {
            tokio::select! {
                () = self.wake.notified() => {}
                () = shutdown.cancelled() => return,
            }
            if let Err(e) = self.flush().await {
                tracing::error!(error = %format!("{e:#}"), "writing the state file failed");
            }
        }
    }

    /// Writes a snapshot now.
    pub async fn flush(&self) -> anyhow::Result<()> {
        let Some(path) = self.path.clone() else {
            return Ok(());
        };
        let _one_writer = self.writing.lock().await;
        let state = StateFile {
            version: FORMAT_VERSION,
            rooms: self.rooms.configs(),
        };
        let data = serde_json::to_vec_pretty(&state)?;
        let shown = path.display().to_string();
        tokio::task::spawn_blocking(move || write_atomic(&path, &data))
            .await
            .context("the state writer task failed")?
            .with_context(|| format!("writing {shown}"))?;
        tracing::debug!(rooms = state.rooms.len(), path = %shown, "state file written");
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn atomic_write_is_private_and_replaces() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state.json");
        assert!(load(&path).unwrap().is_empty());
        write_atomic(&path, br#"{"version":1,"rooms":[]}"#).unwrap();
        write_atomic(&path, br#"{"version":1,"rooms":[]}"#).unwrap();
        assert!(load(&path).unwrap().is_empty());
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = fs::metadata(&path).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o600);
        }
        let leftovers = fs::read_dir(dir.path()).unwrap().count();
        assert_eq!(leftovers, 1, "no temp files left behind");
        fs::write(&path, b"{nope").unwrap();
        assert!(load(&path).is_err());
        fs::write(&path, br#"{"version":9,"rooms":[]}"#).unwrap();
        assert!(load(&path).is_err());
    }
}
