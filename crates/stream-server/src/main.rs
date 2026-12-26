//! `stream-server`: runs the Silicon Stream relay until SIGINT or SIGTERM (`serve`, also
//! without a command), prepares its tables (`migrate`) or fills them (`move-data`).

use std::process::ExitCode;
use std::time::Duration;

use silicon_stream_server::cli::Command;
use silicon_stream_server::{Config, db, move_data};
use tracing_subscriber::EnvFilter;

fn main() -> ExitCode {
    let command = Command::parse(std::env::args_os()).unwrap_or_else(|e| e.exit());
    // Built by hand (not #[tokio::main]) so the worker count is ours: the CPUs, at most 2,
    // unless STREAM_WORKER_THREADS says otherwise. TOKIO_WORKER_THREADS is not consulted.
    let workers = match &command {
        Command::Serve(config) => config.runtime_workers().max(1),
        Command::Migrate(_) | Command::MoveData { .. } => 1,
    };
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(workers)
        .enable_all()
        .build();
    match runtime {
        Ok(runtime) => {
            let code = runtime.block_on(execute(command));
            // Not longer than that for a name that is still being looked up.
            runtime.shutdown_timeout(Duration::from_secs(1));
            code
        }
        Err(e) => {
            eprintln!("stream-server: cannot start the async runtime: {e}");
            ExitCode::FAILURE
        }
    }
}

async fn execute(command: Command) -> ExitCode {
    let filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new("info,tower_http=warn,quinn=warn"));
    // Logs go to stderr: text for a person at a terminal, else one JSON object per line.
    let logs = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr);
    if std::io::IsTerminal::is_terminal(&std::io::stderr()) {
        logs.init();
    } else {
        logs.json().init();
    }
    match run(command).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            tracing::error!(error = %format!("{e:#}"), "stream-server failed");
            eprintln!("stream-server: {e:#}");
            ExitCode::FAILURE
        }
    }
}

async fn run(command: Command) -> anyhow::Result<()> {
    match command {
        Command::Serve(config) => serve(*config).await,
        Command::Migrate(database) => {
            let pool = db::connect(&database.database_url, 1).await?;
            db::migrate(&pool).await?;
            tracing::info!("the database is up to date");
            Ok(())
        }
        Command::MoveData {
            database,
            from,
            remove_missing,
        } => {
            let pool = db::connect(&database.database_url, 1).await?;
            anyhow::ensure!(
                db::migrated(&pool).await?,
                "the tables are not there yet: run `stream-server migrate` first"
            );
            move_data::run(&pool, &from, remove_missing).await
        }
    }
}

async fn serve(config: Config) -> anyhow::Result<()> {
    tracing::info!(workers = config.runtime_workers(), "async runtime started");
    let server = silicon_stream_server::start(config).await?;
    stopped().await;
    tokio::select! {
        () = server.shutdown() => {}
        // A person who does not want to wait until running streams are over.
        () = stopped() => tracing::warn!("told to stop a second time: stopping at once"),
    }
    Ok(())
}

/// Resolves on SIGINT (Ctrl-C) or SIGTERM.
async fn stopped() {
    let interrupt = tokio::signal::ctrl_c();
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        match signal(SignalKind::terminate()) {
            Ok(mut terminate) => {
                tokio::select! {
                    _ = interrupt => {}
                    _ = terminate.recv() => {}
                }
            }
            Err(e) => {
                tracing::warn!(error = %e, "cannot listen for SIGTERM; stopping on Ctrl-C only");
                let _ = interrupt.await;
            }
        }
    }
    #[cfg(not(unix))]
    {
        let _ = interrupt.await;
    }
}
