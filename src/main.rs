//! Entry point. Parses CLI arguments, optionally daemonizes, initialises
//! logging, then dispatches to subcommand handlers or the sync daemon.

mod cli;
mod commands;
mod control;
mod daemon;
mod delta;
mod endpoints;
mod entries;
mod fanout;
mod group;
mod groupkey;
mod identity;
mod ignore;
mod live;
mod logging;
mod message;
mod protocol;
mod rpc;
mod scan;
mod state;
mod sync;
mod transport;
mod tree;
mod ui;
mod watcher;

use crate::cli::{Cli, Command};
use crate::commands::{
    KEY_FILE, create_invite, daemonize, dump_state_cmd, join_group, peers_cmd, remove_peer_cmd,
    status_cmd,
};
use crate::daemon::{RunMode, run_sync};
use clap::Parser;
use std::fs;
use std::io;
use std::sync::Arc;

fn main() {
    let cli = Cli::parse();

    if cli.output_only() {
        restore_default_sigpipe();
    }

    if let Some(log_path) = cli.daemon_log_path() {
        if let Err(err) = daemonize() {
            eprintln!("daemonize failed: {err}");
            std::process::exit(1);
        }
        if let Err(err) = logging::init_file_logging(log_path) {
            eprintln!("log init failed: {err}");
            std::process::exit(1);
        }
    } else {
        let default_filter = if cli.status_mode() { "warn" } else { "info" };
        tracing_subscriber::fmt()
            .with_env_filter(
                tracing_subscriber::EnvFilter::try_from_default_env()
                    .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new(default_filter)),
            )
            .with_level(true)
            .with_target(false)
            .init();
    }

    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("failed to build tokio runtime");

    if let Err(err) = rt.block_on(run(cli)) {
        tracing::error!("{err}");
        std::process::exit(1);
    }
}

/// Rust ignores SIGPIPE, so printing into a closed pipe (`lilswarmsync status |
/// head -1`) makes `println!` panic. Commands that only print restore the
/// default action and exit quietly instead. The daemon must keep ignoring
/// SIGPIPE, or a peer closing a TCP connection would kill it.
fn restore_default_sigpipe() {
    #[cfg(unix)]
    unsafe {
        libc::signal(libc::SIGPIPE, libc::SIG_DFL);
    }
}

async fn run(cli: Cli) -> io::Result<()> {
    match cli.command {
        Command::Invite {
            folder,
            expire_secs,
            endpoint,
        } => {
            fs::create_dir_all(&folder)?;
            let state_dir = folder.join(".lil");
            fs::create_dir_all(&state_dir)?;
            return create_invite(&state_dir, expire_secs, &endpoint);
        }
        Command::Remove { folder, target } => {
            fs::create_dir_all(&folder)?;
            let state_dir = folder.join(".lil");
            fs::create_dir_all(&state_dir)?;
            return remove_peer_cmd(&state_dir, &target);
        }
        Command::Peers { folder } => {
            return peers_cmd(&folder);
        }
        Command::Status { folder } => {
            return status_cmd(&folder);
        }
        Command::Stop { folder } => return control::stop(&folder).await,
        Command::DumpState { folder, prefix } => {
            return dump_state_cmd(&folder, prefix.as_deref());
        }
        Command::SetWriter {
            folder,
            writer_id,
            checkpoint,
        } => {
            return control_cmd(
                &folder,
                &control::ControlRequest::SetWriter {
                    writer_id: writer_id.to_string(),
                    checkpoint,
                },
            )
            .await;
        }
        Command::Flush {
            folder,
            peers,
            timeout_secs,
        } => {
            let request = control::ControlRequest::Flush {
                min_peers: peers,
                timeout_ms: timeout_secs.saturating_mul(1000),
            };
            return control_cmd(&folder, &request).await;
        }
        Command::Wait {
            folder,
            peers,
            checkpoint,
            timeout_secs,
        } => {
            let timeout_ms = timeout_secs.saturating_mul(1000);
            let request = match checkpoint {
                Some(checkpoint) => control::ControlRequest::WaitCheckpoint {
                    checkpoint,
                    min_peers: peers,
                    timeout_ms,
                },
                None => control::ControlRequest::Wait {
                    min_peers: peers,
                    timeout_ms,
                },
            };
            return control_cmd(&folder, &request).await;
        }
        Command::Keygen => {
            println!("{}", groupkey::generate()?);
            return Ok(());
        }
        Command::Rescan { folder } => {
            return control_cmd(&folder, &control::ControlRequest::Rescan).await;
        }
        Command::Ping {
            folder,
            timeout_secs,
        } => {
            let limit = std::time::Duration::from_secs(timeout_secs);
            let response = tokio::time::timeout(
                limit,
                control::request(&folder, &control::ControlRequest::Ping),
            )
            .await
            .map_err(|_| {
                io::Error::new(
                    io::ErrorKind::TimedOut,
                    format!("daemon did not answer within {timeout_secs}s"),
                )
            })??;
            if response["ok"] != serde_json::Value::Bool(true) {
                return Err(io::Error::other(format!("daemon answered {response}")));
            }
            println!("ok");
            return Ok(());
        }
        Command::Join {
            folder,
            ticket,
            name,
            exit,
            status,
            port,
            sync,
        } => {
            fs::create_dir_all(&folder)?;
            let state_dir = folder.join(".lil");
            fs::create_dir_all(&state_dir)?;
            let identity = Arc::new(crate::identity::Identity::load_or_create(
                &state_dir.join(KEY_FILE),
            )?);
            let address_book = endpoints::new_address_book();
            join_group(Arc::clone(&identity), address_book, &state_dir, &ticket).await?;
            if exit {
                return Ok(());
            }
            run_sync(
                folder,
                name,
                false,
                500,
                10,
                RunMode::Foreground { status },
                port,
                sync,
            )
            .await?;
        }
        Command::Start {
            folder,
            name,
            poll,
            interval_ms,
            announce_interval_secs,
            port,
            sync,
        } => {
            run_sync(
                folder,
                name,
                poll,
                interval_ms,
                announce_interval_secs,
                RunMode::Background,
                port,
                sync,
            )
            .await?
        }
        Command::Watch {
            folder,
            name,
            poll,
            interval_ms,
            announce_interval_secs,
            status,
            port,
            sync,
        } => {
            run_sync(
                folder,
                name,
                poll,
                interval_ms,
                announce_interval_secs,
                RunMode::Foreground { status },
                port,
                sync,
            )
            .await?
        }
    }
    Ok(())
}

/// Send one control request to the running daemon, print the JSON answer,
/// and exit non-zero when it reports failure (so scripts can gate on it).
async fn control_cmd(
    folder: &std::path::Path,
    request: &control::ControlRequest,
) -> io::Result<()> {
    let response = control::request(folder, request).await?;
    println!(
        "{}",
        serde_json::to_string_pretty(&response).map_err(io::Error::other)?
    );
    if response["ok"] != serde_json::Value::Bool(true) {
        std::process::exit(1);
    }
    Ok(())
}
