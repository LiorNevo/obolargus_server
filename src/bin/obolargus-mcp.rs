//! `obolargus-mcp` binary entry point.
//!
//! Loads environment configuration (fail-fast per `data-model.md`
//! `MCP Service Configuration` validation matrix), binds the loopback
//! listener, and serves the MCP/health/status router until SIGINT. The
//! supervisor uses `--check-config` to preflight a candidate build before
//! swapping it in, and `--print-version` to identify binaries.

#![forbid(unsafe_code)]

use std::net::SocketAddr;
use std::time::Duration;

use dotenvy::dotenv;
use obolargus_server::mcp::state::McpState;

fn main() {
    let args: Vec<String> = std::env::args().collect();
    if args.iter().any(|arg| arg == "--check-config") {
        match McpState::validate_env() {
            Ok((_, _, actor_email)) => {
                println!("configuration ok (actor: {actor_email})");
            }
            Err(error) => {
                eprintln!("{error}");
                std::process::exit(1);
            }
        }
        return;
    }
    if args.iter().any(|arg| arg == "--print-version") {
        println!(
            "{} {}",
            env!("CARGO_PKG_VERSION"),
            obolargus_server::mcp::service::build_id()
        );
        return;
    }
    if let Err(error) = run() {
        eprintln!("{error}");
        std::process::exit(1);
    }
}

/// Validates config, initializes tracing, and serves until shutdown.
fn run() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    dotenv().ok();
    let (config, _, _) = McpState::validate_env().map_err(|error| error.to_string())?;
    tracing_subscriber::fmt()
        .with_env_filter(config.rust_log.clone())
        .init();
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?
        .block_on(serve())
}

async fn serve() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let state = McpState::from_env()
        .await
        .map_err(|error| error.to_string())?;
    let addr = SocketAddr::new(
        state.mcp.bind_ip().map_err(|e| e.to_string())?,
        state.mcp.port,
    );
    let listener = tokio::net::TcpListener::bind(addr).await?;
    tracing::info!(%addr, build_id = %obolargus_server::mcp::service::build_id(), "obolargus-mcp listening");
    axum::serve(listener, obolargus_server::mcp::service::router(state))
        .with_graceful_shutdown(shutdown_signal())
        .await?;
    Ok(())
}

async fn shutdown_signal() {
    #[cfg(unix)]
    {
        // The supervisor stops the service with SIGTERM during reload swaps;
        // handle it like Ctrl-C so in-flight requests can drain.
        let mut terminate =
            match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
                Ok(signal) => signal,
                Err(error) => {
                    tracing::warn!(%error, "could not install SIGTERM handler");
                    let _ = tokio::signal::ctrl_c().await;
                    return;
                }
            };
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = terminate.recv() => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
    // Give in-flight MCP requests a bounded window to finish before the
    // listener drops (reload swaps rely on graceful drain).
    tokio::time::sleep(Duration::from_millis(50)).await;
}
