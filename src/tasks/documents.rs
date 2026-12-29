//! Background document indexing workers and upgrade migration startup.

use std::time::Duration;

use obolargus_core::documents::index::reconcile_sources;
use obolargus_core::documents::jobs::run_worker_loop;
use obolargus_core::documents::migration::{
    ensure_upgrade_migration, refresh_runs, scan_upgrade_migration,
};
use tokio::sync::watch;

use crate::AppState;
use crate::document_providers::document_runtime;

/// Start configured document workers, upgrade migration, and reconciliation.
pub async fn run(state: AppState, shutdown: watch::Receiver<bool>) {
    let Some(pool) = state.pool.clone() else {
        return;
    };
    let runtime = document_runtime(&state.config);
    if !runtime.config.is_configured() {
        tracing::info!("document index is not configured; workers and migration disabled");
        return;
    }
    if let Err(error) = reconcile_sources(&pool).await {
        tracing::warn!(%error, "document index startup reconciliation failed");
    }
    match ensure_upgrade_migration(&pool).await {
        Ok(Some(run_id)) => {
            let scan_pool = pool.clone();
            tokio::spawn(async move {
                if let Err(error) = scan_upgrade_migration(&scan_pool, run_id).await {
                    tracing::error!(%error, "document upgrade migration scan failed");
                }
                if let Err(error) = refresh_runs(&scan_pool).await {
                    tracing::warn!(%error, "document migration progress refresh failed");
                }
            });
        }
        Ok(None) => {}
        Err(error) => tracing::warn!(%error, "could not initialize document upgrade migration"),
    }
    let workers = state.config.document_index_workers.clamp(1, 16);
    let mut handles = Vec::new();
    for _ in 0..workers {
        let worker_pool = pool.clone();
        let worker_runtime = runtime.clone();
        let worker_shutdown = shutdown.clone();
        handles.push(tokio::spawn(async move {
            run_worker_loop(worker_pool, worker_runtime, worker_shutdown).await;
        }));
    }
    let maintenance_pool = pool.clone();
    let mut maintenance_shutdown = shutdown.clone();
    let mut ticker = tokio::time::interval(Duration::from_secs(30));
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            changed = maintenance_shutdown.changed() => {
                if changed.is_err() || *maintenance_shutdown.borrow() {
                    break;
                }
            }
            _ = ticker.tick() => {
                if let Err(error) = reconcile_sources(&maintenance_pool).await {
                    tracing::warn!(%error, "document reconciliation failed");
                }
                if let Err(error) = refresh_runs(&maintenance_pool).await {
                    tracing::warn!(%error, "document migration refresh failed");
                }
            }
        }
    }
    for handle in handles {
        let _ = handle.await;
    }
}
