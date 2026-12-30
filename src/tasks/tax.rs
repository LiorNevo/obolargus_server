//! Background tax archive ingestion/OCR worker.

use std::sync::Arc;
use std::time::Duration;

use obolargus_core::tax::intake::{TaxRuntime, process_next_ingest_job};
use obolargus_core::tax::ocr::engine_from_models_dir;
use tokio::sync::watch;

use crate::AppState;
use crate::config::AppConfig;
use crate::imports_state::ImportRuntime;

/// Build the tax runtime from application config.
pub fn runtime_from_config(config: &AppConfig) -> TaxRuntime {
    let import = ImportRuntime::from_config(config);
    let dir = config.tax_ocr_models_dir.trim();
    TaxRuntime {
        storage: import.storage,
        ocr: engine_from_models_dir(if dir.is_empty() { None } else { Some(dir) }),
    }
}

/// Process at most one queued tax ingest job (testable helper).
pub async fn process_pending_once(state: &AppState) -> Result<bool, String> {
    let Some(pool) = state.pool.as_ref() else {
        return Ok(false);
    };
    let runtime = runtime_from_config(&state.config);
    match process_next_ingest_job(pool, &runtime).await {
        Ok(Some(_)) => Ok(true),
        Ok(None) => Ok(false),
        Err(error) => Err(error.user_message()),
    }
}

/// Run bounded tax ingest workers until shutdown.
pub async fn run(state: AppState, shutdown: watch::Receiver<bool>) {
    let Some(pool) = state.pool.clone() else {
        return;
    };
    let workers = state.config.tax_ingest_workers.clamp(1, 16);
    let runtime = Arc::new(runtime_from_config(&state.config));
    let mut handles = Vec::new();
    for _ in 0..workers {
        let worker_pool = pool.clone();
        let worker_runtime = runtime.clone();
        let mut worker_shutdown = shutdown.clone();
        handles.push(tokio::spawn(async move {
            let mut ticker = tokio::time::interval(Duration::from_secs(5));
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                if *worker_shutdown.borrow() {
                    break;
                }
                match process_next_ingest_job(&worker_pool, &worker_runtime).await {
                    Ok(Some(job)) => {
                        tracing::info!(job_id = %job.id, status = %job.status, "tax ingest job processed");
                    }
                    Ok(None) => {}
                    Err(error) => tracing::warn!(%error, "tax ingest worker pass failed"),
                }
                tokio::select! {
                    changed = worker_shutdown.changed() => {
                        if changed.is_err() || *worker_shutdown.borrow() {
                            break;
                        }
                    }
                    _ = ticker.tick() => {}
                }
            }
        }));
    }
    for handle in handles {
        let _ = handle.await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::AppState;

    #[tokio::test]
    async fn reports_database_errors_and_exits_worker_on_early_shutdown() {
        let pool = sqlx::PgPool::connect_lazy("postgres://user:pass@127.0.0.1:1/unused")
            .expect("lazy pool");
        let state = AppState::new(AppConfig::default(), Some(pool)).expect("state");
        let error = process_pending_once(&state)
            .await
            .expect_err("database unavailable");
        assert!(!error.is_empty());

        let (_sender, receiver) = watch::channel(true);
        run(state, receiver).await;
    }
}
