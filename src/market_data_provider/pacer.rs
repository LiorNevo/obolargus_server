//! Exact per-minute request pacing shared by HTTP-backed market-data providers.
//!
//! Implements FR-007 / FR-041 of `specs/017-yahoo-data-source/spec.md` and
//! `specs/049-charles-schwab-data-source/spec.md`.

use std::time::Duration;

/// Enforces the configured requests-per-minute budget exactly.
pub(crate) struct RequestPacer {
    per_minute: usize,
    window: Duration,
    recent: tokio::sync::Mutex<std::collections::VecDeque<tokio::time::Instant>>,
}

impl RequestPacer {
    pub(crate) fn new(per_minute: u32) -> Self {
        Self::with_window(per_minute, Duration::from_secs(60))
    }

    pub(crate) fn with_window(per_minute: u32, window: Duration) -> Self {
        Self {
            per_minute: per_minute as usize,
            window,
            recent: tokio::sync::Mutex::new(std::collections::VecDeque::new()),
        }
    }

    pub(crate) async fn wait(&self) {
        if self.per_minute == 0 {
            return;
        }
        let mut recent = self.recent.lock().await;
        let mut now = tokio::time::Instant::now();
        while recent
            .front()
            .is_some_and(|instant| now.duration_since(*instant) >= self.window)
        {
            recent.pop_front();
        }
        if recent.len() >= self.per_minute {
            let oldest = *recent.front().expect("a full window has a front");
            tokio::time::sleep(self.window.saturating_sub(now.duration_since(oldest))).await;
            now = tokio::time::Instant::now();
            while recent
                .front()
                .is_some_and(|instant| now.duration_since(*instant) >= self.window)
            {
                recent.pop_front();
            }
        }
        recent.push_back(tokio::time::Instant::now());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn zero_budget_is_noop_and_window_releases() {
        RequestPacer::new(0).wait().await;
        let pacer = RequestPacer::with_window(1, Duration::from_millis(20));
        pacer.wait().await;
        let started = std::time::Instant::now();
        pacer.wait().await;
        assert!(started.elapsed() >= Duration::from_millis(10));
    }
}
