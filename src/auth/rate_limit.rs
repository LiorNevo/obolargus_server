//! Fixed-window rate limiting.
//!
//! One implementation serves both documented limits: failed sign-in
//! exchanges per client address and new load starts per actor. A caller checks
//! the window before doing work and records a failure only when the exchange
//! actually failed.

use std::collections::HashMap;
use std::sync::Mutex;
use std::time::Duration;

use tokio::time::Instant;

struct Window {
    count: u32,
    started_at: Instant,
}

/// Only scan the map for expired keys once it reaches this size.
const PRUNE_THRESHOLD: usize = 1024;

fn prune_expired(windows: &mut HashMap<String, Window>, now: Instant, window: Duration) {
    if windows.len() >= PRUNE_THRESHOLD {
        windows.retain(|_, entry| now.duration_since(entry.started_at) < window);
    }
}

/// A fixed-window limiter keyed by an arbitrary string.
pub struct RateLimiter {
    limit: u32,
    window: Duration,
    windows: Mutex<HashMap<String, Window>>,
}

impl RateLimiter {
    /// Builds a limiter allowing `limit` events per `window` per key.
    pub fn new(limit: u32, window: Duration) -> Self {
        Self {
            limit: limit.max(1),
            window,
            windows: Mutex::new(HashMap::new()),
        }
    }

    /// Returns `Some(retry_after)` when `key` must wait, or `None` when the
    /// next event is allowed.
    pub fn check(&self, key: &str) -> Option<Duration> {
        let mut windows = self.windows.lock().ok()?;
        let now = Instant::now();
        let window = match windows.get(key) {
            Some(window) if now.duration_since(window.started_at) < self.window => window,
            Some(_) => {
                windows.remove(key);
                return None;
            }
            None => return None,
        };
        if window.count < self.limit {
            return None;
        }
        let elapsed = now.duration_since(window.started_at);
        Some(self.window.saturating_sub(elapsed))
    }

    /// Atomically checks and consumes one event for `key`.
    ///
    /// Returns `Some(retry_after)` when the window is full. This is the
    /// check-and-record form for request paths; [`RateLimiter::check`] plus
    /// [`RateLimiter::record`] is only for flows that must decide whether to
    /// count a failure after the work has run.
    pub fn check_and_record(&self, key: &str) -> Option<Duration> {
        let mut windows = self.windows.lock().ok()?;
        let now = Instant::now();
        match windows.get_mut(key) {
            Some(window) if now.duration_since(window.started_at) < self.window => {
                if window.count >= self.limit {
                    return Some(
                        self.window
                            .saturating_sub(now.duration_since(window.started_at)),
                    );
                }
                window.count = window.count.saturating_add(1);
                None
            }
            Some(window) => {
                window.count = 1;
                window.started_at = now;
                None
            }
            None => {
                prune_expired(&mut windows, now, self.window);
                windows.insert(
                    key.to_string(),
                    Window {
                        count: 1,
                        started_at: now,
                    },
                );
                None
            }
        }
    }

    /// Records one event for `key`.
    pub fn record(&self, key: &str) {
        let Ok(mut windows) = self.windows.lock() else {
            return;
        };
        let now = Instant::now();
        match windows.get_mut(key) {
            Some(window) if now.duration_since(window.started_at) < self.window => {
                window.count = window.count.saturating_add(1);
            }
            Some(window) => {
                window.count = 1;
                window.started_at = now;
            }
            None => {
                prune_expired(&mut windows, now, self.window);
                windows.insert(
                    key.to_string(),
                    Window {
                        count: 1,
                        started_at: now,
                    },
                );
            }
        }
    }

    /// Clears the window for `key`, for example after a successful sign-in.
    pub fn reset(&self, key: &str) {
        if let Ok(mut windows) = self.windows.lock() {
            windows.remove(key);
        }
    }

    #[cfg(test)]
    fn tracked_keys(&self) -> usize {
        self.windows
            .lock()
            .map(|windows| windows.len())
            .unwrap_or(0)
    }
}

/// Rounds a retry delay up to whole seconds for a `Retry-After` header.
pub fn retry_after_seconds(delay: Duration) -> u64 {
    delay.as_secs().max(1)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn allows_the_limit_then_blocks() {
        let limiter = RateLimiter::new(5, Duration::from_secs(60));
        for _ in 0..5 {
            assert!(limiter.check("client").is_none());
            limiter.record("client");
        }
        assert!(limiter.check("client").is_some());
        assert!(limiter.check("other-client").is_none());
    }

    #[tokio::test]
    async fn check_and_record_is_atomic_and_blocks_at_the_limit() {
        let limiter = RateLimiter::new(2, Duration::from_secs(60));
        assert!(limiter.check_and_record("client").is_none());
        assert!(limiter.check_and_record("client").is_none());
        assert!(limiter.check_and_record("client").is_some());
        assert!(limiter.check_and_record("other-client").is_none());
    }

    #[test]
    fn reset_clears_the_counter() {
        let limiter = RateLimiter::new(1, Duration::from_secs(60));
        limiter.record("client");
        assert!(limiter.check("client").is_some());
        limiter.reset("client");
        assert!(limiter.check("client").is_none());
    }

    #[tokio::test]
    async fn an_expired_window_starts_over() {
        let limiter = RateLimiter::new(1, Duration::from_millis(20));
        limiter.record("client");
        assert!(limiter.check("client").is_some());
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert!(limiter.check("client").is_none());
    }

    #[test]
    fn retry_after_is_at_least_one_second() {
        assert_eq!(retry_after_seconds(Duration::from_millis(10)), 1);
        assert_eq!(retry_after_seconds(Duration::from_secs(3)), 3);
    }

    #[tokio::test]
    async fn expired_windows_are_pruned_before_the_map_grows() {
        let limiter = RateLimiter::new(1, Duration::from_millis(10));
        for index in 0..=PRUNE_THRESHOLD {
            limiter.record(&format!("client-{index}"));
        }
        tokio::time::sleep(Duration::from_millis(30)).await;
        limiter.record("fresh-client");
        assert_eq!(limiter.tracked_keys(), 1);
    }
}
