//! Failed-authentication throttle.
//!
//! Counts *failed* key checks per client address in a fixed window and refuses
//! further attempts before any database lookup. It protects Postgres from a
//! flood of fake `gw_` tokens and makes key guessing even slower. State is a
//! bounded in-process map (no unbounded growth, no locks held across awaits).

use std::{
    collections::HashMap,
    sync::Mutex,
    time::{Duration, Instant},
};

const WINDOW: Duration = Duration::from_secs(60);
const MAX_TRACKED: usize = 10_000;

pub struct AuthThrottle {
    limit: u32,
    state: Mutex<HashMap<String, (Instant, u32)>>,
}

impl AuthThrottle {
    /// `limit` failures per minute per address; 0 disables the throttle.
    pub fn new(limit: u32) -> Self {
        Self {
            limit,
            state: Mutex::new(HashMap::new()),
        }
    }

    /// Seconds to wait if this address is currently blocked.
    pub fn blocked_for(&self, addr: &str) -> Option<u64> {
        if self.limit == 0 {
            return None;
        }
        let map = self.state.lock().ok()?;
        let (start, count) = map.get(addr)?;
        let age = start.elapsed();
        (age < WINDOW && *count >= self.limit).then(|| (WINDOW - age).as_secs().max(1))
    }

    pub fn record_failure(&self, addr: &str) {
        if self.limit == 0 {
            return;
        }
        let Ok(mut map) = self.state.lock() else {
            return;
        };
        if map.len() >= MAX_TRACKED && !map.contains_key(addr) {
            map.retain(|_, (start, _)| start.elapsed() < WINDOW);
            if map.len() >= MAX_TRACKED {
                return; // memory stays bounded; the attacker is already counted elsewhere
            }
        }
        let entry = map.entry(addr.to_string()).or_insert((Instant::now(), 0));
        if entry.0.elapsed() >= WINDOW {
            *entry = (Instant::now(), 0);
        }
        entry.1 += 1;
    }
}

/// Client address as seen by the reverse proxy: the right-most
/// `X-Forwarded-For` entry (Caddy overwrites incoming values), else "direct".
pub fn client_addr(headers: &axum::http::HeaderMap) -> String {
    headers
        .get("x-forwarded-for")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.rsplit(',').next())
        .map(|v| v.trim().chars().take(64).collect::<String>())
        .filter(|v| !v.is_empty())
        .unwrap_or_else(|| "direct".to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn blocks_after_limit_per_address() {
        let t = AuthThrottle::new(3);
        for _ in 0..2 {
            t.record_failure("1.2.3.4");
        }
        assert!(t.blocked_for("1.2.3.4").is_none());
        t.record_failure("1.2.3.4");
        assert!(t.blocked_for("1.2.3.4").is_some());
        assert!(
            t.blocked_for("9.9.9.9").is_none(),
            "other addresses are unaffected"
        );
    }

    #[test]
    fn zero_limit_disables_and_memory_is_bounded() {
        let off = AuthThrottle::new(0);
        off.record_failure("a");
        assert!(off.blocked_for("a").is_none());
        let t = AuthThrottle::new(5);
        for i in 0..(MAX_TRACKED + 500) {
            t.record_failure(&format!("ip-{i}"));
        }
        assert!(t.state.lock().unwrap().len() <= MAX_TRACKED);
    }

    #[test]
    fn address_comes_from_the_proxy_header() {
        let mut h = axum::http::HeaderMap::new();
        assert_eq!(client_addr(&h), "direct");
        h.insert("x-forwarded-for", "6.6.6.6, 203.0.113.9".parse().unwrap());
        assert_eq!(client_addr(&h), "203.0.113.9");
    }
}
