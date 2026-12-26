//! One shared, self-healing Redis connection per component.
//!
//! The previous code opened a brand-new TCP connection for every Redis
//! command (measured: about 10 connections per cache-miss request). A
//! `ConnectionManager` multiplexes all commands over one connection and
//! reconnects by itself after an outage. Operations time out instead of
//! hanging, so a stalled Redis degrades to "no cache" rather than stalling
//! requests.

use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use redis::aio::{ConnectionManager, ConnectionManagerConfig};
use tokio::sync::OnceCell;

const CONNECT_TIMEOUT: Duration = Duration::from_secs(2);
const RESPONSE_TIMEOUT: Duration = Duration::from_secs(2);

#[derive(Clone)]
pub struct RedisConn {
    client: redis::Client,
    manager: Arc<OnceCell<ConnectionManager>>,
    inits: Arc<AtomicUsize>,
}

impl std::fmt::Debug for RedisConn {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Never print the connection URL: it may contain the Redis password.
        f.write_str("RedisConn")
    }
}

impl RedisConn {
    pub fn new(client: redis::Client) -> Self {
        Self {
            client,
            manager: Arc::new(OnceCell::new()),
            inits: Arc::new(AtomicUsize::new(0)),
        }
    }

    /// A cheap clone of the shared connection. The first call connects; a
    /// failed first attempt is retried on the next call.
    pub async fn get(&self) -> redis::RedisResult<ConnectionManager> {
        let manager = self
            .manager
            .get_or_try_init(|| async {
                self.inits.fetch_add(1, Ordering::Relaxed);
                let config = ConnectionManagerConfig::new()
                    .set_number_of_retries(1)
                    .set_connection_timeout(CONNECT_TIMEOUT)
                    .set_response_timeout(RESPONSE_TIMEOUT);
                ConnectionManager::new_with_config(self.client.clone(), config).await
            })
            .await?;
        Ok(manager.clone())
    }

    /// How many times a connection was established (for tests and metrics).
    #[cfg(test)]
    pub fn connect_attempts(&self) -> usize {
        self.inits.load(Ordering::Relaxed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn many_calls_share_one_connection() {
        let conn = RedisConn::new(redis::Client::open(crate::config::test_redis_url()).unwrap());
        for _ in 0..50 {
            let mut c = conn.get().await.unwrap();
            let pong: String = redis::cmd("PING").query_async(&mut c).await.unwrap();
            assert_eq!(pong, "PONG");
        }
        assert_eq!(conn.connect_attempts(), 1);
    }

    #[tokio::test]
    async fn unreachable_redis_fails_fast_and_retries_later() {
        let conn = RedisConn::new(redis::Client::open("redis://127.0.0.1:1/0").unwrap());
        let started = std::time::Instant::now();
        assert!(conn.get().await.is_err());
        assert!(conn.get().await.is_err());
        assert!(started.elapsed() < Duration::from_secs(15));
        assert_eq!(
            conn.connect_attempts(),
            2,
            "a failed connect is retried, not cached"
        );
    }
}
