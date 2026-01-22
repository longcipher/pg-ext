//! Main PgExt client implementation.

use std::time::Duration;

use serde::{Serialize, de::DeserializeOwned};
use sqlx::{PgPool, postgres::PgPoolOptions};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::{
    config::PgExtConfig,
    error::Result,
    kv::{
        store::KvStore,
        ttl::{PubsubOverflowWorker, TtlWorker},
    },
    pubsub::{publisher::Publisher, subscriber::Subscription},
    queue::ops::QueueStore,
    schema,
};

/// The main pg-ext client.
///
/// Provides a Redis-like interface on top of PostgreSQL.
///
/// # Example
///
/// ```rust,no_run
/// use pg_ext::{PgExt, PgExtConfig};
///
/// #[tokio::main]
/// async fn main() -> pg_ext::Result<()> {
///     let config = PgExtConfig::new("postgres://localhost/mydb");
///     let client = PgExt::new(config).await?;
///
///     // Use the client...
///     client.set("key", "value").await?;
///
///     client.shutdown().await?;
///     Ok(())
/// }
/// ```
pub struct PgExt {
    pool: PgPool,
    config: PgExtConfig,
    shutdown: CancellationToken,
    ttl_worker_handle: Option<JoinHandle<()>>,
    overflow_worker_handle: Option<JoinHandle<()>>,
}

impl PgExt {
    /// Create a new pg-ext client with the given configuration.
    ///
    /// This will:
    /// 1. Validate the configuration
    /// 2. Create a connection pool
    /// 3. Run schema migrations (if enabled)
    /// 4. Start background workers (if enabled)
    ///
    /// # Errors
    ///
    /// Returns an error if the configuration is invalid, connection fails,
    /// or migrations fail.
    #[tracing::instrument(skip(config), fields(pool_size = config.pool_size))]
    pub async fn new(config: PgExtConfig) -> Result<Self> {
        config.validate()?;

        tracing::info!("Connecting to PostgreSQL");

        // Create connection pool
        let pool = PgPoolOptions::new()
            .max_connections(config.pool_size)
            .acquire_timeout(config.connect_timeout)
            .idle_timeout(Some(config.idle_timeout))
            .connect(&config.database_url)
            .await?;

        tracing::info!("Connected to PostgreSQL, pool size: {}", config.pool_size);

        // Run migrations if enabled
        if config.auto_migrate {
            schema::migrate(&pool, &config).await?;
        }

        // Create shutdown token
        let shutdown = CancellationToken::new();

        // Start TTL worker if enabled
        let ttl_worker_handle = if config.enable_ttl_worker {
            let worker = TtlWorker::new(pool.clone(), config.clone(), shutdown.clone());
            Some(worker.start())
        } else {
            None
        };

        // Start pubsub overflow cleanup worker
        let overflow_worker_handle = {
            let worker = PubsubOverflowWorker::new(pool.clone(), config.clone(), shutdown.clone());
            Some(worker.start())
        };

        Ok(Self {
            pool,
            config,
            shutdown,
            ttl_worker_handle,
            overflow_worker_handle,
        })
    }

    /// Create a new pg-ext client from the `DATABASE_URL` environment variable.
    ///
    /// # Errors
    ///
    /// Returns an error if `DATABASE_URL` is not set or connection fails.
    pub async fn from_env() -> Result<Self> {
        let config = PgExtConfig::from_env()?;
        Self::new(config).await
    }

    /// Get a reference to the underlying connection pool.
    #[must_use]
    pub fn pool(&self) -> &PgPool {
        &self.pool
    }

    /// Get a reference to the configuration.
    #[must_use]
    pub fn config(&self) -> &PgExtConfig {
        &self.config
    }

    /// Gracefully shut down the client.
    ///
    /// This will:
    /// 1. Signal all background workers to stop
    /// 2. Wait for workers to finish
    /// 3. Close the connection pool
    #[tracing::instrument(skip(self))]
    pub async fn shutdown(self) -> Result<()> {
        tracing::info!("Shutting down pg-ext client");

        // Signal shutdown
        self.shutdown.cancel();

        // Wait for workers to finish
        if let Some(handle) = self.ttl_worker_handle {
            let _ = handle.await;
        }
        if let Some(handle) = self.overflow_worker_handle {
            let _ = handle.await;
        }

        // Close the pool
        self.pool.close().await;

        tracing::info!("pg-ext client shut down");
        Ok(())
    }

    // =========================================================================
    // Key-Value Operations
    // =========================================================================

    /// Set a key-value pair.
    ///
    /// # Example
    ///
    /// ```rust,no_run
    /// # use pg_ext::PgExt;
    /// # async fn example(client: &PgExt) -> pg_ext::Result<()> {
    /// client.set("user:1", serde_json::json!({"name": "Alice"})).await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn set<V: Serialize + Send + Sync>(&self, key: &str, value: V) -> Result<()> {
        KvStore::new(&self.pool, &self.config).set(key, value).await
    }

    /// Set a key-value pair with a TTL (time-to-live).
    ///
    /// The key will automatically expire after the specified duration.
    pub async fn set_ex<V: Serialize + Send + Sync>(
        &self,
        key: &str,
        value: V,
        ttl: Duration,
    ) -> Result<()> {
        KvStore::new(&self.pool, &self.config)
            .set_ex(key, value, ttl)
            .await
    }

    /// Set a key-value pair only if the key doesn't exist.
    ///
    /// Returns `true` if the key was set, `false` if it already existed.
    pub async fn set_nx<V: Serialize + Send + Sync>(&self, key: &str, value: V) -> Result<bool> {
        KvStore::new(&self.pool, &self.config)
            .set_nx(key, value)
            .await
    }

    /// Get a value by key.
    ///
    /// Returns `None` if the key doesn't exist or has expired.
    pub async fn get<V: DeserializeOwned + Send>(&self, key: &str) -> Result<Option<V>> {
        KvStore::new(&self.pool, &self.config).get(key).await
    }

    /// Delete a key.
    ///
    /// Returns `true` if the key existed and was deleted.
    pub async fn del(&self, key: &str) -> Result<bool> {
        KvStore::new(&self.pool, &self.config).del(key).await
    }

    /// Check if a key exists.
    ///
    /// Returns `false` for expired keys.
    pub async fn exists(&self, key: &str) -> Result<bool> {
        KvStore::new(&self.pool, &self.config).exists(key).await
    }

    /// Set a TTL on an existing key.
    ///
    /// Returns `true` if the key exists and the TTL was set.
    pub async fn expire(&self, key: &str, ttl: Duration) -> Result<bool> {
        KvStore::new(&self.pool, &self.config)
            .expire(key, ttl)
            .await
    }

    /// Remove the TTL from a key, making it persistent.
    ///
    /// Returns `true` if the key exists and the TTL was removed.
    pub async fn persist(&self, key: &str) -> Result<bool> {
        KvStore::new(&self.pool, &self.config).persist(key).await
    }

    /// Get the remaining TTL for a key in seconds.
    ///
    /// Returns:
    /// - `Ok(Some(n))` where n >= 0 if the key has a TTL
    /// - `Ok(Some(-1))` if the key exists but has no TTL
    /// - `Ok(None)` if the key doesn't exist
    pub async fn ttl(&self, key: &str) -> Result<Option<i64>> {
        KvStore::new(&self.pool, &self.config).ttl(key).await
    }

    /// Atomically increment a numeric value by 1.
    ///
    /// If the key doesn't exist, it's initialized to 0 before incrementing.
    pub async fn incr(&self, key: &str) -> Result<i64> {
        KvStore::new(&self.pool, &self.config).incr(key).await
    }

    /// Atomically increment a numeric value by a specific amount.
    pub async fn incr_by(&self, key: &str, delta: i64) -> Result<i64> {
        KvStore::new(&self.pool, &self.config)
            .incr_by(key, delta)
            .await
    }

    /// Atomically decrement a numeric value by 1.
    pub async fn decr(&self, key: &str) -> Result<i64> {
        KvStore::new(&self.pool, &self.config).decr(key).await
    }

    /// Get multiple values by keys.
    ///
    /// Returns values in the same order as the input keys.
    /// Missing or expired keys return `None` in the result.
    pub async fn mget<V: DeserializeOwned + Send>(&self, keys: &[&str]) -> Result<Vec<Option<V>>> {
        KvStore::new(&self.pool, &self.config).mget(keys).await
    }

    /// Set multiple key-value pairs atomically.
    pub async fn mset<V: Serialize + Send + Sync>(&self, pairs: &[(&str, V)]) -> Result<()> {
        KvStore::new(&self.pool, &self.config).mset(pairs).await
    }

    /// Get all keys matching a pattern.
    ///
    /// Use `*` as a wildcard. For example, `user:*` matches all keys
    /// starting with `user:`.
    pub async fn keys(&self, pattern: &str) -> Result<Vec<String>> {
        KvStore::new(&self.pool, &self.config).keys(pattern).await
    }

    // =========================================================================
    // Queue Operations
    // =========================================================================

    /// Push an item to the end (right) of a queue.
    ///
    /// Returns the ID of the inserted item.
    pub async fn rpush<V: Serialize + Send + Sync>(&self, queue: &str, value: V) -> Result<i64> {
        QueueStore::new(&self.pool, &self.config)
            .rpush(queue, value)
            .await
    }

    /// Push an item to the front (left) of a queue.
    ///
    /// This is implemented using priority, so items pushed with `lpush`
    /// will have higher priority than items pushed with `rpush`.
    pub async fn lpush<V: Serialize + Send + Sync>(&self, queue: &str, value: V) -> Result<i64> {
        QueueStore::new(&self.pool, &self.config)
            .lpush(queue, value)
            .await
    }

    /// Pop an item from the front (left) of a queue.
    ///
    /// Uses `FOR UPDATE SKIP LOCKED` for concurrent-safe dequeue.
    /// Returns `None` if the queue is empty.
    pub async fn lpop<V: DeserializeOwned + Send>(&self, queue: &str) -> Result<Option<V>> {
        QueueStore::new(&self.pool, &self.config).lpop(queue).await
    }

    /// Pop an item from the end (right) of a queue.
    ///
    /// Uses `FOR UPDATE SKIP LOCKED` for concurrent-safe dequeue.
    /// Returns `None` if the queue is empty.
    pub async fn rpop<V: DeserializeOwned + Send>(&self, queue: &str) -> Result<Option<V>> {
        QueueStore::new(&self.pool, &self.config).rpop(queue).await
    }

    /// Get the length of a queue.
    ///
    /// Only counts items that are visible (not delayed) and haven't
    /// exceeded max attempts.
    pub async fn llen(&self, queue: &str) -> Result<i64> {
        QueueStore::new(&self.pool, &self.config).llen(queue).await
    }

    /// Get a range of items from a queue without removing them.
    ///
    /// Uses 0-based indexing. Use -1 for `stop` to get all items.
    pub async fn lrange<V: DeserializeOwned + Send>(
        &self,
        queue: &str,
        start: i64,
        stop: i64,
    ) -> Result<Vec<V>> {
        QueueStore::new(&self.pool, &self.config)
            .lrange(queue, start, stop)
            .await
    }

    /// Push an item to a queue with a delay.
    ///
    /// The item won't be visible for pop operations until the delay expires.
    pub async fn rpush_delayed<V: Serialize + Send + Sync>(
        &self,
        queue: &str,
        value: V,
        delay: Duration,
    ) -> Result<i64> {
        QueueStore::new(&self.pool, &self.config)
            .rpush_delayed(queue, value, delay)
            .await
    }

    /// Push an item to a queue with a priority.
    ///
    /// Higher priority values are processed first.
    pub async fn rpush_priority<V: Serialize + Send + Sync>(
        &self,
        queue: &str,
        value: V,
        priority: i32,
    ) -> Result<i64> {
        QueueStore::new(&self.pool, &self.config)
            .rpush_priority(queue, value, priority)
            .await
    }

    // =========================================================================
    // Pub/Sub Operations
    // =========================================================================

    /// Publish a message to a channel.
    ///
    /// If the message is larger than 8KB, it will be stored in an overflow
    /// table and only a reference will be sent via NOTIFY.
    pub async fn publish<V: Serialize + Send + Sync>(
        &self,
        channel: &str,
        message: V,
    ) -> Result<()> {
        Publisher::new(&self.pool, &self.config)
            .publish(channel, message)
            .await
    }

    /// Subscribe to a channel.
    ///
    /// Returns a `Subscription` that can be started to receive messages.
    pub fn subscribe(&self, channel: &str) -> Subscription {
        Subscription::new(
            vec![channel.to_string()],
            self.pool.clone(),
            self.config.clone(),
            self.shutdown.clone(),
        )
    }

    /// Subscribe to multiple channels.
    ///
    /// Returns a `Subscription` that can be started to receive messages.
    pub fn subscribe_many(&self, channels: &[&str]) -> Subscription {
        Subscription::new(
            channels.iter().map(|c| c.to_string()).collect(),
            self.pool.clone(),
            self.config.clone(),
            self.shutdown.clone(),
        )
    }
}
