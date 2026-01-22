//! Configuration types for pg-ext.

use std::time::Duration;

use crate::error::{PgExtError, Result};

/// Storage mode for pg-ext tables.
///
/// Controls whether tables use PostgreSQL's UNLOGGED mode for maximum performance
/// or standard LOGGED mode for durability.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum StorageMode {
    /// UNLOGGED tables - maximum performance, data lost on crash.
    ///
    /// Similar to Redis's in-memory model. No Write-Ahead Logging (WAL),
    /// significantly faster writes. Recommended for cache/queue use cases.
    #[default]
    Unlogged,

    /// Standard LOGGED tables - full ACID guarantees.
    ///
    /// Data survives crashes but with slower write performance.
    /// Use when durability is required.
    Logged,
}

impl StorageMode {
    /// Returns the SQL keyword for this storage mode.
    #[must_use]
    pub fn as_sql(&self) -> &'static str {
        match self {
            Self::Unlogged => "UNLOGGED",
            Self::Logged => "",
        }
    }
}

/// Configuration for the pg-ext client.
#[derive(Debug, Clone)]
pub struct PgExtConfig {
    /// PostgreSQL connection URL.
    ///
    /// Examples:
    /// - `postgres://user:password@localhost/dbname`
    /// - `postgres:///dbname?host=/var/run/postgresql` (Unix socket)
    pub database_url: String,

    /// Storage mode for tables (UNLOGGED vs LOGGED).
    pub storage_mode: StorageMode,

    /// Maximum number of connections in the pool.
    ///
    /// Default: `num_cpus * 4`
    pub pool_size: u32,

    /// Connection acquisition timeout.
    ///
    /// Default: 5 seconds
    pub connect_timeout: Duration,

    /// Idle connection timeout.
    ///
    /// Default: 10 minutes
    pub idle_timeout: Duration,

    /// Interval between TTL cleanup runs.
    ///
    /// Default: 1 second
    pub ttl_cleanup_interval: Duration,

    /// Number of expired keys to delete per cleanup run.
    ///
    /// Default: 1000
    pub ttl_cleanup_batch_size: i64,

    /// Prefix for all pg-ext tables.
    ///
    /// Default: "pg_ext"
    pub table_prefix: String,

    /// Whether to automatically create/migrate tables on connect.
    ///
    /// Default: true
    pub auto_migrate: bool,

    /// Whether to start the TTL cleanup background worker.
    ///
    /// Default: true
    pub enable_ttl_worker: bool,

    /// Maximum payload size for Pub/Sub direct notifications (bytes).
    ///
    /// Payloads larger than this are stored in an overflow table.
    /// PostgreSQL NOTIFY has an 8000 byte limit.
    ///
    /// Default: 7900 (leaving room for overhead)
    pub pubsub_max_direct_payload: usize,

    /// Retention period for Pub/Sub overflow entries.
    ///
    /// Default: 1 hour
    pub pubsub_overflow_retention: Duration,
}

impl Default for PgExtConfig {
    fn default() -> Self {
        Self {
            database_url: String::new(),
            storage_mode: StorageMode::default(),
            pool_size: (num_cpus::get() * 4) as u32,
            connect_timeout: Duration::from_secs(5),
            idle_timeout: Duration::from_secs(600),
            ttl_cleanup_interval: Duration::from_secs(1),
            ttl_cleanup_batch_size: 1000,
            table_prefix: "pg_ext".to_string(),
            auto_migrate: true,
            enable_ttl_worker: true,
            pubsub_max_direct_payload: 7900,
            pubsub_overflow_retention: Duration::from_secs(3600),
        }
    }
}

impl PgExtConfig {
    /// Create a new configuration with the given database URL.
    #[must_use]
    pub fn new(database_url: impl Into<String>) -> Self {
        Self {
            database_url: database_url.into(),
            ..Default::default()
        }
    }

    /// Create configuration from environment variables.
    ///
    /// Reads `DATABASE_URL` from the environment.
    ///
    /// # Errors
    ///
    /// Returns an error if `DATABASE_URL` is not set.
    pub fn from_env() -> Result<Self> {
        let database_url = std::env::var("DATABASE_URL")
            .map_err(|_| PgExtError::Config("DATABASE_URL environment variable not set".into()))?;
        Ok(Self::new(database_url))
    }

    /// Set the database URL.
    #[must_use]
    pub fn database_url(mut self, url: impl Into<String>) -> Self {
        self.database_url = url.into();
        self
    }

    /// Set the storage mode.
    #[must_use]
    pub fn storage_mode(mut self, mode: StorageMode) -> Self {
        self.storage_mode = mode;
        self
    }

    /// Set the connection pool size.
    #[must_use]
    pub fn pool_size(mut self, size: u32) -> Self {
        self.pool_size = size;
        self
    }

    /// Set the connection timeout.
    #[must_use]
    pub fn connect_timeout(mut self, timeout: Duration) -> Self {
        self.connect_timeout = timeout;
        self
    }

    /// Set the idle connection timeout.
    #[must_use]
    pub fn idle_timeout(mut self, timeout: Duration) -> Self {
        self.idle_timeout = timeout;
        self
    }

    /// Set the TTL cleanup interval.
    #[must_use]
    pub fn ttl_cleanup_interval(mut self, interval: Duration) -> Self {
        self.ttl_cleanup_interval = interval;
        self
    }

    /// Set the TTL cleanup batch size.
    #[must_use]
    pub fn ttl_cleanup_batch_size(mut self, size: i64) -> Self {
        self.ttl_cleanup_batch_size = size;
        self
    }

    /// Set the table name prefix.
    #[must_use]
    pub fn table_prefix(mut self, prefix: impl Into<String>) -> Self {
        self.table_prefix = prefix.into();
        self
    }

    /// Set whether to auto-migrate tables.
    #[must_use]
    pub fn auto_migrate(mut self, enabled: bool) -> Self {
        self.auto_migrate = enabled;
        self
    }

    /// Set whether to enable the TTL cleanup worker.
    #[must_use]
    pub fn enable_ttl_worker(mut self, enabled: bool) -> Self {
        self.enable_ttl_worker = enabled;
        self
    }

    /// Validate the configuration.
    ///
    /// # Errors
    ///
    /// Returns an error if the configuration is invalid.
    pub fn validate(&self) -> Result<()> {
        if self.database_url.is_empty() {
            return Err(PgExtError::Config("database_url is required".into()));
        }
        if self.pool_size == 0 {
            return Err(PgExtError::Config(
                "pool_size must be greater than 0".into(),
            ));
        }
        if self.ttl_cleanup_batch_size <= 0 {
            return Err(PgExtError::Config(
                "ttl_cleanup_batch_size must be greater than 0".into(),
            ));
        }
        if self.table_prefix.is_empty() {
            return Err(PgExtError::Config("table_prefix is required".into()));
        }
        Ok(())
    }

    /// Get the KV table name.
    #[must_use]
    pub fn kv_table(&self) -> String {
        format!("{}_kv", self.table_prefix)
    }

    /// Get the queue table name.
    #[must_use]
    pub fn queue_table(&self) -> String {
        format!("{}_queue", self.table_prefix)
    }

    /// Get the pubsub overflow table name.
    #[must_use]
    pub fn pubsub_overflow_table(&self) -> String {
        format!("{}_pubsub_overflow", self.table_prefix)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_default_config() {
        let config = PgExtConfig::default();
        assert_eq!(config.storage_mode, StorageMode::Unlogged);
        assert!(config.auto_migrate);
        assert!(config.enable_ttl_worker);
    }

    #[test]
    fn test_builder_pattern() {
        let config = PgExtConfig::new("postgres://localhost/test")
            .storage_mode(StorageMode::Logged)
            .pool_size(10)
            .auto_migrate(false);

        assert_eq!(config.database_url, "postgres://localhost/test");
        assert_eq!(config.storage_mode, StorageMode::Logged);
        assert_eq!(config.pool_size, 10);
        assert!(!config.auto_migrate);
    }

    #[test]
    fn test_table_names() {
        let config = PgExtConfig::new("postgres://localhost/test");
        assert_eq!(config.kv_table(), "pg_ext_kv");
        assert_eq!(config.queue_table(), "pg_ext_queue");
        assert_eq!(config.pubsub_overflow_table(), "pg_ext_pubsub_overflow");

        let config = config.table_prefix("custom");
        assert_eq!(config.kv_table(), "custom_kv");
    }

    #[test]
    fn test_validation() {
        let config = PgExtConfig::default();
        assert!(config.validate().is_err());

        let config = PgExtConfig::new("postgres://localhost/test");
        assert!(config.validate().is_ok());

        let config = config.pool_size(0);
        assert!(config.validate().is_err());
    }

    #[test]
    fn test_storage_mode_sql() {
        assert_eq!(StorageMode::Unlogged.as_sql(), "UNLOGGED");
        assert_eq!(StorageMode::Logged.as_sql(), "");
    }
}
