//! # pg-ext
//!
//! A high-performance Redis-like interface on top of PostgreSQL.
//!
//! `pg-ext` provides Key-Value storage, Queue operations, and Pub/Sub capabilities
//! using PostgreSQL as the backend, eliminating the need for a separate Redis instance.
//!
//! ## Features
//!
//! - **Key-Value Store**: SET, GET, DEL, EXISTS, TTL operations with automatic expiration
//! - **Queue System**: RPUSH, LPUSH, LPOP, RPOP with concurrent worker support via `SKIP LOCKED`
//! - **Pub/Sub**: PUBLISH, SUBSCRIBE with automatic large payload handling
//! - **High Performance**: Uses `UNLOGGED` tables for Redis-like speed
//! - **Observability**: Built-in tracing and OpenTelemetry metrics
//!
//! ## Quick Start
//!
//! ```rust,no_run
//! use pg_ext::{PgExt, PgExtConfig};
//! use std::time::Duration;
//!
//! #[tokio::main]
//! async fn main() -> pg_ext::Result<()> {
//!     // Connect to PostgreSQL
//!     let config = PgExtConfig::default()
//!         .database_url("postgres://localhost/mydb");
//!     let client = PgExt::new(config).await?;
//!
//!     // Key-Value operations
//!     client.set("key", serde_json::json!({"name": "value"})).await?;
//!     let value: Option<serde_json::Value> = client.get("key").await?;
//!
//!     // Queue operations
//!     client.rpush("my_queue", serde_json::json!({"job": "data"})).await?;
//!     let job: Option<serde_json::Value> = client.lpop("my_queue").await?;
//!
//!     // Graceful shutdown
//!     client.shutdown().await?;
//!     Ok(())
//! }
//! ```

pub mod client;
pub mod config;
pub mod error;
pub mod kv;
pub mod pubsub;
pub mod queue;
pub mod schema;
pub mod telemetry;

// Re-export main types
pub use client::PgExt;
pub use config::{PgExtConfig, StorageMode};
pub use error::{PgExtError, Result};
// Re-export pubsub types
pub use pubsub::{Message, MessageStream, Subscription};
