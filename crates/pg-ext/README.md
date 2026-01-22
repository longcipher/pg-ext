# pg-ext

A high-performance Redis-like interface on top of PostgreSQL.

[![Crates.io](https://img.shields.io/crates/v/pg-ext.svg)](https://crates.io/crates/pg-ext)
[![Documentation](https://docs.rs/pg-ext/badge.svg)](https://docs.rs/pg-ext)
[![License](https://img.shields.io/crates/l/pg-ext.svg)](LICENSE)

## Overview

`pg-ext` provides Redis-like operations using PostgreSQL as the backend. This eliminates
the need for a separate Redis instance if you're already running PostgreSQL, while
providing competitive performance through PostgreSQL-specific optimizations.

### Features

- **Key-Value Store**: `SET`, `GET`, `DEL`, `EXISTS`, `TTL`, `INCR`, `MGET`, `MSET`,
  pattern matching
- **Queue System**: `RPUSH`, `LPUSH`, `LPOP`, `RPOP` with concurrent worker support via `FOR UPDATE SKIP LOCKED`
- **Pub/Sub**: `PUBLISH`, `SUBSCRIBE` using PostgreSQL `LISTEN/NOTIFY`
- **High Performance**: Uses `UNLOGGED` tables by default for maximum speed
- **Observability**: Built-in tracing and OpenTelemetry metrics support

### When to Use

✅ **Good fit:**

- Already using PostgreSQL and want to avoid Redis infrastructure
- Need queue functionality with ACID guarantees
- Want SQL queryability alongside cache operations
- Moderate throughput requirements (thousands of ops/sec)

❌ **Not ideal:**

- Sub-millisecond latency requirements
- Extremely high throughput (millions of ops/sec)
- Pure in-memory caching with no persistence needs

## Quick Start

Add to your `Cargo.toml`:

```toml
[dependencies]
pg-ext = "0.1"
tokio = { version = "1", features = ["full"] }
serde_json = "1"
```

### Basic Usage

```rust
use pg_ext::{PgExt, PgExtConfig};
use std::time::Duration;

#[tokio::main]
async fn main() -> pg_ext::Result<()> {
    // Connect using DATABASE_URL environment variable
    let client = PgExt::from_env().await?;

    // Key-Value operations
    client.set("user:1", serde_json::json!({"name": "Alice"})).await?;
    let user: Option<serde_json::Value> = client.get("user:1").await?;

    // With TTL
    client.set_ex("session:abc", "token123", Duration::from_secs(3600)).await?;

    // Atomic increment
    let views = client.incr("page:home:views").await?;

    // Graceful shutdown
    client.shutdown().await?;
    Ok(())
}
```

### Queue Operations

```rust
use pg_ext::PgExt;

async fn queue_example(client: &PgExt) -> pg_ext::Result<()> {
    // Add jobs to queue
    client.rpush("jobs", serde_json::json!({"task": "process"})).await?;

    // Pop jobs (concurrent-safe with SKIP LOCKED)
    if let Some(job) = client.lpop::<serde_json::Value>("jobs").await? {
        println!("Processing: {:?}", job);
    }

    // Priority queues
    client.rpush_priority("urgent", serde_json::json!({"task": "high"}), 10).await?;
    client.rpush_priority("urgent", serde_json::json!({"task": "low"}), 1).await?;

    // High priority items come out first
    let task = client.lpop::<serde_json::Value>("urgent").await?;

    // Delayed jobs
    client.rpush_delayed(
        "scheduled", 
        serde_json::json!({"task": "later"}),
        Duration::from_secs(60)
    ).await?;

    Ok(())
}
```

### Pub/Sub

```rust
use pg_ext::PgExt;

async fn pubsub_example(client: &PgExt) -> pg_ext::Result<()> {
    // Subscribe to a channel
    let mut subscription = client.subscribe("events").await?;

    // In another task/connection: publish
    client.publish("events", serde_json::json!({"type": "user_login"})).await?;

    // Receive messages
    let message = subscription.recv().await?;
    println!("Received: {:?}", String::from_utf8_lossy(&message.payload));

    Ok(())
}
```

## Configuration

```rust
use pg_ext::{PgExtConfig, StorageMode};
use std::time::Duration;

let config = PgExtConfig::new("postgres://user:pass@localhost/db")
    // Use UNLOGGED tables for speed (default) or Logged for durability
    .storage_mode(StorageMode::Unlogged)
    // Connection pool size
    .pool_size(20)
    // TTL cleanup interval
    .ttl_cleanup_interval(Duration::from_secs(1))
    // Custom table prefix
    .table_prefix("myapp")
    // Disable auto-migration
    .auto_migrate(false);

let client = PgExt::new(config).await?;
```

## Performance

### Storage Modes

| Mode | Write Speed | Durability | Use Case |
|------|------------|------------|----------|
| `Unlogged` | ~2-5x faster | Lost on crash | Cache, queues |
| `Logged` | Standard | Full ACID | Critical data |

### PostgreSQL Tuning

For high-throughput queue usage:

```sql
-- Aggressive vacuuming for queue tables
ALTER TABLE pg_ext_queue SET (autovacuum_vacuum_scale_factor = 0.01);
ALTER TABLE pg_ext_queue SET (autovacuum_vacuum_cost_delay = 0);

-- Disable synchronous commit for unlogged-like behavior on logged tables
SET synchronous_commit = 'off';
```

### Unix Domain Sockets

For local PostgreSQL, use Unix sockets for lower latency:

```rust
let config = PgExtConfig::new("postgres:///mydb?host=/var/run/postgresql");
```

## Examples

See the [examples](examples/) directory:

- `basic.rs` - Key-value operations
- `queue_worker.rs` - Concurrent queue workers
- `pubsub.rs` - Publish/Subscribe messaging

Run examples:

```bash
export DATABASE_URL="postgres://localhost/pg_ext_test"
cargo run --example basic
```

## API Reference

### Key-Value Operations

| Method | Description |
|--------|-------------|
| `set(key, value)` | Set a key-value pair |
| `set_ex(key, value, ttl)` | Set with expiration |
| `set_nx(key, value)` | Set if not exists |
| `get(key)` | Get value |
| `del(key)` | Delete key |
| `exists(key)` | Check existence |
| `expire(key, ttl)` | Set TTL on existing key |
| `persist(key)` | Remove TTL |
| `ttl(key)` | Get remaining TTL |
| `incr(key)` | Increment by 1 |
| `incr_by(key, delta)` | Increment by amount |
| `decr(key)` | Decrement by 1 |
| `mget(keys)` | Get multiple keys |
| `mset(pairs)` | Set multiple pairs |
| `keys(pattern)` | Find keys by pattern |

### Queue Operations

| Method | Description |
|--------|-------------|
| `rpush(queue, value)` | Add to end |
| `lpush(queue, value)` | Add to front |
| `lpop(queue)` | Pop from front |
| `rpop(queue)` | Pop from end |
| `llen(queue)` | Get length |
| `lrange(queue, start, stop)` | Get range |
| `rpush_delayed(queue, value, delay)` | Add with delay |
| `rpush_priority(queue, value, priority)` | Add with priority |

### Pub/Sub Operations

| Method | Description |
|--------|-------------|
| `publish(channel, message)` | Send message |
| `subscribe(channel)` | Subscribe to channel |
| `psubscribe(pattern)` | Subscribe to pattern |

## License

Licensed under either of:

- Apache License, Version 2.0: <https://www.apache.org/licenses/LICENSE-2.0>
- MIT license: <https://opensource.org/licenses/MIT>

at your option.
