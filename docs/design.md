# pg-ext Design Specification

A high-performance, Redis-like interface on top of PostgreSQL, providing Key-Value storage, Queue operations, and Pub/Sub capabilities with minimal overhead.

## 1. Project Goals

### Primary Objectives

- Provide a Redis-compatible API for applications already using PostgreSQL
- Minimize infrastructure complexity by eliminating the need for a separate Redis instance
- Achieve competitive performance through PostgreSQL-specific optimizations
- Maintain production-grade reliability with proper error handling and observability

### Non-Goals

- Full Redis command compatibility (only core operations)
- Replacing Redis in high-frequency trading or sub-millisecond latency scenarios
- Supporting PostgreSQL versions below 14

## 2. Core Architecture

### 2.1 Crate Structure

```text
pg-ext/
├── Cargo.toml
├── src/
│   ├── lib.rs              # Public API exports
│   ├── client.rs           # PgExt main client
│   ├── config.rs           # Configuration types
│   ├── error.rs            # Error types (thiserror)
│   ├── kv/
│   │   ├── mod.rs          # Key-Value module
│   │   ├── store.rs        # KV operations
│   │   └── ttl.rs          # TTL background worker
│   ├── queue/
│   │   ├── mod.rs          # Queue module
│   │   └── ops.rs          # Queue operations
│   ├── pubsub/
│   │   ├── mod.rs          # Pub/Sub module
│   │   ├── publisher.rs    # Publish operations
│   │   └── subscriber.rs   # Subscribe stream
│   ├── schema/
│   │   ├── mod.rs          # Schema management
│   │   └── migrations.rs   # Table creation/migration
│   └── telemetry.rs        # OpenTelemetry integration
├── benches/
│   └── benchmarks.rs       # Criterion benchmarks
└── tests/
    └── integration/        # Integration tests
```

### 2.2 Storage Strategy

#### UNLOGGED Tables Mode (Default)

- **Use Case:** Maximum performance, data loss acceptable on crash
- **Implementation:** All tables created with `UNLOGGED` keyword
- **Trade-off:** ~2-5x faster writes, no WAL overhead, data lost on crash

#### LOGGED Tables Mode (Optional)

- **Use Case:** Durability required, still want Redis-like API
- **Implementation:** Standard PostgreSQL tables with ACID guarantees
- **Trade-off:** Slower writes but full crash recovery

```rust
#[derive(Debug, Clone, Copy, Default)]
pub enum StorageMode {
    #[default]
    Unlogged,
    Logged,
}
```

### 2.3 Connection Management

Using `sqlx` with the following strategy:

- **Pool Size:** Configurable, default to `num_cpus * 4`
- **Connection Timeout:** 5 seconds default
- **Idle Timeout:** 10 minutes default
- **All Queries:** Use prepared statements via `sqlx::query_as`

## 3. Component Design

### 3.1 Key-Value Store

#### Schema

```sql
CREATE {UNLOGGED} TABLE IF NOT EXISTS pg_ext_kv (
    key TEXT PRIMARY KEY,
    value JSONB NOT NULL,
    expires_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Partial index for TTL cleanup efficiency
CREATE INDEX IF NOT EXISTS idx_pg_ext_kv_expires 
    ON pg_ext_kv (expires_at) 
    WHERE expires_at IS NOT NULL;

-- Index for key prefix queries (LIKE 'prefix%')
CREATE INDEX IF NOT EXISTS idx_pg_ext_kv_key_pattern 
    ON pg_ext_kv (key text_pattern_ops);
```

#### Operations

| Operation | SQL Strategy | Notes |
|-----------|--------------|-------|
| `SET` | `INSERT ... ON CONFLICT DO UPDATE` | Upsert with TTL |
| `GET` | `SELECT ... WHERE expires_at IS NULL OR expires_at > NOW()` | Auto-filter expired |
| `DEL` | `DELETE ... RETURNING` | Return success indicator |
| `EXISTS` | `SELECT 1 ... LIMIT 1` | Efficient existence check |
| `EXPIRE` | `UPDATE ... SET expires_at` | Update TTL |
| `TTL` | `SELECT expires_at - NOW()` | Return remaining time |
| `KEYS` | `SELECT key WHERE key LIKE $1` | Pattern matching |
| `INCR/DECR` | `UPDATE ... SET value = value + 1` | Atomic increment |
| `MGET` | `SELECT ... WHERE key = ANY($1)` | Batch get |
| `MSET` | `INSERT ... VALUES ... ON CONFLICT` | Batch upsert |

#### TTL Background Worker

```rust
pub struct TtlWorker {
    pool: PgPool,
    interval: Duration,        // Default: 1 second
    batch_size: i64,           // Default: 1000
    shutdown: CancellationToken,
}
```

- Runs `DELETE` in batches to avoid long-running transactions
- Uses `LIMIT` to prevent vacuum pressure
- Respects graceful shutdown via `CancellationToken`

### 3.2 Queue System

#### Schema

```sql
CREATE {UNLOGGED} TABLE IF NOT EXISTS pg_ext_queue (
    id BIGSERIAL PRIMARY KEY,
    queue_name TEXT NOT NULL,
    payload JSONB NOT NULL,
    priority INT NOT NULL DEFAULT 0,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    visible_after TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    attempts INT NOT NULL DEFAULT 0,
    max_attempts INT NOT NULL DEFAULT 3
);

-- Composite index for efficient queue operations
CREATE INDEX IF NOT EXISTS idx_pg_ext_queue_pop 
    ON pg_ext_queue (queue_name, priority DESC, id ASC) 
    WHERE visible_after <= NOW();

-- Index for cleanup of completed items
CREATE INDEX IF NOT EXISTS idx_pg_ext_queue_created 
    ON pg_ext_queue (created_at);
```

#### Operations

| Operation | Description | SQL Strategy |
|-----------|-------------|--------------|
| `LPUSH` | Add to queue head | `INSERT` with low ID (not recommended) |
| `RPUSH` | Add to queue tail | `INSERT` (natural order) |
| `LPOP` | Pop from head | `FOR UPDATE SKIP LOCKED` with `ORDER BY id ASC` |
| `RPOP` | Pop from tail | `FOR UPDATE SKIP LOCKED` with `ORDER BY id DESC` |
| `LLEN` | Queue length | `SELECT COUNT(*)` |
| `LRANGE` | Get range | `SELECT ... OFFSET ... LIMIT` |

#### Pop Operation with Skip Locked

```sql
DELETE FROM pg_ext_queue
WHERE id = (
    SELECT id FROM pg_ext_queue
    WHERE queue_name = $1
      AND visible_after <= NOW()
      AND attempts < max_attempts
    ORDER BY priority DESC, id ASC
    FOR UPDATE SKIP LOCKED
    LIMIT 1
)
RETURNING payload;
```

#### Advanced Queue Features

1. **Delayed Messages:** Set `visible_after` to future timestamp
2. **Priority Queues:** Use `priority` column (higher = more urgent)
3. **Retry Logic:** Increment `attempts`, set `visible_after` for backoff
4. **Dead Letter Queue:** Move failed items after `max_attempts`

### 3.3 Pub/Sub System

#### Mechanism

Uses PostgreSQL `LISTEN/NOTIFY`:

- **Payload Limit:** 8000 bytes (PostgreSQL constraint)
- **Large Payload Strategy:** Store in temporary table, notify only ID

#### Schema for Large Payloads

```sql
CREATE {UNLOGGED} TABLE IF NOT EXISTS pg_ext_pubsub_overflow (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    channel TEXT NOT NULL,
    payload JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Cleanup index
CREATE INDEX IF NOT EXISTS idx_pg_ext_pubsub_overflow_created 
    ON pg_ext_pubsub_overflow (created_at);
```

#### Publish Flow

```rust
async fn publish(&self, channel: &str, payload: &[u8]) -> Result<()> {
    if payload.len() <= 7900 {
        // Direct notify
        sqlx::query("SELECT pg_notify($1, $2)")
            .bind(channel)
            .bind(payload)
            .execute(&self.pool)
            .await?;
    } else {
        // Store and notify ID
        let id = self.store_overflow(channel, payload).await?;
        let msg = format!("__overflow__:{}", id);
        sqlx::query("SELECT pg_notify($1, $2)")
            .bind(channel)
            .bind(&msg)
            .execute(&self.pool)
            .await?;
    }
    Ok(())
}
```

#### Subscribe Flow

```rust
pub fn subscribe(&self, channel: &str) -> impl Stream<Item = Result<Message>> {
    // Uses dedicated connection with LISTEN
    // Yields Message { channel, payload, timestamp }
    // Automatically fetches overflow payloads
}
```

## 4. Public API

### 4.1 Configuration

```rust
#[derive(Debug, Clone)]
pub struct PgExtConfig {
    /// PostgreSQL connection URL
    pub database_url: String,

    /// Storage mode (unlogged vs logged tables)
    pub storage_mode: StorageMode,

    /// Connection pool size (default: num_cpus * 4)
    pub pool_size: u32,

    /// TTL cleanup interval (default: 1 second)
    pub ttl_cleanup_interval: Duration,

    /// TTL cleanup batch size (default: 1000)
    pub ttl_cleanup_batch_size: i64,

    /// Table name prefix (default: "pg_ext")
    pub table_prefix: String,

    /// Enable schema auto-migration (default: true)
    pub auto_migrate: bool,
}
```

### 4.2 Main Client

```rust
pub struct PgExt {
    pool: PgPool,
    config: PgExtConfig,
    ttl_worker: Option<JoinHandle<()>>,
    shutdown: CancellationToken,
}

impl PgExt {
    /// Create new client and connect to PostgreSQL
    pub async fn new(config: PgExtConfig) -> Result<Self>;

    /// Create with default config from DATABASE_URL env var
    pub async fn from_env() -> Result<Self>;

    /// Get reference to underlying pool
    pub fn pool(&self) -> &PgPool;

    /// Graceful shutdown
    pub async fn shutdown(self) -> Result<()>;
}
```

### 4.3 Key-Value Operations

```rust
impl PgExt {
    // Basic Operations
    pub async fn set<V: Serialize>(&self, key: &str, value: V) -> Result<()>;
    pub async fn set_ex<V: Serialize>(&self, key: &str, value: V, ttl: Duration) -> Result<()>;
    pub async fn set_nx<V: Serialize>(&self, key: &str, value: V) -> Result<bool>;
    pub async fn get<V: DeserializeOwned>(&self, key: &str) -> Result<Option<V>>;
    pub async fn del(&self, key: &str) -> Result<bool>;
    pub async fn exists(&self, key: &str) -> Result<bool>;

    // TTL Operations
    pub async fn expire(&self, key: &str, ttl: Duration) -> Result<bool>;
    pub async fn persist(&self, key: &str) -> Result<bool>;
    pub async fn ttl(&self, key: &str) -> Result<Option<Duration>>;

    // Atomic Operations
    pub async fn incr(&self, key: &str) -> Result<i64>;
    pub async fn incr_by(&self, key: &str, delta: i64) -> Result<i64>;
    pub async fn decr(&self, key: &str) -> Result<i64>;

    // Batch Operations
    pub async fn mget<V: DeserializeOwned>(&self, keys: &[&str]) -> Result<Vec<Option<V>>>;
    pub async fn mset<V: Serialize>(&self, pairs: &[(&str, V)]) -> Result<()>;
    pub async fn keys(&self, pattern: &str) -> Result<Vec<String>>;
}
```

### 4.4 Queue Operations

```rust
impl PgExt {
    // Basic Queue
    pub async fn rpush<V: Serialize>(&self, queue: &str, value: V) -> Result<i64>;
    pub async fn lpush<V: Serialize>(&self, queue: &str, value: V) -> Result<i64>;
    pub async fn lpop<V: DeserializeOwned>(&self, queue: &str) -> Result<Option<V>>;
    pub async fn rpop<V: DeserializeOwned>(&self, queue: &str) -> Result<Option<V>>;
    pub async fn llen(&self, queue: &str) -> Result<i64>;
    pub async fn lrange<V: DeserializeOwned>(&self, queue: &str, start: i64, stop: i64) -> Result<Vec<V>>;

    // Advanced Queue
    pub async fn rpush_delayed<V: Serialize>(&self, queue: &str, value: V, delay: Duration) -> Result<i64>;
    pub async fn rpush_priority<V: Serialize>(&self, queue: &str, value: V, priority: i32) -> Result<i64>;
}
```

### 4.5 Pub/Sub Operations

```rust
impl PgExt {
    pub async fn publish<V: Serialize>(&self, channel: &str, message: V) -> Result<()>;
    pub async fn subscribe(&self, channel: &str) -> Result<Subscription>;
    pub async fn psubscribe(&self, pattern: &str) -> Result<Subscription>;
}

pub struct Subscription {
    // Implements Stream<Item = Result<Message>>
}

pub struct Message {
    pub channel: String,
    pub payload: Vec<u8>,
    pub timestamp: OffsetDateTime,
}
```

## 5. Error Handling

```rust
#[derive(Debug, thiserror::Error)]
pub enum PgExtError {
    #[error("Database connection error: {0}")]
    Connection(#[from] sqlx::Error),

    #[error("Serialization error: {0}")]
    Serialization(#[from] serde_json::Error),

    #[error("Key not found: {0}")]
    KeyNotFound(String),

    #[error("Queue empty: {0}")]
    QueueEmpty(String),

    #[error("Invalid key pattern: {0}")]
    InvalidPattern(String),

    #[error("Payload too large: {size} bytes (max: {max})")]
    PayloadTooLarge { size: usize, max: usize },

    #[error("Configuration error: {0}")]
    Config(String),

    #[error("Migration error: {0}")]
    Migration(String),
}

pub type Result<T> = std::result::Result<T, PgExtError>;
```

## 6. Observability

### 6.1 Metrics (OpenTelemetry)

| Metric | Type | Labels | Description |
|--------|------|--------|-------------|
| `pg_ext_operation_duration_seconds` | Histogram | `operation`, `result` | Operation latency |
| `pg_ext_operation_total` | Counter | `operation`, `result` | Operation count |
| `pg_ext_pool_connections` | Gauge | `state` | Pool connection states |
| `pg_ext_ttl_cleaned_total` | Counter | - | TTL cleanup count |
| `pg_ext_queue_depth` | Gauge | `queue_name` | Queue length |
| `pg_ext_pubsub_messages_total` | Counter | `channel`, `direction` | Pub/Sub message count |

### 6.2 Tracing

All operations emit tracing spans with:

- Operation name
- Key/Queue/Channel name
- Duration
- Result status

```rust
#[tracing::instrument(skip(self, value), fields(key = %key))]
pub async fn set<V: Serialize>(&self, key: &str, value: V) -> Result<()> {
    // ...
}
```

## 7. Performance Optimizations

### 7.1 Query Optimizations

1. **Prepared Statements:** All queries use `sqlx::query_as` (auto-prepared)
2. **Batch Operations:** Use `UNNEST` for multi-value inserts
3. **Connection Reuse:** Aggressive pooling with keep-alive
4. **Index Usage:** Ensure all queries hit indexes (use `EXPLAIN ANALYZE`)

### 7.2 PostgreSQL Tuning Recommendations

```sql
-- For UNLOGGED tables with high write volume
ALTER TABLE pg_ext_kv SET (autovacuum_vacuum_scale_factor = 0.01);
ALTER TABLE pg_ext_kv SET (autovacuum_analyze_scale_factor = 0.005);

ALTER TABLE pg_ext_queue SET (autovacuum_vacuum_scale_factor = 0.01);
ALTER TABLE pg_ext_queue SET (autovacuum_vacuum_cost_delay = 0);

-- Connection settings
SET synchronous_commit = 'off';  -- For unlogged tables, already no WAL
SET work_mem = '64MB';           -- For sort operations
```

### 7.3 Unix Domain Sockets

For local PostgreSQL, prefer Unix sockets:

```rust
// In connection URL
"postgres:///dbname?host=/var/run/postgresql"
```

## 8. Benchmark Strategy

### 8.1 Setup

```rust
// benches/benchmarks.rs using criterion
use criterion::{criterion_group, criterion_main, Criterion, BenchmarkId};
```

### 8.2 Test Scenarios

| Scenario | Description | Expected Winner |
|----------|-------------|-----------------|
| Single-threaded SET/GET | 10K ops, 1 connection | Redis (no disk I/O) |
| Concurrent Queue | 100 workers, pop operations | pg-ext (multi-core) |
| Mixed Workload | 70% read, 20% write, 10% queue | pg-ext (stable p99) |
| Large Payloads | 1MB JSON blobs | pg-ext (JSONB efficiency) |
| Pub/Sub Fanout | 1 publisher, 100 subscribers | Redis (optimized) |

### 8.3 Metrics to Capture

- Average latency (ms)
- p50, p95, p99 latency
- Throughput (ops/sec)
- Memory usage
- CPU utilization

## 9. Testing Strategy

### 9.1 Unit Tests

- Each module has `#[cfg(test)] mod tests`
- Mock database interactions where possible
- Test error conditions and edge cases

### 9.2 Integration Tests

- Require running PostgreSQL (Docker in CI)
- Test full operation flows
- Test concurrent access patterns
- Test failure and recovery scenarios

### 9.3 Property-Based Tests

Using `proptest` or `quickcheck`:

- Key/value serialization roundtrip
- Queue ordering guarantees
- TTL expiration accuracy

## 10. Production Checklist

### Before Release

- [ ] All tests passing
- [ ] Benchmark results documented
- [ ] Schema migrations tested
- [ ] Error messages are clear
- [ ] Logging is comprehensive
- [ ] Metrics are working
- [ ] Documentation complete
- [ ] Examples provided

### Deployment Recommendations

1. Use connection pooler (PgBouncer) for high connection counts
2. Configure appropriate `autovacuum` settings
3. Monitor `pg_stat_user_tables` for bloat
4. Set up alerting on queue depth metrics
5. Use read replicas for `GET` operations if needed

## 11. Future Considerations

- **Cluster Support:** Automatic failover with `pg_ext` state
- **Lua Scripting:** PostgreSQL PL/pgSQL equivalent
- **Streams:** Redis Streams-like functionality using `pg_ext_queue` with cursors
- **Distributed Locks:** Using `pg_advisory_lock`
- **Rate Limiting:** Token bucket implementation on top of KV store
