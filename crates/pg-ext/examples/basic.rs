//! Basic usage example for pg-ext.
//!
//! Run with: `cargo run --example basic`
//!
//! Requires DATABASE_URL environment variable to be set.

use std::time::Duration;

use pg_ext::{PgExt, PgExtConfig, StorageMode};

#[tokio::main]
async fn main() -> eyre::Result<()> {
    // Initialize tracing
    tracing_subscriber::fmt::init();

    // Create configuration
    let config = PgExtConfig::from_env()?
        .storage_mode(StorageMode::Unlogged)
        .pool_size(10);

    // Connect to PostgreSQL
    println!("Connecting to PostgreSQL...");
    let client = PgExt::new(config).await?;
    println!("Connected!");

    // =========================================================================
    // Key-Value Operations
    // =========================================================================
    println!("\n--- Key-Value Operations ---");

    // Set a simple value
    client.set("greeting", "Hello, World!").await?;
    println!("SET greeting = 'Hello, World!'");

    // Get the value
    let value: Option<String> = client.get("greeting").await?;
    println!("GET greeting = {:?}", value);

    // Set with TTL
    client
        .set_ex("temp_key", "expires soon", Duration::from_secs(60))
        .await?;
    println!("SETEX temp_key 60 'expires soon'");

    // Check TTL
    let ttl = client.ttl("temp_key").await?;
    println!("TTL temp_key = {:?}", ttl);

    // Set a JSON object
    let user = serde_json::json!({
        "id": 1,
        "name": "Alice",
        "email": "alice@example.com"
    });
    client.set("user:1", &user).await?;
    println!("SET user:1 = {}", user);

    // Get the JSON object
    let retrieved: Option<serde_json::Value> = client.get("user:1").await?;
    println!("GET user:1 = {:?}", retrieved);

    // Increment a counter
    let count = client.incr("page_views").await?;
    println!("INCR page_views = {}", count);

    let count = client.incr_by("page_views", 10).await?;
    println!("INCRBY page_views 10 = {}", count);

    // Check existence
    let exists = client.exists("greeting").await?;
    println!("EXISTS greeting = {}", exists);

    // Pattern matching
    let keys = client.keys("user:*").await?;
    println!("KEYS user:* = {:?}", keys);

    // Batch operations
    client
        .mset(&[("batch:1", "one"), ("batch:2", "two"), ("batch:3", "three")])
        .await?;
    println!("MSET batch:1 'one' batch:2 'two' batch:3 'three'");

    let values: Vec<Option<String>> = client.mget(&["batch:1", "batch:2", "batch:3"]).await?;
    println!("MGET batch:1 batch:2 batch:3 = {:?}", values);

    // Delete
    let deleted = client.del("greeting").await?;
    println!("DEL greeting = {}", deleted);

    // =========================================================================
    // Queue Operations
    // =========================================================================
    println!("\n--- Queue Operations ---");

    // Push to queue
    let id = client
        .rpush("jobs", serde_json::json!({"task": "process_1"}))
        .await?;
    println!("RPUSH jobs {{task: process_1}} = {}", id);

    client
        .rpush("jobs", serde_json::json!({"task": "process_2"}))
        .await?;
    client
        .rpush("jobs", serde_json::json!({"task": "process_3"}))
        .await?;
    println!("Added 2 more jobs to queue");

    // Check queue length
    let len = client.llen("jobs").await?;
    println!("LLEN jobs = {}", len);

    // Peek at queue contents
    let items: Vec<serde_json::Value> = client.lrange("jobs", 0, -1).await?;
    println!("LRANGE jobs 0 -1 = {:?}", items);

    // Pop from queue
    let job: Option<serde_json::Value> = client.lpop("jobs").await?;
    println!("LPOP jobs = {:?}", job);

    // Push with priority
    client
        .rpush_priority("priority_jobs", serde_json::json!({"task": "low"}), 0)
        .await?;
    client
        .rpush_priority("priority_jobs", serde_json::json!({"task": "high"}), 10)
        .await?;
    println!("Added low and high priority jobs");

    // High priority job comes out first
    let job: Option<serde_json::Value> = client.lpop("priority_jobs").await?;
    println!("LPOP priority_jobs = {:?} (should be 'high')", job);

    // =========================================================================
    // Cleanup
    // =========================================================================
    println!("\n--- Cleanup ---");

    // Graceful shutdown
    client.shutdown().await?;
    println!("Client shut down successfully");

    Ok(())
}
