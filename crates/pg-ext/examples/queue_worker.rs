//! Queue worker example for pg-ext.
//!
//! Demonstrates concurrent workers processing jobs from a queue.
//!
//! Run with: `cargo run --example queue_worker`

use std::time::Duration;

use pg_ext::{PgExt, PgExtConfig};

#[tokio::main]
async fn main() -> eyre::Result<()> {
    tracing_subscriber::fmt::init();

    let config = PgExtConfig::from_env()?;
    let client = PgExt::new(config).await?;

    println!("Queue Worker Example");
    println!("====================\n");

    // Add some jobs to the queue
    println!("Adding jobs to queue...");
    for i in 1..=10 {
        let job = serde_json::json!({
            "job_id": i,
            "task": format!("Task {}", i),
            "created_at": chrono::Utc::now().to_rfc3339()
        });
        client.rpush("work_queue", &job).await?;
    }
    println!("Added 10 jobs to 'work_queue'\n");

    // Spawn multiple workers
    let num_workers = 3;
    let mut handles = Vec::new();

    for worker_id in 1..=num_workers {
        let worker_config = PgExtConfig::from_env()?;
        let handle = tokio::spawn(async move {
            let worker_client = PgExt::new(worker_config).await.expect("Failed to connect");
            worker_loop(worker_id, &worker_client).await;
            let _ = worker_client.shutdown().await;
        });
        handles.push(handle);
    }

    println!("Started {} workers\n", num_workers);

    // Wait for all workers to finish
    for handle in handles {
        let _ = handle.await;
    }

    // Check remaining items
    let remaining = client.llen("work_queue").await?;
    println!("\nRemaining items in queue: {}", remaining);

    client.shutdown().await?;
    Ok(())
}

async fn worker_loop(worker_id: i32, client: &PgExt) {
    let mut processed = 0;

    loop {
        // Try to pop a job from the queue
        match client.lpop::<serde_json::Value>("work_queue").await {
            Ok(Some(job)) => {
                processed += 1;
                println!(
                    "[Worker {}] Processing job: {}",
                    worker_id,
                    job.get("task")
                        .and_then(|t| t.as_str())
                        .unwrap_or("unknown")
                );

                // Simulate work
                tokio::time::sleep(Duration::from_millis(100)).await;

                println!(
                    "[Worker {}] Completed job {}",
                    worker_id,
                    job.get("job_id").and_then(|id| id.as_i64()).unwrap_or(0)
                );
            }
            Ok(None) => {
                // Queue is empty
                println!(
                    "[Worker {}] Queue empty. Processed {} jobs total.",
                    worker_id, processed
                );
                break;
            }
            Err(e) => {
                eprintln!("[Worker {}] Error: {}", worker_id, e);
                break;
            }
        }
    }
}
