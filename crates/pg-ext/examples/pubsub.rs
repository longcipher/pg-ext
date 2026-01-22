//! Pub/Sub example for pg-ext.
//!
//! Demonstrates publishing and subscribing to channels.
//!
//! Run with: `cargo run --example pubsub`

use std::time::Duration;

use pg_ext::{PgExt, PgExtConfig};

#[tokio::main]
async fn main() -> eyre::Result<()> {
    tracing_subscriber::fmt::init();

    let config = PgExtConfig::from_env()?;
    let client = PgExt::new(config.clone()).await?;

    println!("Pub/Sub Example");
    println!("================\n");

    // Create a subscriber
    let subscriber_config = config.clone();
    let subscriber_handle = tokio::spawn(async move {
        let subscriber_client = PgExt::new(subscriber_config)
            .await
            .expect("Failed to connect subscriber");

        let subscription = subscriber_client.subscribe("events");
        let mut stream = subscription
            .start()
            .await
            .expect("Failed to start subscription");

        println!("[Subscriber] Listening on 'events' channel...\n");

        // Receive messages
        for _ in 0..5 {
            match tokio::time::timeout(Duration::from_secs(5), stream.recv()).await {
                Ok(Some(Ok(msg))) => {
                    println!(
                        "[Subscriber] Received on '{}': {}",
                        msg.channel, msg.payload
                    );
                }
                Ok(Some(Err(e))) => {
                    eprintln!("[Subscriber] Error: {}", e);
                    break;
                }
                Ok(None) => {
                    println!("[Subscriber] Stream closed");
                    break;
                }
                Err(_) => {
                    println!("[Subscriber] Timeout waiting for message");
                    break;
                }
            }
        }

        let _ = subscriber_client.shutdown().await;
    });

    // Give subscriber time to connect
    tokio::time::sleep(Duration::from_millis(100)).await;

    // Publish messages
    println!("[Publisher] Sending messages...\n");

    for i in 1..=5 {
        let message = serde_json::json!({
            "event_type": "user_action",
            "event_id": i,
            "data": {
                "user_id": 123,
                "action": format!("action_{}", i)
            }
        });

        client.publish("events", &message).await?;
        println!("[Publisher] Sent event {}", i);

        tokio::time::sleep(Duration::from_millis(200)).await;
    }

    // Wait for subscriber
    let _ = subscriber_handle.await;

    println!("\n[Publisher] Done publishing");

    client.shutdown().await?;
    Ok(())
}
