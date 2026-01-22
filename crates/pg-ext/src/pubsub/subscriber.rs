//! Subscriber implementation with streaming support.

use serde::de::DeserializeOwned;
use sqlx::{PgPool, postgres::PgListener};
use tokio_util::sync::CancellationToken;

use crate::{
    config::PgExtConfig,
    error::{PgExtError, Result},
    pubsub::publisher::{Publisher, extract_overflow_id, is_overflow_reference},
};

/// A message received from a channel.
#[derive(Debug, Clone)]
pub struct Message {
    /// The channel this message was received on.
    pub channel: String,
    /// The raw payload string.
    pub payload: String,
}

impl Message {
    /// Deserialize the message payload to a typed value.
    ///
    /// # Errors
    ///
    /// Returns an error if deserialization fails.
    pub fn deserialize<T: DeserializeOwned>(&self) -> Result<T> {
        let value = serde_json::from_str(&self.payload)?;
        Ok(value)
    }
}

/// An active subscription to one or more channels.
pub struct Subscription {
    channels: Vec<String>,
    pool: PgPool,
    config: PgExtConfig,
    shutdown: CancellationToken,
}

impl Subscription {
    /// Create a new subscription.
    pub(crate) fn new(
        channels: Vec<String>,
        pool: PgPool,
        config: PgExtConfig,
        shutdown: CancellationToken,
    ) -> Self {
        Self {
            channels,
            pool,
            config,
            shutdown,
        }
    }

    /// Start receiving messages from the subscribed channels.
    ///
    /// Returns a stream of messages that can be consumed with `while let Some(msg) = stream.recv().await`.
    ///
    /// # Errors
    ///
    /// Returns an error if the subscription fails to start.
    pub async fn start(self) -> Result<MessageStream> {
        let mut listener = PgListener::connect_with(&self.pool).await?;

        // Subscribe to all channels
        for channel in &self.channels {
            listener.listen(channel).await?;
        }

        tracing::debug!(channels = ?self.channels, "Started subscription");

        Ok(MessageStream {
            listener,
            pool: self.pool,
            config: self.config,
            shutdown: self.shutdown,
        })
    }
}

/// A stream of messages from subscribed channels.
pub struct MessageStream {
    listener: PgListener,
    pool: PgPool,
    config: PgExtConfig,
    shutdown: CancellationToken,
}

impl MessageStream {
    /// Receive the next message from the stream.
    ///
    /// Returns `None` if the subscription is closed.
    pub async fn recv(&mut self) -> Option<Result<Message>> {
        loop {
            tokio::select! {
                biased;

                _ = self.shutdown.cancelled() => {
                    tracing::debug!("Subscription cancelled by shutdown");
                    return None;
                }

                notification = self.listener.recv() => {
                    match notification {
                        Ok(notif) => {
                            let channel = notif.channel().to_string();
                            let mut payload = notif.payload().to_string();

                            // Check if this is an overflow reference and fetch full payload
                            if is_overflow_reference(&payload)
                                && let Some(id) = extract_overflow_id(&payload)
                            {
                                let publisher = Publisher::new(&self.pool, &self.config);
                                match publisher.get_overflow(id).await {
                                    Ok(Some(full_payload)) => {
                                        payload = full_payload;
                                    }
                                    Ok(None) => {
                                        tracing::warn!(id = %id, "Overflow payload not found");
                                        continue;
                                    }
                                    Err(e) => {
                                        return Some(Err(e));
                                    }
                                }
                            }

                            return Some(Ok(Message { channel, payload }));
                        }
                        Err(e) => {
                            tracing::warn!(error = %e, "Subscription error");
                            return Some(Err(PgExtError::PgListener(e.to_string())));
                        }
                    }
                }
            }
        }
    }
}
