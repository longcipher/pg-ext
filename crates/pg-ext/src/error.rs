//! Error types for pg-ext operations.

use thiserror::Error;

/// Error type for pg-ext operations.
#[derive(Debug, Error)]
pub enum PgExtError {
    /// Database connection or query error.
    #[error("Database error: {0}")]
    Database(#[from] sqlx::Error),

    /// JSON serialization/deserialization error.
    #[error("Serialization error: {0}")]
    Serialization(#[from] serde_json::Error),

    /// Key was not found in the store.
    #[error("Key not found: {0}")]
    KeyNotFound(String),

    /// Queue is empty.
    #[error("Queue is empty: {0}")]
    QueueEmpty(String),

    /// Invalid key pattern provided.
    #[error("Invalid key pattern: {0}")]
    InvalidPattern(String),

    /// Payload exceeds maximum size limit.
    #[error("Payload too large: {size} bytes (max: {max})")]
    PayloadTooLarge {
        /// Actual size of the payload.
        size: usize,
        /// Maximum allowed size.
        max: usize,
    },

    /// Configuration error.
    #[error("Configuration error: {0}")]
    Config(String),

    /// Schema migration error.
    #[error("Migration error: {0}")]
    Migration(String),

    /// Channel subscription error.
    #[error("Subscription error: {0}")]
    Subscription(String),

    /// PostgreSQL listener error.
    #[error("Listener error: {0}")]
    PgListener(String),

    /// Value is not a valid number for increment/decrement operations.
    #[error("Value is not a number: {0}")]
    NotANumber(String),

    /// Operation was cancelled.
    #[error("Operation cancelled")]
    Cancelled,
}

/// Result type alias for pg-ext operations.
pub type Result<T> = std::result::Result<T, PgExtError>;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_error_display() {
        let err = PgExtError::KeyNotFound("my_key".to_string());
        assert_eq!(err.to_string(), "Key not found: my_key");

        let err = PgExtError::PayloadTooLarge {
            size: 10000,
            max: 8000,
        };
        assert_eq!(
            err.to_string(),
            "Payload too large: 10000 bytes (max: 8000)"
        );
    }

    #[test]
    fn test_from_serde_error() {
        let json_err = serde_json::from_str::<i32>("invalid").unwrap_err();
        let pg_err: PgExtError = json_err.into();
        assert!(matches!(pg_err, PgExtError::Serialization(_)));
    }
}
