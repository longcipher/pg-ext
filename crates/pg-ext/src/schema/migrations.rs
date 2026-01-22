//! Schema migrations for pg-ext tables.

use sqlx::PgPool;

use crate::{
    config::PgExtConfig,
    error::{PgExtError, Result},
};

/// Run all migrations to create pg-ext tables.
///
/// This function is idempotent - it can be run multiple times safely.
///
/// # Errors
///
/// Returns an error if table creation fails.
#[tracing::instrument(skip(pool, config), fields(prefix = %config.table_prefix))]
pub async fn migrate(pool: &PgPool, config: &PgExtConfig) -> Result<()> {
    tracing::info!("Running pg-ext migrations");

    create_kv_table(pool, config).await?;
    create_queue_table(pool, config).await?;
    create_pubsub_overflow_table(pool, config).await?;

    tracing::info!("Migrations completed successfully");
    Ok(())
}

/// Create the key-value table.
async fn create_kv_table(pool: &PgPool, config: &PgExtConfig) -> Result<()> {
    let table_name = config.kv_table();
    let storage_mode = config.storage_mode.as_sql();

    // Create the main table
    sqlx::query(&format!(
        r#"
        CREATE {storage_mode} TABLE IF NOT EXISTS {table_name} (
            key TEXT PRIMARY KEY,
            value JSONB NOT NULL,
            expires_at TIMESTAMPTZ,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )
        "#
    ))
    .execute(pool)
    .await
    .map_err(|e| PgExtError::Migration(format!("Failed to create KV table: {e}")))?;

    // Create index for TTL cleanup (partial index for efficiency)
    sqlx::query(&format!(
        r#"
        CREATE INDEX IF NOT EXISTS idx_{table_name}_expires
            ON {table_name} (expires_at)
            WHERE expires_at IS NOT NULL
        "#
    ))
    .execute(pool)
    .await
    .map_err(|e| PgExtError::Migration(format!("Failed to create expires index: {e}")))?;

    // Create index for pattern matching on keys
    sqlx::query(&format!(
        r#"
        CREATE INDEX IF NOT EXISTS idx_{table_name}_key_pattern
            ON {table_name} (key text_pattern_ops)
        "#
    ))
    .execute(pool)
    .await
    .map_err(|e| PgExtError::Migration(format!("Failed to create key pattern index: {e}")))?;

    tracing::debug!("Created KV table: {}", table_name);
    Ok(())
}

/// Create the queue table.
async fn create_queue_table(pool: &PgPool, config: &PgExtConfig) -> Result<()> {
    let table_name = config.queue_table();
    let storage_mode = config.storage_mode.as_sql();

    // Create the main table
    sqlx::query(&format!(
        r#"
        CREATE {storage_mode} TABLE IF NOT EXISTS {table_name} (
            id BIGSERIAL PRIMARY KEY,
            queue_name TEXT NOT NULL,
            payload JSONB NOT NULL,
            priority INT NOT NULL DEFAULT 0,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            visible_after TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            attempts INT NOT NULL DEFAULT 0,
            max_attempts INT NOT NULL DEFAULT 3
        )
        "#
    ))
    .execute(pool)
    .await
    .map_err(|e| PgExtError::Migration(format!("Failed to create queue table: {e}")))?;

    // Create composite index for efficient pop operations
    sqlx::query(&format!(
        r#"
        CREATE INDEX IF NOT EXISTS idx_{table_name}_pop
            ON {table_name} (queue_name, priority DESC, id ASC)
        "#
    ))
    .execute(pool)
    .await
    .map_err(|e| PgExtError::Migration(format!("Failed to create pop index: {e}")))?;

    // Create index for cleanup operations
    sqlx::query(&format!(
        r#"
        CREATE INDEX IF NOT EXISTS idx_{table_name}_created
            ON {table_name} (created_at)
        "#
    ))
    .execute(pool)
    .await
    .map_err(|e| PgExtError::Migration(format!("Failed to create created_at index: {e}")))?;

    tracing::debug!("Created queue table: {}", table_name);
    Ok(())
}

/// Create the pubsub overflow table for large payloads.
async fn create_pubsub_overflow_table(pool: &PgPool, config: &PgExtConfig) -> Result<()> {
    let table_name = config.pubsub_overflow_table();
    let storage_mode = config.storage_mode.as_sql();

    // Create the main table
    sqlx::query(&format!(
        r#"
        CREATE {storage_mode} TABLE IF NOT EXISTS {table_name} (
            id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
            channel TEXT NOT NULL,
            payload JSONB NOT NULL,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )
        "#
    ))
    .execute(pool)
    .await
    .map_err(|e| PgExtError::Migration(format!("Failed to create pubsub overflow table: {e}")))?;

    // Create index for cleanup operations
    sqlx::query(&format!(
        r#"
        CREATE INDEX IF NOT EXISTS idx_{table_name}_created
            ON {table_name} (created_at)
        "#
    ))
    .execute(pool)
    .await
    .map_err(|e| {
        PgExtError::Migration(format!(
            "Failed to create pubsub overflow created_at index: {e}"
        ))
    })?;

    tracing::debug!("Created pubsub overflow table: {}", table_name);
    Ok(())
}
