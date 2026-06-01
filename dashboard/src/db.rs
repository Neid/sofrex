use anyhow::Result;
use sqlx::postgres::PgPoolOptions;
use sqlx::PgPool;

pub type DbPool = PgPool;

pub async fn connect(database_url: &str) -> Result<DbPool> {
    let pool = PgPoolOptions::new()
        .max_connections(5)
        .connect(database_url)
        .await?;
    Ok(pool)
}

#[derive(sqlx::FromRow, Debug, Clone)]
pub struct KnownStrategy {
    pub id:        i32,
    pub name:      String,
    pub grpc_addr: Option<String>,
}

/// Find a strategy by exact name match (case-insensitive).
pub async fn find_strategy_by_name(pool: &DbPool, name: &str) -> Result<Option<KnownStrategy>> {
    let row = sqlx::query_as(
        "SELECT id, name, grpc_addr FROM strategy WHERE lower(name) = lower($1) LIMIT 1",
    )
    .bind(name)
    .fetch_optional(pool)
    .await?;
    Ok(row)
}

/// Find a strategy whose grpc_addr exactly matches the given address.
pub async fn find_strategy_by_addr(pool: &DbPool, grpc_addr: &str) -> Result<Option<KnownStrategy>> {
    let row = sqlx::query_as(
        "SELECT id, name, grpc_addr FROM strategy WHERE grpc_addr = $1 LIMIT 1",
    )
    .bind(grpc_addr)
    .fetch_optional(pool)
    .await?;
    Ok(row)
}

/// Look up a strategy for a connection: prefer name match (tab label == strategy name),
/// fall back to grpc_addr match. This avoids returning the wrong strategy when multiple
/// strategies share the same gRPC address.
pub async fn find_strategy_for_connection(
    pool: &DbPool,
    label: &str,
    grpc_addr: &str,
) -> Result<Option<KnownStrategy>> {
    if let Some(s) = find_strategy_by_name(pool, label).await? {
        return Ok(Some(s));
    }
    find_strategy_by_addr(pool, grpc_addr).await
}

/// Fetch all strategies from the DB that have a gRPC address configured.
pub async fn fetch_strategies(pool: &DbPool) -> Result<Vec<KnownStrategy>> {
    let rows: Vec<KnownStrategy> = sqlx::query_as(
        "SELECT id, name, grpc_addr FROM strategy WHERE grpc_addr IS NOT NULL ORDER BY name",
    )
    .fetch_all(pool)
    .await?;
    Ok(rows)
}
