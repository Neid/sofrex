use sea_orm_migration::prelude::*;

#[derive(DeriveMigrationName)]
pub struct Migration;

// ALTER TYPE ... ADD VALUE cannot be used in the same transaction as the new
// value, and a zombie pg_enum row from a previously aborted transaction makes
// the IF NOT EXISTS a no-op — leaving the label permanently "unsafe".
// Recreating the type from scratch avoids both problems: CREATE TYPE AS ENUM
// values are never subject to the unsafe-new-value check.

#[async_trait::async_trait]
impl MigrationTrait for Migration {
    async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        let db = manager.get_connection();

        db.execute_unprepared(
            "ALTER TYPE exchange RENAME TO exchange_v1",
        ).await?;

        db.execute_unprepared(
            "CREATE TYPE exchange AS ENUM ('binance', 'bitget', 'hyperliquid', 'ku_coin', 'mexc')",
        ).await?;

        db.execute_unprepared(
            "ALTER TABLE market_info \
             ALTER COLUMN exchange TYPE exchange \
             USING exchange::text::exchange",
        ).await?;

        db.execute_unprepared(
            "DROP TYPE exchange_v1",
        ).await?;

        Ok(())
    }

    async fn down(&self, _manager: &SchemaManager) -> Result<(), DbErr> {
        // Removing 'bitget' from the enum would require another type recreation
        // and would fail if any market_info rows reference 'bitget'.
        Ok(())
    }
}
