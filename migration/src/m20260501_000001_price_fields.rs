use sea_orm_migration::prelude::*;

#[derive(DeriveMigrationName)]
pub struct Migration;

#[async_trait::async_trait]
impl MigrationTrait for Migration {
    async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        let db = manager.get_connection();

        // 1. Add price tracking columns to mm_order
        db.execute_unprepared(
            "ALTER TABLE mm_order \
             ADD COLUMN IF NOT EXISTS market_price NUMERIC, \
             ADD COLUMN IF NOT EXISTS ref_price NUMERIC, \
             ADD COLUMN IF NOT EXISTS reservation_price NUMERIC, \
             ADD COLUMN IF NOT EXISTS created TIMESTAMP NOT NULL DEFAULT NOW()",
        )
        .await?;

        // 3. Add StrategyMarket fields to market_info
        db.execute_unprepared(
            "ALTER TABLE market_info \
             ADD COLUMN IF NOT EXISTS min_provide_size NUMERIC NOT NULL DEFAULT 0, \
             ADD COLUMN IF NOT EXISTS min_qty_value    NUMERIC NOT NULL DEFAULT 0, \
             ADD COLUMN IF NOT EXISTS maker_fee        NUMERIC NOT NULL DEFAULT 0, \
             ADD COLUMN IF NOT EXISTS taker_fee        NUMERIC NOT NULL DEFAULT 0, \
             ADD COLUMN IF NOT EXISTS qty_precision    INTEGER NOT NULL DEFAULT 8, \
             ADD COLUMN IF NOT EXISTS price_precision  INTEGER NOT NULL DEFAULT 8",
        )
        .await?;

        // 4. Deduplicate market_info rows, then add unique constraint
        db.execute_unprepared(
            "WITH ranked AS ( \
                SELECT id, ROW_NUMBER() OVER ( \
                    PARTITION BY exchange, market_type, name ORDER BY id \
                ) AS rn \
                FROM market_info \
            ) \
            DELETE FROM market_info WHERE id IN (SELECT id FROM ranked WHERE rn > 1)",
        )
        .await?;

        db.execute_unprepared(
            "ALTER TABLE market_info \
             ADD CONSTRAINT uq_market_info_exchange_type_name \
             UNIQUE (exchange, market_type, name)",
        )
        .await?;

        // 5. Create mm_price_log table
        db.execute_unprepared(
            "CREATE TABLE IF NOT EXISTS mm_price_log ( \
                id               SERIAL PRIMARY KEY, \
                strategy_id      INTEGER REFERENCES strategy(id) ON DELETE SET NULL ON UPDATE CASCADE, \
                market_price     NUMERIC, \
                ref_price        NUMERIC, \
                reservation_price NUMERIC, \
                created          TIMESTAMP NOT NULL DEFAULT NOW() \
            )",
        )
        .await?;

        // 6. Seed market_info with all entries from STRATEGY_MARKETS
        db.execute_unprepared(r#"
            INSERT INTO market_info
             (exchange, market_type, name, base_currency, quote_currency,
              price_increment, size_increment, min_provide_size, min_qty_value,
              maker_fee, taker_fee, qty_precision, price_precision)
            VALUES
             -- Binance Spot
             ('binance','spot','BTCTUSD',   'BTC', 'TUSD',  0.01,   0, 0.00001, 5, 0.00075,  0.00075,  5, 2),
             ('binance','spot','BTCUSDT',   'BTC', 'USDT',  0.01,   0, 0.00001, 5, 0.00075,  0.00075,  5, 2),
             ('binance','spot','BTCFDUSD',  'BTC', 'FDUSD', 0.01,   0, 0.00001, 5, 0.0,      0.00075,  5, 2),
             ('binance','spot','BTCUSDC',   'BTC', 'USDC',  0.01,   0, 0.00001, 5, 0.00075,  0.000712, 5, 2),
             ('binance','spot','TUSDUSDT',  'TUSD','USDT',  0.0001, 0, 1,       5, 0.0,      0.0,      0, 4),
             ('binance','spot','FDUSDUSDT', 'FDUSD','USDT', 0.0001, 0, 1,       5, 0.0,      0.0,      0, 4),
             ('binance','spot','FDUSDUSDC', 'FDUSD','USDC', 0.0001, 0, 1,       5, 0.0,      0.0,      0, 4),
             ('binance','spot','SOLFDUSD',  'SOL', 'FDUSD', 0.01,   0, 0.001,   5, 0.0,      0.00075,  3, 2),
             ('binance','spot','LINKFDUSD', 'LINK','FDUSD', 0.01,   0, 0.01,    5, 0.0,      0.00075,  2, 2),
             ('binance','spot','SOLUSDC',   'SOL', 'USDC',  0.01,   0, 0.001,   5, 0.00075,  0.000712, 3, 2),
             ('binance','spot','SOLUSDT',   'SOL', 'USDT',  0.01,   0, 0.001,   5, 0.000712, 0.000712, 3, 2),
             -- Binance Perpetual
             ('binance','perpetual','SOLUSDC', 'SOL','USDC', 0.01, 0, 0.04,    5, 0.0,     0.00036, 2, 2),
             ('binance','perpetual','SOLUSDT', 'SOL','USDT', 0.01, 0, 0.04,    5, 0.0,     0.00036, 2, 2),
             ('binance','perpetual','BTCUSDT', 'BTC','USDT', 0.01, 0, 0.00001, 5, 0.00075, 0.00075, 5, 2),
             -- MEXC Perpetual
             ('mexc','perpetual','SOLUSDT','SOL','USDT', 0.01, 0, 0.01, 1, 0.0, 0.00008, 2, 2),
             ('mexc','perpetual','BTCUSDT','BTC','USDT', 0.01, 0, 0.01, 1, 0.0, 0.00008, 2, 2),
             -- MEXC Spot
             ('mexc','spot','BTCUSDT','BTC','USDT', 0.01, 0, 0.01, 1, 0.0, 0.0, 2, 2),
             ('mexc','spot','SOLUSDT','SOL','USDT', 0.01, 0, 0.01, 1, 0.0, 0.0, 2, 2),
             ('mexc','spot','SOLUSDC','SOL','USDC', 0.01, 0, 0.01, 1, 0.0, 0.0, 2, 2),
             -- KuCoin Spot
             ('ku_coin','spot','SOL-USDT','SOL','USDT', 0.01,  0, 0.01, 1, 0.001,  0.001,  2, 2),
             -- KuCoin Perpetual
             ('ku_coin','perpetual','SOLUSDTM','SOL','USDT', 0.001, 0, 0.01, 1, 0.0002, 0.0006, 8, 8),
             ('ku_coin','perpetual','BTCUSDTM','BTC','USDT', 0.001, 0, 0.01, 1, 0.0002, 0.0006, 8, 8),
             -- Bitget Spot
             ('bitget','spot','SOLUSDT','SOL','USDT', 0.001, 0, 0.01,    1, 0.001,  0.001,  2, 3),
             ('bitget','spot','BTCUSDT','BTC','USDT', 0.1,   0, 0.00001, 1, 0.001,  0.001,  5, 1),
             -- Bitget Perpetual
             ('bitget','perpetual','SOLUSDT','SOL','USDT', 0.001, 0, 0.1,   1, 0.0002, 0.0006, 2, 3),
             ('bitget','perpetual','BTCUSDT','BTC','USDT', 0.1,   0, 0.001, 1, 0.0002, 0.0006, 3, 1)
            ON CONFLICT (exchange, market_type, name) DO UPDATE SET
                base_currency    = EXCLUDED.base_currency,
                quote_currency   = EXCLUDED.quote_currency,
                price_increment  = EXCLUDED.price_increment,
                min_provide_size = EXCLUDED.min_provide_size,
                min_qty_value    = EXCLUDED.min_qty_value,
                maker_fee        = EXCLUDED.maker_fee,
                taker_fee        = EXCLUDED.taker_fee,
                qty_precision    = EXCLUDED.qty_precision,
                price_precision  = EXCLUDED.price_precision
        "#)
        .await?;

        Ok(())
    }

    async fn down(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        let db = manager.get_connection();

        db.execute_unprepared("DROP TABLE IF EXISTS mm_price_log").await?;

        db.execute_unprepared(
            "ALTER TABLE market_info \
             DROP CONSTRAINT IF EXISTS uq_market_info_exchange_type_name, \
             DROP COLUMN IF EXISTS min_provide_size, \
             DROP COLUMN IF EXISTS min_qty_value, \
             DROP COLUMN IF EXISTS maker_fee, \
             DROP COLUMN IF EXISTS taker_fee, \
             DROP COLUMN IF EXISTS qty_precision, \
             DROP COLUMN IF EXISTS price_precision",
        )
        .await?;

        db.execute_unprepared(
            "ALTER TABLE mm_order \
             DROP COLUMN IF EXISTS market_price, \
             DROP COLUMN IF EXISTS ref_price, \
             DROP COLUMN IF EXISTS reservation_price, \
             DROP COLUMN IF EXISTS created",
        )
        .await?;

        // PostgreSQL does not support removing enum values, so the 'bitget'
        // value added to the exchange enum cannot be reverted here.

        Ok(())
    }
}
