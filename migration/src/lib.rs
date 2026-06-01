pub use sea_orm_migration::prelude::*;

mod m20220101_000001_create_table;
mod m20231213_114448_fdusd;
mod m20241108_165822_market_data;
mod m20250616_170543_mm_model;
mod m20260423_000001_strategy;
mod m20260430_000001_bitget_enum;
mod m20260501_000001_price_fields;

pub struct Migrator;

#[async_trait::async_trait]
impl MigratorTrait for Migrator {
    fn migrations() -> Vec<Box<dyn MigrationTrait>> {
        vec![
            Box::new(m20220101_000001_create_table::Migration),
            Box::new(m20231213_114448_fdusd::Migration),
            Box::new(m20241108_165822_market_data::Migration),
            Box::new(m20250616_170543_mm_model::Migration),
            Box::new(m20260423_000001_strategy::Migration),
            Box::new(m20260430_000001_bitget_enum::Migration),
            Box::new(m20260501_000001_price_fields::Migration),
        ]
    }
}
