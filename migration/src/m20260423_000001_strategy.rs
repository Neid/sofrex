use sea_orm_migration::prelude::*;

use crate::m20250616_170543_mm_model::MmOrder as MmOrderPrev;

#[derive(DeriveMigrationName)]
pub struct Migration;

#[derive(Iden)]
pub enum Strategy {
    Table,
    Id,
    Name,
    GrpcAddr,
    CreatedAt,
}

#[derive(Iden)]
enum MmOrder {
    Table,
    StrategyId,
}

#[async_trait::async_trait]
impl MigrationTrait for Migration {
    async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        // 1. Create strategy table
        manager.create_table(
            Table::create()
                .table(Strategy::Table)
                .if_not_exists()
                .col(
                    ColumnDef::new(Strategy::Id)
                        .integer()
                        .not_null()
                        .auto_increment()
                        .primary_key(),
                )
                .col(ColumnDef::new(Strategy::Name).string().not_null())
                .col(ColumnDef::new(Strategy::GrpcAddr).string().null())
                .col(ColumnDef::new(Strategy::CreatedAt).timestamp().not_null())
                .to_owned(),
        )
        .await?;

        manager.create_index(
            Index::create()
                .name("idx_strategy_name")
                .table(Strategy::Table)
                .col(Strategy::Name)
                .unique()
                .to_owned(),
        )
        .await?;

        // 2. Add strategy_id column to mm_order
        manager.alter_table(
            Table::alter()
                .table(MmOrderPrev::Table)
                .add_column(ColumnDef::new(MmOrder::StrategyId).integer().null())
                .to_owned(),
        )
        .await?;

        // 3. Add FK constraint (raw SQL — sea_query ALTER TABLE ADD FOREIGN KEY not wired in SchemaManager)
        manager
            .get_connection()
            .execute_unprepared(
                "ALTER TABLE mm_order \
                 ADD CONSTRAINT fk_mm_order_strategy \
                 FOREIGN KEY (strategy_id) REFERENCES strategy(id) \
                 ON DELETE SET NULL ON UPDATE CASCADE",
            )
            .await?;

        Ok(())
    }

    async fn down(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        manager
            .get_connection()
            .execute_unprepared(
                "ALTER TABLE mm_order DROP CONSTRAINT IF EXISTS fk_mm_order_strategy",
            )
            .await?;

        manager.alter_table(
            Table::alter()
                .table(MmOrderPrev::Table)
                .drop_column(MmOrder::StrategyId)
                .to_owned(),
        )
        .await?;

        manager
            .drop_index(Index::drop().name("idx_strategy_name").table(Strategy::Table).to_owned())
            .await?;

        manager
            .drop_table(Table::drop().table(Strategy::Table).to_owned())
            .await?;

        Ok(())
    }
}
