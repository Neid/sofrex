use sea_orm_migration::prelude::*;

use crate::m20220101_000001_create_table::MarketInfo;

#[derive(DeriveMigrationName)]
pub struct Migration;

#[derive(Iden)]
pub enum Trade {
    Table,
    Id,
    MarketInfoId,
    TradeId,
    Price,
    Quantity,
    BuyerOrderId,
    SellerOrderId,
    TradeOrderTime,
    IsBuyerMaker,
}

#[async_trait::async_trait]
impl MigrationTrait for Migration {
    async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {

        manager
            .create_table(
                Table::create()
                    .table(Trade::Table)
                    .if_not_exists()
                    .col(
                        ColumnDef::new(Trade::Id)
                            .integer()
                            .not_null()
                            .auto_increment()
                            .primary_key(),
                    )
                    .col(ColumnDef::new(Trade::MarketInfoId).integer().not_null().default(Value::Int(None)))
                    .col(ColumnDef::new(Trade::TradeId).integer().not_null())
                    .col(ColumnDef::new(Trade::Price).decimal().not_null())
                    .col(ColumnDef::new(Trade::Quantity).decimal().not_null())
                    .col(ColumnDef::new(Trade::BuyerOrderId).integer())
                    .col(ColumnDef::new(Trade::SellerOrderId).integer())
                    .col(ColumnDef::new(Trade::TradeOrderTime).timestamp().not_null().extra("DEFAULT CURRENT_TIMESTAMP".to_string()))
                    .col(ColumnDef::new(Trade::IsBuyerMaker).boolean().not_null())
                    .foreign_key(
                        ForeignKey::create()
                            .name("fk_trade_market_info")
                            .from(Trade::Table, Trade::MarketInfoId)
                            .to(MarketInfo::Table, MarketInfo::Id)
                            .on_delete(ForeignKeyAction::Cascade)
                            .on_update(ForeignKeyAction::Cascade)
                    )
                    .to_owned(),
            )
            .await
    }

    async fn down(&self, manager: &SchemaManager) -> Result<(), DbErr> {

        manager
            .drop_foreign_key(
                ForeignKey::drop().name("fk_trade_market_info")
                .table(Trade::Table)
                .to_owned()
            ).await?;
        manager
            .drop_table(Table::drop().table(Trade::Table).to_owned())
            .await
    }
}
