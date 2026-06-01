use sea_orm::sea_query::{ColumnDef, ForeignKeyAction};
use sea_orm::{EnumIter, Iterable};
use sea_orm_migration::prelude::*;
use sea_orm_migration::sea_query::extension::postgres::Type;

use crate::m20220101_000001_create_table::MarketInfo;

#[derive(DeriveMigrationName)]
pub struct Migration;


#[derive(Iden)]
pub enum MmOrder {
    Table,
    Id,
    MarketName,
    MarketInfoId,
    OrderId,
    ClientOrderId,
    Price,
    Side,
    Status,
    Size,
    FilledSize,
    RemainingSize,
    Fee,
    OrderType,
    TimeInForce,
    CreationTime,
    TradeTime,
}

#[derive(Debug, Iden, EnumIter)]
pub enum StrategyOrderStatus {
    Table,
    New,
    PartiallyFilled,
    Filled,
    Canceled,
    PendingCancel,
    Rejected,
    Expired,
    Trade,
}

#[derive(Debug, Iden, EnumIter)]
pub enum StrategySide {
    Table,
    Buy,
    Sell
}

#[derive(Debug, Iden, EnumIter)]
pub enum StrategyOrderType {
    Table,
    Limit,
    Market,
    StopLoss,
    StopLossLimit,
    TakeProfit,
    TakeProfitLimit,
    LimitMaker,
    Other,
}

#[derive(Debug, Iden, EnumIter)]
pub enum StrategyTimeInForce {
    Table,
    /// Fill or kill
    FOK,
    /// Immediate or cancel
    IOC,
    /// Good till cancelled
    GTC,
    /// Good till time
    GTT,
    /// Post only order
    PO,
}


#[async_trait::async_trait]
impl MigrationTrait for Migration {
    async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {

        manager.create_type(Type::create()
            .as_enum(StrategyOrderStatus::Table)
            .values(StrategyOrderStatus::iter().skip(1))
            .to_owned()
        ).await?;
        manager.create_type(Type::create()
            .as_enum(StrategySide::Table)
            .values(StrategySide::iter().skip(1))
            .to_owned()
        ).await?;
        manager.create_type(Type::create()
            .as_enum(StrategyOrderType::Table)
            .values(StrategyOrderType::iter().skip(1))
            .to_owned()
        ).await?;
        manager.create_type(Type::create()
            .as_enum(StrategyTimeInForce::Table)
            .values(StrategyTimeInForce::iter().skip(1))
            .to_owned()
        ).await?;
  
        manager
            .create_table(
                Table::create()
                    .table(MmOrder::Table)
                    .if_not_exists()
                    .col(
                        ColumnDef::new(MmOrder::Id)
                            .integer()
                            .not_null()
                            .auto_increment()
                            .primary_key(),
                    )
                    .col(ColumnDef::new(MmOrder::MarketName).string().not_null())
                    .col(ColumnDef::new(MmOrder::MarketInfoId).integer().null())
                    .col(ColumnDef::new(MmOrder::OrderId).string().not_null())
                    .col(ColumnDef::new(MmOrder::ClientOrderId).string().not_null())
                    .col(ColumnDef::new(MmOrder::Price).decimal().not_null())
                    .col(ColumnDef::new(MmOrder::Side).enumeration(StrategySide::Table, StrategySide::iter().skip(1)).not_null())
                    .col(ColumnDef::new(MmOrder::Status).enumeration(StrategyOrderStatus::Table, StrategyOrderStatus::iter().skip(1)).not_null())
                    .col(ColumnDef::new(MmOrder::Size).decimal().not_null())
                    .col(ColumnDef::new(MmOrder::FilledSize).decimal().not_null())
                    .col(ColumnDef::new(MmOrder::RemainingSize).decimal().not_null())
                    .col(ColumnDef::new(MmOrder::Fee).decimal().not_null())
                    .col(ColumnDef::new(MmOrder::OrderType).enumeration(StrategyOrderType::Table, StrategyOrderType::iter().skip(1)).not_null())
                    .col(ColumnDef::new(MmOrder::TimeInForce).enumeration(StrategyTimeInForce::Table, StrategyTimeInForce::iter().skip(1)).null())
                    .col(ColumnDef::new(MmOrder::CreationTime).timestamp().null())
                    .col(ColumnDef::new(MmOrder::TradeTime).timestamp().null())
                    .foreign_key(
                        ForeignKey::create()
                            .name("fk_order_market_name")
                            .from(MmOrder::Table, MmOrder::MarketInfoId)
                            .to(MarketInfo::Table, MarketInfo::Id)
                            .on_delete(ForeignKeyAction::Cascade)
                            .on_update(ForeignKeyAction::Cascade)
                    )
                    .to_owned(),
            )
            .await?;
        manager.create_index(
            Index::create()
                .name("idx_order_order_id")
                .table(MmOrder::Table)
                .col(MmOrder::OrderId)
                .to_owned(),
        ).await?;
        Ok(())
    }

    async fn down(&self, manager: &SchemaManager) -> Result<(), DbErr> {

        manager.drop_foreign_key(
            ForeignKey::drop()
                .name("fk_order_market_name")
                .table(MmOrder::Table)
                .to_owned(),
        )
        .await?;
        manager.drop_index(Index::drop()
            .table(MmOrder::Table)
            .name("idx_order_order_id")
            .to_owned())
            .await?;
        manager
            .drop_table(Table::drop().table(MmOrder::Table).to_owned())
            .await?;

        manager.drop_type(sea_query::extension::postgres::Type::drop().name(StrategyOrderStatus::Table).to_owned()).await?;
        manager.drop_type(sea_query::extension::postgres::Type::drop().name(StrategySide::Table).to_owned()).await?;
        manager.drop_type(sea_query::extension::postgres::Type::drop().name(StrategyOrderType::Table).to_owned()).await?;
        manager.drop_type(sea_query::extension::postgres::Type::drop().name(StrategyTimeInForce::Table).to_owned()).await?;

        Ok(())
    }
}
