use sea_orm::sea_query::{ColumnDef, ForeignKeyAction};
use sea_orm::{EnumIter, Iterable};
use sea_orm_migration::prelude::*;
use sea_orm_migration::sea_query::extension::postgres::Type;

#[derive(DeriveMigrationName)]
pub struct Migration;

#[derive(Debug, Iden, EnumIter)]
pub enum OrderSide {
    Table,
    Buy,
    Sell
}

#[derive(Debug, Iden, EnumIter)]
pub enum OrderType {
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
pub enum TimeInForce {
    Table,
    GTC,
    IOC,
    /// Fill or Kill
    FOK,
    /// Good till expired
    GTX,
    Other,
}

#[derive(Debug, Iden, EnumIter)]
pub enum OrderResponse {
    Table,
    Ack,
    Result,
    Full,
    Other,
}

#[derive(Debug, Iden, EnumIter)]
pub enum OrderStatus {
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

#[derive(Debug, DeriveIden)]
pub enum OrderRequest {
    Table,
    Id,
    ArbtId,
    ArbtIdCounter,
    Symbol,
    OrderSide,
    OrderType,
    TimeInForce,
    Quantity,
    QuoteOrderQty,
    Price,
    NewClientOrderId,
    StopPrice,
    IcebergQty,
    NewOrderRespType,
    RecvWindow,
}

#[derive(Debug, DeriveIden)]
pub enum OrderUpdate {
    Table,
    Id,
    ArbtId,
    ArbtIdCounter,
    EventTime,
    Symbol,
    ClientOrderId,
    OrderSide,
    OrderType,
    TimeInForce,
    Qty,
    Price,
    StopPrice,
    IcebergQty,
    OrderListId,
    OriginClientId,
    ExecutionType,
    CurrentOrderStatus,
    OrderRejectReason,
    OrderId,
    QtyLastExecuted,
    CumulativeFilledQty,
    LastExecutedPrice,
    Commission,
    CommissionAsset,
    TradeOrderTime,
    TradeId,
    IIgnore,
    IsOrderOnTheBook,
    IsBuyerMaker,
    MIgnore,
    OrderCreationTime,
    CumulativeQuoteAssetTransactedQty,
    LastQuoteAssetTransactedQty,
    QuoteOrderQty,
}

#[derive(Debug, Iden, EnumIter)]
pub enum ArbtCoin {
    Table,
    BTC,
    TUSD,
    FDUSD,
    USDT,
}

#[derive(Debug, Iden, EnumIter)]
pub enum ArbtType {
    Table,
    SellBtcTusdBuyFdusd,
    BuyBtcTusdSellFdusd
}

#[derive(Debug, DeriveIden)]
pub enum Arbt {
    Table,
    Id,
    ArbtId,
    ArbtType,
    RealProfit,
    ArbtProfit,
    CreatedAt
}

#[derive(Debug, DeriveIden)]
pub enum ArbtLeftovers {
    Table,
    Id,
    Coin,
    Value
}

#[derive(Debug, DeriveIden)]
pub enum ArbtLeftoversLog {
    Table,
    Id,
    ArbtId,
    Coin,
    Added,
    Locked,
    Filled,
    Total,
    CreatedAt
}

#[derive(Debug, Iden, EnumIter)]
pub enum ExecutionType {
    Table,
    /// The order has been accepted into the engine.
    New,
    /// The order has been canceled by the user.
    Canceled,
    /// Currently unused
    Replaced,
    /// The order has been rejected and was not processed (This message appears only with Cancel Replace Orders wherein the new order placement is rejected but the request to cancel request succeeds.)
    Rejected,
    /// Part of the order or all of the order's quantity has filled.
    Trade,
    /// The order was canceled according to the order type's rules (e.g. LIMIT FOK orders with no fill, LIMIT IOC or MARKET orders that partially fill) or by the exchange, (e.g. orders canceled during liquidation, orders canceled during maintenance).
    Expired,
    /// The order has expired due to STP trigger.
    TradePrevention,
}

#[async_trait::async_trait]
impl MigrationTrait for Migration {
    async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {

        manager.create_type(Type::create()
            .as_enum(OrderSide::Table)
            .values(OrderSide::iter().skip(1))
            .to_owned()
        ).await?;
        manager.create_type(Type::create()
            .as_enum(OrderType::Table)
            .values(OrderType::iter().skip(1))
            .to_owned()
        ).await?;
        manager.create_type(Type::create()
            .as_enum(TimeInForce::Table)
            .values(TimeInForce::iter().skip(1))
            .to_owned()
        ).await?;
        manager.create_type(Type::create()
            .as_enum(OrderResponse::Table)
            .values(OrderResponse::iter().skip(1))
            .to_owned()
        ).await?;
        manager.create_type(Type::create()
            .as_enum(OrderStatus::Table)
            .values(OrderStatus::iter().skip(1))
            .to_owned()
        ).await?;
        manager.create_type(Type::create()
            .as_enum(ArbtType::Table)
            .values(ArbtType::iter().skip(1))
            .to_owned()
        ).await?;
        manager.create_type(Type::create()
            .as_enum(ArbtCoin::Table)
            .values(ArbtCoin::iter().skip(1))
            .to_owned()
        ).await?;
        manager.create_type(Type::create()
            .as_enum(ExecutionType::Table)
            .values(ExecutionType::iter().skip(1))
            .to_owned()
        ).await?;

        manager.create_table(
            Table::create()
                .table(Arbt::Table)
                .if_not_exists()
                .col(ColumnDef::new(Arbt::Id).integer().not_null().auto_increment().primary_key())
                .col(ColumnDef::new(Arbt::ArbtId).unsigned().not_null().unique_key())
                .col(ColumnDef::new(Arbt::ArbtType).enumeration(ArbtType::Table, ArbtType::iter().skip(1)).not_null())
                .col(ColumnDef::new(Arbt::RealProfit).decimal().null())
                .col(ColumnDef::new(Arbt::ArbtProfit).decimal().null())
                .col(ColumnDef::new(Arbt::CreatedAt).timestamp().not_null().extra("DEFAULT CURRENT_TIMESTAMP".to_string()))
                .to_owned()
        ).await?;


        manager
        .create_table(
            Table::create()
                .table(OrderRequest::Table)
                .if_not_exists()
                .col(ColumnDef::new(OrderRequest::Id).integer().not_null().auto_increment().primary_key())
                .col(ColumnDef::new(OrderRequest::ArbtId).unsigned().default(Value::Int(None)))
                .col(ColumnDef::new(OrderRequest::ArbtIdCounter).integer())
                .col(ColumnDef::new(OrderRequest::Symbol).string().not_null())
                .col(
                    ColumnDef::new(OrderRequest::OrderSide).not_null()
                    .enumeration(OrderSide::Table, OrderSide::iter().skip(1))
                )
                .col(ColumnDef::new(OrderRequest::OrderType).not_null()
                    .enumeration(OrderType::Table, OrderType::iter().skip(1))
                )
                .col(
                    ColumnDef::new(OrderRequest::TimeInForce).null()
                    .enumeration(TimeInForce::Table, TimeInForce::iter().skip(1))
                )
                .col(ColumnDef::new(OrderRequest::Quantity).decimal().null())
                .col(ColumnDef::new(OrderRequest::QuoteOrderQty).decimal().null())
                .col(ColumnDef::new(OrderRequest::Price).decimal().null())
                .col(ColumnDef::new(OrderRequest::NewClientOrderId).string().null())
                .col(ColumnDef::new(OrderRequest::StopPrice).decimal().null())
                .col(ColumnDef::new(OrderRequest::IcebergQty).decimal().null())
                .col(
                    ColumnDef::new(OrderRequest::NewOrderRespType).null()
                    .enumeration(OrderResponse::Table, OrderResponse::iter().skip(1))
                )
                .col(ColumnDef::new(OrderRequest::RecvWindow).unsigned().null())
                .foreign_key(
                    ForeignKey::create()
                        .name("fk_order_request_arbt")
                        .from(OrderRequest::Table, OrderRequest::ArbtId)
                        .to(Arbt::Table, Arbt::ArbtId)
                        .on_delete(ForeignKeyAction::Cascade)
                        .on_update(ForeignKeyAction::Cascade)
                )
                .to_owned()
        )
        .await?;

        manager
        .create_table(
            Table::create()
                .table(OrderUpdate::Table)
                .if_not_exists()
                .col(ColumnDef::new(OrderUpdate::Id).integer().not_null().auto_increment().primary_key())
                .col(ColumnDef::new(OrderUpdate::ArbtId).unsigned().default(Value::Int(None)))
                .col(ColumnDef::new(OrderUpdate::ArbtIdCounter).integer())
                .col(ColumnDef::new(OrderUpdate::EventTime).big_unsigned().not_null())
                .col(ColumnDef::new(OrderUpdate::Symbol).string().not_null())
                .col(ColumnDef::new(OrderUpdate::ClientOrderId).string().null())
                .col(ColumnDef::new(OrderUpdate::OrderSide).enumeration(OrderSide::Table, OrderSide::iter().skip(1)).not_null())
                .col(ColumnDef::new(OrderUpdate::OrderType).enumeration(OrderType::Table, OrderType::iter().skip(1)).not_null())
                .col(ColumnDef::new(OrderUpdate::TimeInForce).enumeration(TimeInForce::Table, TimeInForce::iter().skip(1)).not_null())
                .col(ColumnDef::new(OrderUpdate::Qty).decimal().not_null())
                .col(ColumnDef::new(OrderUpdate::Price).decimal().not_null())
                .col(ColumnDef::new(OrderUpdate::StopPrice).decimal().not_null())
                .col(ColumnDef::new(OrderUpdate::IcebergQty).decimal().not_null())
                .col(ColumnDef::new(OrderUpdate::OrderListId).unsigned().not_null())
                .col(ColumnDef::new(OrderUpdate::OriginClientId).string().null())
                .col(ColumnDef::new(OrderUpdate::ExecutionType).enumeration(ExecutionType::Table, ExecutionType::iter().skip(1)).not_null())
                .col(ColumnDef::new(OrderUpdate::CurrentOrderStatus).enumeration(OrderStatus::Table, OrderStatus::iter().skip(1)).not_null())
                .col(ColumnDef::new(OrderUpdate::OrderRejectReason).string().not_null())
                .col(ColumnDef::new(OrderUpdate::OrderId).big_unsigned().not_null())
                .col(ColumnDef::new(OrderUpdate::QtyLastExecuted).decimal().not_null())
                .col(ColumnDef::new(OrderUpdate::CumulativeFilledQty).decimal().not_null())
                .col(ColumnDef::new(OrderUpdate::LastExecutedPrice).decimal().not_null())
                .col(ColumnDef::new(OrderUpdate::Commission).decimal().not_null())
                .col(ColumnDef::new(OrderUpdate::CommissionAsset).string().null())
                .col(ColumnDef::new(OrderUpdate::TradeOrderTime).big_unsigned().not_null())
                .col(ColumnDef::new(OrderUpdate::TradeId).integer().not_null())
                .col(ColumnDef::new(OrderUpdate::IIgnore).integer().not_null())
                .col(ColumnDef::new(OrderUpdate::IsOrderOnTheBook).boolean().not_null())
                .col(ColumnDef::new(OrderUpdate::IsBuyerMaker).boolean().not_null())
                .col(ColumnDef::new(OrderUpdate::MIgnore).boolean().not_null())
                .col(ColumnDef::new(OrderUpdate::OrderCreationTime).big_unsigned().not_null())
                .col(ColumnDef::new(OrderUpdate::CumulativeQuoteAssetTransactedQty).decimal().not_null())
                .col(ColumnDef::new(OrderUpdate::LastQuoteAssetTransactedQty).decimal().not_null())
                .col(ColumnDef::new(OrderUpdate::QuoteOrderQty).decimal().not_null())
                .foreign_key(
                    ForeignKey::create()
                        .name("fk_order_update_arbt")
                        .from(OrderUpdate::Table, OrderUpdate::ArbtId)
                        .to(Arbt::Table, Arbt::ArbtId)
                        .on_delete(ForeignKeyAction::Cascade)
                        .on_update(ForeignKeyAction::Cascade)
                )
                .to_owned()
        ).await?;

        manager.create_table(
            Table::create()
                .table(ArbtLeftovers::Table)
                .if_not_exists()
                .col(ColumnDef::new(ArbtLeftovers::Id).integer().not_null().auto_increment().primary_key())
                .col(ColumnDef::new(ArbtLeftovers::Coin).enumeration(ArbtCoin::Table, ArbtCoin::iter().skip(1)).not_null().unique_key())
                .col(ColumnDef::new(ArbtLeftovers::Value).decimal().not_null())
                .to_owned()
        ).await?;

        manager.create_table(
            Table::create()
                .table(ArbtLeftoversLog::Table)
                .if_not_exists()
                .col(ColumnDef::new(ArbtLeftoversLog::Id).integer().not_null().auto_increment().primary_key())
                .col(ColumnDef::new(ArbtLeftoversLog::ArbtId).integer().not_null())
                .col(ColumnDef::new(ArbtLeftoversLog::Coin).enumeration(ArbtCoin::Table, ArbtCoin::iter().skip(1)).not_null())
                .col(ColumnDef::new(ArbtLeftoversLog::Added).decimal())
                .col(ColumnDef::new(ArbtLeftoversLog::Locked).decimal())
                .col(ColumnDef::new(ArbtLeftoversLog::Filled).decimal())
                .col(ColumnDef::new(ArbtLeftoversLog::Total).decimal())
                .col(ColumnDef::new(ArbtLeftoversLog::CreatedAt).timestamp().not_null().extra("DEFAULT CURRENT_TIMESTAMP".to_string()))
                .foreign_key(
                    ForeignKey::create()
                        .name("fk_arbt_leftover_log_arbt")
                        .from(ArbtLeftoversLog::Table, ArbtLeftoversLog::ArbtId)
                        .to(Arbt::Table, Arbt::ArbtId)
                        .on_delete(ForeignKeyAction::Cascade)
                        .on_update(ForeignKeyAction::Cascade)
                )
                .to_owned()
        ).await?;

        Ok(())
    }


    async fn down(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        manager
            .drop_foreign_key(
                ForeignKey::drop().name("fk_order_request_arbt")
                .table(OrderRequest::Table)
                .to_owned()
            ).await?;

        manager
            .drop_foreign_key(
                ForeignKey::drop().name("fk_order_update_arbt")
                .table(OrderUpdate::Table)
                .to_owned()
            ).await?;

        manager.drop_table(Table::drop().table(OrderRequest::Table).to_owned()).await?;
        manager.drop_table(Table::drop().table(OrderUpdate::Table).to_owned()).await?;
        manager.drop_table(Table::drop().table(ArbtLeftoversLog::Table).to_owned()).await?;
        manager.drop_table(Table::drop().table(ArbtLeftovers::Table).to_owned()).await?;
        manager.drop_table(Table::drop().table(Arbt::Table).to_owned()).await?;

        manager.drop_type(sea_query::extension::postgres::Type::drop().name(OrderSide::Table).to_owned()).await?;
        manager.drop_type(sea_query::extension::postgres::Type::drop().name(OrderType::Table).to_owned()).await?;
        manager.drop_type(sea_query::extension::postgres::Type::drop().name(TimeInForce::Table).to_owned()).await?;
        manager.drop_type(sea_query::extension::postgres::Type::drop().name(OrderResponse::Table).to_owned()).await?;
        manager.drop_type(sea_query::extension::postgres::Type::drop().name(OrderStatus::Table).to_owned()).await?;
        manager.drop_type(sea_query::extension::postgres::Type::drop().name(ArbtType::Table).to_owned()).await?;
        manager.drop_type(sea_query::extension::postgres::Type::drop().name(ArbtCoin::Table).to_owned()).await?;
        manager.drop_type(sea_query::extension::postgres::Type::drop().name(ExecutionType::Table).to_owned()).await?;

        Ok(())
    }
}