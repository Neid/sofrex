use sea_orm_migration::{prelude::{extension::postgres::Type, *}, sea_orm::{EnumIter, Iterable}};

pub struct Migration;

impl MigrationName for Migration {
    fn name(&self) -> &str {
        "m20220101_000001_create_table"
    }
}

#[derive(Debug, Iden, EnumIter)]
pub enum Exchange {
    Table,
    Binance,
    KuCoin,
    Mexc,
}

#[derive(Debug, Iden, EnumIter)]
pub enum MarketType {
    Table,
    Spot,
    Perpetual,
    Futures,
    Options,
    Margin,
}


// Define the identifiers using SeaQuery's `Iden` macro
#[derive(Iden)]
pub enum MarketInfo {
    Table,
    Id,
    Exchange,
    MarketType,
    Name,
    BaseCurrency,
    QuoteCurrency,
    PriceIncrement,
    SizeIncrement,
}

#[derive(Iden)]
pub enum BestBook {
    Table,
    Id,
    MarketInfoId,
    BidPrice,
    BidQuantity,
    AskPrice,
    AskQuantity,
    ServerTime,
    CreatedAt
}

#[async_trait::async_trait]
impl MigrationTrait for Migration {
    async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        manager.create_type(Type::create()
            .as_enum(Exchange::Table)
            .values(Exchange::iter().skip(1))
            .to_owned()
        ).await?;
        manager.create_type(Type::create()
            .as_enum(MarketType::Table)
            .values(MarketType::iter().skip(1))
            .to_owned()
        ).await?;
        manager
            .create_table(
                Table::create()
                    .table(MarketInfo::Table)
                    .if_not_exists()
                    .col(
                        ColumnDef::new(MarketInfo::Id)
                            .integer()
                            .not_null()
                            .auto_increment()
                            .primary_key(),
                    )
                    .col(ColumnDef::new(MarketInfo::Exchange).enumeration(Exchange::Table, Exchange::iter().skip(1)).not_null())
                    .col(ColumnDef::new(MarketInfo::MarketType).enumeration(MarketType::Table, MarketType::iter().skip(1)).not_null())
                    .col(ColumnDef::new(MarketInfo::Name).string().not_null())
                    .col(ColumnDef::new(MarketInfo::BaseCurrency).string().not_null())
                    .col(ColumnDef::new(MarketInfo::QuoteCurrency).string().not_null())
                    .col(ColumnDef::new(MarketInfo::PriceIncrement).decimal().not_null())
                    .col(ColumnDef::new(MarketInfo::SizeIncrement).decimal().not_null())
                    .to_owned(),
            )
            .await?;

            manager
            .create_table(
                Table::create()
                    .table(BestBook::Table)
                    .if_not_exists()
                    .col(
                        ColumnDef::new(BestBook::Id)
                            .integer()
                            .not_null()
                            .auto_increment()
                            .primary_key(),
                    )
                    .col(ColumnDef::new(BestBook::MarketInfoId).integer().not_null().default(Value::Int(None)))
                    .col(ColumnDef::new(BestBook::BidPrice).decimal().not_null())
                    .col(ColumnDef::new(BestBook::BidQuantity).decimal().not_null())
                    .col(ColumnDef::new(BestBook::AskPrice).decimal().not_null())
                    .col(ColumnDef::new(BestBook::AskQuantity).decimal().not_null())
                    .col(ColumnDef::new(BestBook::ServerTime).timestamp().not_null())
                    .col(ColumnDef::new(BestBook::CreatedAt).timestamp().not_null().extra("DEFAULT CURRENT_TIMESTAMP".to_string()))
                    .foreign_key(
                        ForeignKey::create()
                            .name("fk_best_book_order_market_info")
                            .from(BestBook::Table, BestBook::MarketInfoId)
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
                ForeignKey::drop().name("fk_best_book_order_market_info")
                .table(BestBook::Table)
                .to_owned()
            ).await?;
        manager
            .drop_table(Table::drop().table(MarketInfo::Table).to_owned())
            .await?;
        manager
            .drop_table(Table::drop().table(BestBook::Table).to_owned())
            .await?;

        manager.drop_type(sea_query::extension::postgres::Type::drop().name(Exchange::Table).to_owned()).await?;
        manager.drop_type(sea_query::extension::postgres::Type::drop().name(MarketType::Table).to_owned()).await?;


        Ok(())
    }
}


