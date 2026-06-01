use super::sea_orm_active_enums::StrategyOrderStatus;
use super::sea_orm_active_enums::StrategyOrderType;
use super::sea_orm_active_enums::StrategySide;
use super::sea_orm_active_enums::StrategyTimeInForce;
use sea_orm::entity::prelude::*;

#[derive(Clone, Debug, PartialEq, DeriveEntityModel, Eq)]
#[sea_orm(table_name = "mm_order")]
pub struct Model {
    #[sea_orm(primary_key)]
    pub id:                  i32,
    pub strategy_id:         Option<i32>,
    pub market_name:         String,
    pub market_info_id:      Option<i32>,
    pub order_id:            String,
    pub client_order_id:     String,
    pub price:               Decimal,
    pub side:                StrategySide,
    pub status:              StrategyOrderStatus,
    pub size:                Decimal,
    pub filled_size:         Decimal,
    pub remaining_size:      Decimal,
    pub fee:                 Decimal,
    pub order_type:          StrategyOrderType,
    pub time_in_force:       Option<StrategyTimeInForce>,
    pub creation_time:       Option<DateTime>,
    pub trade_time:          Option<DateTime>,
    pub market_price:        Option<Decimal>,
    pub ref_price:           Option<Decimal>,
    pub reservation_price:   Option<Decimal>,
    pub created:             DateTime,
}

#[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
pub enum Relation {
    #[sea_orm(
        belongs_to = "super::market_info::Entity",
        from = "Column::MarketInfoId",
        to = "super::market_info::Column::Id",
        on_update = "Cascade",
        on_delete = "Cascade"
    )]
    MarketInfo,
    #[sea_orm(
        belongs_to = "super::strategy::Entity",
        from = "Column::StrategyId",
        to = "super::strategy::Column::Id",
        on_update = "Cascade",
        on_delete = "SetNull"
    )]
    Strategy,
}

impl Related<super::market_info::Entity> for Entity {
    fn to() -> RelationDef {
        Relation::MarketInfo.def()
    }
}

impl Related<super::strategy::Entity> for Entity {
    fn to() -> RelationDef {
        Relation::Strategy.def()
    }
}

impl ActiveModelBehavior for ActiveModel {}
