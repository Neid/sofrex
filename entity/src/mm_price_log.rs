use sea_orm::entity::prelude::*;

#[derive(Clone, Debug, PartialEq, DeriveEntityModel, Eq)]
#[sea_orm(table_name = "mm_price_log")]
pub struct Model {
    #[sea_orm(primary_key)]
    pub id:                i32,
    pub strategy_id:       Option<i32>,
    pub market_price:      Option<Decimal>,
    pub ref_price:         Option<Decimal>,
    pub reservation_price: Option<Decimal>,
    pub created:           DateTime,
}

#[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
pub enum Relation {
    #[sea_orm(
        belongs_to = "super::strategy::Entity",
        from = "Column::StrategyId",
        to = "super::strategy::Column::Id",
        on_update = "Cascade",
        on_delete = "SetNull"
    )]
    Strategy,
}

impl Related<super::strategy::Entity> for Entity {
    fn to() -> RelationDef {
        Relation::Strategy.def()
    }
}

impl ActiveModelBehavior for ActiveModel {}
