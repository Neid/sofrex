use sea_orm::entity::prelude::*;

#[derive(Clone, Debug, PartialEq, DeriveEntityModel, Eq)]
#[sea_orm(table_name = "strategy")]
pub struct Model {
    #[sea_orm(primary_key)]
    pub id:         i32,
    pub name:       String,
    pub grpc_addr:  Option<String>,
    pub created_at: DateTime,
}

#[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
pub enum Relation {
    #[sea_orm(has_many = "super::mm_order::Entity")]
    MmOrder,
    #[sea_orm(has_many = "super::mm_price_log::Entity")]
    MmPriceLog,
}

impl Related<super::mm_order::Entity> for Entity {
    fn to() -> RelationDef {
        Relation::MmOrder.def()
    }
}

impl Related<super::mm_price_log::Entity> for Entity {
    fn to() -> RelationDef {
        Relation::MmPriceLog.def()
    }
}

impl ActiveModelBehavior for ActiveModel {}
