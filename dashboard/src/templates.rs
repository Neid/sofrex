use askama::Template;

use crate::{db::KnownStrategy, model::{ConnectionInfo, MarketInfo}};

#[derive(Template)]
#[template(path = "index.html")]
pub struct TabTemplate<'a> {
    pub tab_id: &'a str,
    pub label:  &'a str,
}

#[derive(Template)]
#[template(path = "summary.html")]
pub struct TabSummaryTemplate<'a> {
    pub label:          &'a str,
    pub connected:      bool,
    pub position_str:   String,
    pub pnl_str:        String,
    pub pnl_positive:   bool,
    pub strategy_name:  Option<String>,
    pub strategy_db_id: Option<i32>,
}

#[derive(Template)]
#[template(path = "connections.html")]
pub struct ConnectionsTemplate {
    pub connections:      Vec<ConnectionInfo>,
    pub known_strategies: Vec<KnownStrategy>,
}

#[derive(Template)]
#[template(path = "charts_markets.html")]
pub struct ChartsMarketsTemplate {
    pub markets: Vec<MarketInfo>,
}

#[derive(Template)]
#[template(path = "charts_wmid.html")]
pub struct ChartsWmidTemplate;

#[derive(Template)]
#[template(path = "charts_one.html")]
pub struct ChartsOneTemplate;
