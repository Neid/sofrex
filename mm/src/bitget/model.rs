use rust_decimal_macros::dec;

use crate::model::{ExchangeName, StrategyMarket};

pub fn strategy_market_bitget_spot_solusdt() -> StrategyMarket {
    let mut market = StrategyMarket::new_spot("SOL", "USDT", ExchangeName::Bitget);
    market.price_increment = dec!(0.001);
    market.min_provide_size = dec!(0.01);
    market.min_qty_value = dec!(1);
    market.maker_fee = dec!(0.001);
    market.maker_fee_f64 = 0.001;
    market.taker_fee = dec!(0.001);
    market.qty_precision = 2;
    market.price_precision = 3;
    market
}

pub fn strategy_market_bitget_spot_btcusdt() -> StrategyMarket {
    let mut market = StrategyMarket::new_spot("BTC", "USDT", ExchangeName::Bitget);
    market.price_increment = dec!(0.1);
    market.min_provide_size = dec!(0.00001);
    market.min_qty_value = dec!(1);
    market.maker_fee = dec!(0.001);
    market.maker_fee_f64 = 0.001;
    market.taker_fee = dec!(0.001);
    market.qty_precision = 5;
    market.price_precision = 1;
    market
}

pub fn strategy_market_bitget_perp_solusdt() -> StrategyMarket {
    let mut market = StrategyMarket::new_fut(ExchangeName::Bitget, "SOLUSDT", "SOL", "USDT");
    market.price_increment = dec!(0.001);
    market.min_provide_size = dec!(0.1);
    market.min_qty_value = dec!(1);
    market.maker_fee = dec!(0.0002);
    market.maker_fee_f64 = 0.0002;
    market.taker_fee = dec!(0.0006);
    market.qty_precision = 2;
    market.price_precision = 3;
    market
}

pub fn strategy_market_bitget_perp_btcusdt() -> StrategyMarket {
    let mut market = StrategyMarket::new_fut(ExchangeName::Bitget, "BTCUSDT", "BTC", "USDT");
    market.price_increment = dec!(0.1);
    market.min_provide_size = dec!(0.001);
    market.min_qty_value = dec!(1);
    market.maker_fee = dec!(0.0002);
    market.maker_fee_f64 = 0.0002;
    market.taker_fee = dec!(0.0006);
    market.qty_precision = 3;
    market.price_precision = 1;
    market
}
