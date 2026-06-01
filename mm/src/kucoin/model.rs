


use crate::model::ExchangeName;
use crate::model::StrategyMarket;
use rust_decimal_macros::dec;


pub fn strategy_market_kucoin_solusdt() -> StrategyMarket {
    let mut market = StrategyMarket::new_spot("SOL", "USDT",ExchangeName::Kucoin);
    market.name="SOL-USDT".to_string();
    market.price_increment = dec!(0.01);
    market.min_provide_size = dec!(0.01);
    market.min_qty_value = dec!(1);
    market.maker_fee = dec!(0.001);
    market.maker_fee_f64 = 0.001;
    market.taker_fee = dec!(0.001);
    market.qty_precision = 2;
    market.price_precision = 2;
    market
}

pub fn strategy_market_kucoin_fut_solusdtm() -> StrategyMarket {
    let mut market = StrategyMarket::new_fut(ExchangeName::Kucoin, "SOLUSDTM", "SOL", "USDT");
    market.price_increment = dec!(0.001);
    market.min_provide_size = dec!(0.01);
    market.min_qty_value = dec!(1);
    market.maker_fee = dec!(0.0002);
    market.maker_fee_f64 = 0.0002;
    market.taker_fee = dec!(0.0006);
    market.qty_precision = 8;
    market.price_precision = 8;
    market
}

pub fn strategy_market_kucoin_fut_btcusdtm() -> StrategyMarket {
    let mut market = StrategyMarket::new_fut(ExchangeName::Kucoin, "BTCUSDTM", "BTC", "USDT");
    market.price_increment = dec!(0.001);
    market.min_provide_size = dec!(0.01);
    market.min_qty_value = dec!(1);
    market.maker_fee = dec!(0.0002);
    market.maker_fee_f64 = 0.0002;
    market.taker_fee = dec!(0.0006);
    market.qty_precision = 8;
    market.price_precision = 8;
    market
}