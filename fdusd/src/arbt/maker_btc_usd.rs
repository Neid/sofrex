

use std::{time::SystemTime, collections::HashMap};
use async_trait::async_trait;
use anyhow::{bail, anyhow};
use binance::{rest_model::{OrderType, OrderSide, TimeInForce, Transaction, OrderCanceledReplaced}, account::{OrderRequest, CancelReplaceRequest, OrderCancellation}, ws_model::OrderUpdate};
use chrono::Local;
use entity::{arbt, ArbtIdCounter};
use rust_decimal::{Decimal, prelude::{ToPrimitive, FromPrimitive}};
use rust_decimal_macros::dec;
use tracing::{error, info, debug, warn};
use sea_orm::{Set, ActiveModelTrait, EntityTrait, QueryFilter, ColumnTrait};

use crate::model::{ArbtCoin, ArbtLeftoversTrait, ArbtMarket, ArbtOrderUpdate, ArbtSide, ArbtStatus, ArbtType, BtcTusdStatusStep, MarketBestSet, BUY_BTC_TUSD_SELL_FDUSD, SELL_BTC_TUSD_BUY_FDUSD, IntoMmOrder, IntoMmOrderCancel, IntoMmOrderModify};
use crate::model::PROFIT_LEVEL;
use super::Arbt;
use mm::{model::{ExchangeCommunication, ExtendBalance}, error::Error as mmError};

#[derive(Debug, Clone)]
/// When Arbt happens place sell maker order on BTC/TUSD, when filled place buy market order on BTC/FDUSD and further conversion to USDT and FDUSD.
/// Keep updating BTC/TUSD sell depending on BTC/FDUSD buy price.
pub struct ArbtMakerBtcUsd<'a, T> where T: ExchangeCommunication + Send + Sync {
    pub id: u64,
    pub arbt_type: ArbtType,
    //created_at: SystemTime,
    pub hft_comm: &'a T,
    pub status: ArbtStatus,
    /// current market best set OR Market best set at last time we took action?
    pub market_best_set: MarketBestSet,
    /// market best set when arbt was started (first order placed)
    pub arbt_market_best_set: MarketBestSet,

    //pub btc_tusd_update: ArbtOrderUpdate,
    //pub btc_fdusd_update: ArbtOrderUpdate,
    //pub tusd_usdt_update: ArbtOrderUpdate,
    //pub fdusd_usdt_update: ArbtOrderUpdate,

    client_order_id_counter: u64,

    risk_factor: Decimal,

    arbt_update: HashMap<ArbtMarket, ArbtOrderUpdate>,
    // qty partially filled or filled that have not been proceed in the next step
    arbt_pending_qty: HashMap<ArbtMarket, Decimal>,
}

impl<'a, T> ArbtMakerBtcUsd<'a, T> where T: ExchangeCommunication + ArbtLeftoversTrait + Send + Sync {
    pub fn new_client_order_id(&mut self) -> String {
        self.client_order_id_counter += 1;
        format!("{}_{}", self.id, self.client_order_id_counter)
    }

    pub fn next_arbt_id_counter(&self) -> ArbtIdCounter {
        ArbtIdCounter {
            arbt_id: self.id as usize,
            counter: self.client_order_id_counter as usize + 1,
        }
    }

    pub fn btc_tusd_update(&self) -> &ArbtOrderUpdate {
        self.arbt_update.get(&ArbtMarket::BTCTUSD).unwrap()
    }
    pub fn btc_fdusd_update(&self) -> &ArbtOrderUpdate {
        self.arbt_update.get(&ArbtMarket::BTCFDUSD).unwrap()
    }
    pub fn tusd_usdt_update(&self) -> &ArbtOrderUpdate {
        self.arbt_update.get(&ArbtMarket::TUSDUSDT).unwrap()
    }
    pub fn fdusd_usdt_update(&self) -> &ArbtOrderUpdate {
        self.arbt_update.get(&ArbtMarket::FDUSDUSDT).unwrap()
    }

    pub fn market_last_filled_size(&self, market: &ArbtMarket) -> Option<Decimal> {
        self.arbt_update.get(market).and_then(|aou| aou.last_filled_size())
    }

    pub fn market_filled_size(&self, market: &ArbtMarket) -> Option<Decimal> {
        self.arbt_update.get(market).and_then(|aou| Some(aou.filled_size()))
    }

    pub fn market_cummulative_quote_qty(&self, market: &ArbtMarket) -> Option<Decimal> {
        self.arbt_update.get(market).and_then(|aou| aou.cummulative_quote_qty())
    }

    pub fn arbt_calc_profit(&self) -> Decimal {
        self.market_best_set.profit_no_comm()
    }

    pub fn status_market(&self) -> Option<ArbtMarket> {
        self.status.arbt_market()
    }

    pub fn is_stalled(&self) -> bool {

        let last_updates = self.markets_orders_updates().into_iter().filter_map(|ou| ou.last_update()).max();
        if let Some(last_update) = last_updates {
            let now = SystemTime::now().duration_since(SystemTime::UNIX_EPOCH).unwrap().as_millis();
            if now - last_update as u128 > 1000 * 60 * 5 { // 5 minutes
                return true
            }
        }
        false
    }

    pub fn is_arbt_status_filled(&self) -> bool {

        if let Some(arbt_market) = self.status.arbt_market() {
            if let Some(arbt_update) = self.arbt_update.get(&arbt_market) {
                return arbt_update.is_filled()
            }
        }
        false 
    }

    /// For SELL_TUSD_BUY_FDUSD measure real profit in FDUSD, for BUY_TUSD_SELL_FDUSD measure real profit in TUSD
    /// Takes size into consideration and required int values for TUDSUSDT and FDUSDUSDT markets which are causing rounding profit loss
    pub fn real_profit(&self) -> f64 {
        // this is in TUSD
        let btc_tusd_value = self.btc_tusd_update().order_update().map_or(0.0, |ou| {
            ou.cumulative_quote_asset_transacted_qty
        });
        let btc_tusd_size = self.btc_tusd_update().order_update().map_or(0.0, |ou| {
            ou.cumulative_filled_qty
        });
        let btc_tusd_price = self.btc_tusd_update().order_update().map_or(0.0, |ou| {
            ou.price
        });

        // this is FDUSD
        let btc_fdusd_value = self.btc_fdusd_update().order_update().map_or(0.0, |ou| {
            ou.cumulative_quote_asset_transacted_qty
        });
        let btc_fdusd_size = self.btc_fdusd_update().order_update().map_or(0.0, |ou| {
            ou.cumulative_filled_qty
        });
        let btc_fdusd_price = self.btc_fdusd_update().order_update().map_or(0.0, |ou| {
            ou.price
        });

        // commission is in BNB
        let real_commission = self.btc_tusd_update().order_update().map_or(0.0, |ou| ou.commission);
        let commission = if real_commission > 0.0 {
            btc_tusd_value * self.market_best_set.btc_tusd().market.taker_fee.to_f64().unwrap_or_default()
        }
        else {
            0.0
        };

        let tusd_usdt_price = self.tusd_usdt_update().order_update().map_or(0.0, |ou| {
            ou.price
        });
        // this is in USDT
        let tusd_usdt_value = self.tusd_usdt_update().order_update().map_or(0.0, |ou| {
            ou.cumulative_quote_asset_transacted_qty
        });
        let tusd_usdt_size = self.tusd_usdt_update().order_update().map_or(0.0, |ou| {
            ou.cumulative_filled_qty
        });



        let fdusd_usdt_price = self.fdusd_usdt_update().order_update().map_or(0.0, |ou| {
            ou.price
        });
        // this is in USDT
        let fdusd_usdt_value = self.fdusd_usdt_update().order_update().map_or(0.0, |ou| {
            ou.cumulative_quote_asset_transacted_qty
        });
        let fdusd_usdt_size = self.fdusd_usdt_update().order_update().map_or(0.0, |ou| {
            ou.cumulative_filled_qty
        });

        let profit = match self.arbt_type {
            SELL_BTC_TUSD_BUY_FDUSD => {
                //(btc_tusd * tusd_usdt_price * fdusd_usdt_price) - btc_fdusd - commission
                
                // btc diff - not good
                let btc_diff = btc_tusd_size - btc_fdusd_size;
                //let btc_diff_in_fdusd = btc_diff * btc_fdusd_price;
                let btc_diff_in_tusd = btc_diff * btc_tusd_price;

                let tusd_diff = btc_tusd_value  - tusd_usdt_size;
                let tusd_diff_in_fdusd = tusd_diff * tusd_usdt_price * fdusd_usdt_price;

                let usdt_diff = tusd_usdt_value - fdusd_usdt_size;
                let usdt_diff_in_fdusd = usdt_diff * fdusd_usdt_price;

                // convert BTC value to the same size  (we have leftovers for next arbt)
                let profit = ((btc_tusd_value - btc_diff_in_tusd) * tusd_usdt_price * fdusd_usdt_price - tusd_diff_in_fdusd - usdt_diff_in_fdusd) - btc_fdusd_value - commission;
                //info!("arbt {} real_profit: {} btc_diff: {} tusd_diff: {} usdt_diff: {} tusd_diff_in_fdusd: {} usdt_diff_in_fdusd: {}", self.id, profit, btc_diff, tusd_diff, usdt_diff, tusd_diff_in_fdusd, usdt_diff_in_fdusd);
                profit
            },
            BUY_BTC_TUSD_SELL_FDUSD => {
                let btc_diff = btc_fdusd_size - btc_tusd_size;
                let btc_diff_in_fdusd = btc_diff * btc_fdusd_price;

                // leftovers
                let fdusd_diff = btc_fdusd_value - fdusd_usdt_size;
                let fdusd_diff_in_tusd = fdusd_diff * fdusd_usdt_price * tusd_usdt_price;

                // leftovers
                let usdt_diff = fdusd_usdt_value - tusd_usdt_size;
                let usdt_diff_in_tusd = usdt_diff * tusd_usdt_price;

                // convert BTC value to the same size  (we have leftovers for next arbt)
                let profit = ((btc_fdusd_value - btc_diff_in_fdusd) * fdusd_usdt_price * tusd_usdt_price - fdusd_diff_in_tusd - usdt_diff_in_tusd) - btc_tusd_value - commission;
                info!("btc_fdusd_value: {} btc_diff_in_fdusd: {} fdusd_usdt_price: {} tusd_usdt_price: {} fdusd_diff_in_tusd: {} usdt_diff_in_tusd: {} btc_tusd_value: {} commission: {}",
                btc_fdusd_value, btc_diff_in_fdusd, fdusd_usdt_price, tusd_usdt_price, fdusd_diff_in_tusd, usdt_diff_in_tusd, btc_tusd_value, commission);

                //btc_fdusd_value: 9.6996956 btc_diff_in_fdusd: 0 fdusd_usdt_price: 0.998 tusd_usdt_price: 1.001 fdusd_diff_in_tusd: -0.3000034949911999 usdt_diff_in_tusd: -0.009979999999999788 btc_tusd_value: 9.6762946 commission: 0
                //((9.6996956 - 0) * 0.998 * 1.001 - -0.3000034949911999 - -0.009979999999999788) - 9.6762946 - 0
                //info!("arbt {} real_profit: {} btc_diff: {} fdusd_diff: {} usdt_diff: {} fdusd_diff_in_tusd: {} usdt_diff_in_tusd: {}", self.id, profit, btc_diff, fdusd_diff, usdt_diff, fdusd_diff_in_tusd, usdt_diff_in_tusd);
                //info!("fdusd_usdt_value: {} tusd_usdt_size: {}", fdusd_usdt_value, tusd_usdt_size);

                profit
            },
            _ => unreachable!(),
        };

        let db = self.hft_comm.db();
        let arbt_id = self.id;
        tokio::spawn(async move {
            let arbt_model = arbt::Entity::find().filter(arbt::Column::ArbtId.eq(arbt_id)).one(&*db).await?;
            if let Some(arbt_model) = arbt_model {
                let mut active_model: arbt::ActiveModel = arbt_model.into();
                active_model.real_profit = Set(Some(Decimal::from_f64(profit).unwrap_or_default()));
                active_model.update(&*db).await?;
            }

            anyhow::Ok(())
        });
        profit
    }

    pub fn arbt_profit(&self) -> f64 {

        match self.arbt_type {
            SELL_BTC_TUSD_BUY_FDUSD => {
                self.arbt_profit_sell_tusd_buy_fdusd()
            },
            BUY_BTC_TUSD_SELL_FDUSD => {
                self.arbt_profit_buy_tusd_sell_fdusd()
            },
            _ => unreachable!(),
        }
    }
    pub fn arbt_profit_sell_tusd_buy_fdusd(&self) -> f64 {

        let btc_tusd = self.btc_tusd_update().order_update().map_or(0.0, |ou| {
            ou.cumulative_quote_asset_transacted_qty
        });

        let real_commission = self.btc_tusd_update().order_update().map_or(0.0, |ou| ou.commission);

        let commission = if real_commission > 0.0 {
            btc_tusd * self.market_best_set.btc_tusd().market.taker_fee.to_f64().unwrap_or_default()
        }
        else {
            0.0
        };
        let commissionin_fdusd = commission
            * self.tusd_usdt_update().order_update().map_or(0.0, |ou| ou.last_executed_price)
            * self.fdusd_usdt_update().order_update().map_or(0.0, |ou| ou.last_executed_price);

        let buy_at_fdusd = self.btc_fdusd_update().order_update().map_or(0.0, |ou|ou.cumulative_quote_asset_transacted_qty);
        // sell tusd
        //let convert_tusd_to_usdt = self.tusd_usdt_update.order_update().map_or(0.0, |ou|ou.cumulative_quote_asset_transacted_qty);
        // buy fdusd
        let convert_usdt_to_fdusd = self.fdusd_usdt_update().order_update().map_or(0.0, |ou|ou.cumulative_quote_asset_transacted_qty);
        let profit = convert_usdt_to_fdusd - buy_at_fdusd - commissionin_fdusd;

        let db = self.hft_comm.db();
        let arbt_id = self.id;
        tokio::spawn(async move {
            let arbt_model = arbt::Entity::find().filter(arbt::Column::ArbtId.eq(arbt_id)).one(&*db).await?;
            if let Some(arbt_model) = arbt_model {
                let mut active_model: arbt::ActiveModel = arbt_model.into();
                active_model.arbt_profit = Set(Some(Decimal::from_f64(profit).unwrap_or_default()));
                active_model.update(&*db).await?;
            }

            anyhow::Ok(())
        });
        profit
    }

    pub fn arbt_profit_buy_tusd_sell_fdusd(&self) -> f64 {

        let buy_at_btc_tusd = self.btc_tusd_update().order_update().map_or(0.0, |ou| {
            ou.cumulative_quote_asset_transacted_qty
        });

        let real_commission = self.btc_tusd_update().order_update().map_or(0.0, |ou| ou.commission);

        let convert_usdt_to_tusd = self.tusd_usdt_update().order_update().map_or(0.0, |ou|ou.cumulative_filled_qty);
        let profit = convert_usdt_to_tusd - buy_at_btc_tusd - real_commission;

        let db = self.hft_comm.db();
        let arbt_id = self.id;
        tokio::spawn(async move {
            let arbt_model = arbt::Entity::find().filter(arbt::Column::ArbtId.eq(arbt_id)).one(&*db).await?;
            if let Some(arbt_model) = arbt_model {
                let mut active_model: arbt::ActiveModel = arbt_model.into();
                active_model.arbt_profit = Set(Some(Decimal::from_f64(profit).unwrap_or_default()));
                active_model.update(&*db).await?;
            }

            anyhow::Ok(())
        });
        profit
    }

    fn tusd_usdt_new_order(&mut self) -> anyhow::Result<OrderRequest> {

        let tusd_balance = {
            let balances = self.hft_comm.balances();
            let b = balances.read().unwrap();
            b.get_balance("TUSD").ok_or(anyhow::anyhow!("TUSD balance not found"))?
        };

        //use from BTCTUSD filled one of:
        //cumulative_quote_asset_transacted_qty: 8.1124968,
        //-> last_quote_asset_transacted_qty: 8.1124968,
        //no need to rescale because m_usdt.market.qty_precision is zero
        //ou.last_quote_asset_transacted_qty.rescale(m_usdt.market.qty_precision);
        let tusd_qty = self.btc_tusd_update().last_or_cummulative_quote_qty();
        if tusd_qty.is_none() {
            bail!("btc_tusd_order_updated last_or_cummulative_quote_qty is None so we can't convert to USDT: {:?}", self.btc_tusd_update());
        }
        let mut tusd_qty = tusd_qty.unwrap().round();
        if tusd_qty > tusd_balance.to_f64().unwrap_or_default() {
            info!("btc_tusd_order_updated tusd_qty {} is more than tusd_balance {} continue placing(slow balance update)", tusd_qty, tusd_balance);
            //TODO or continue with lower quantity ?
            // account balance updates are slow
            //tusd_qty = Some(tusd_balance.round().to_f64().unwrap_or_default());
        }

        let m_usdt = self.market_best_set.tusd_usdt();
        let symbol = m_usdt.market.name.clone();
        let price = m_usdt.best_book.bid_price();
        //price.rescale(m_usdt.market.price_precision);
        let price_f64 = price.to_f64().unwrap_or_default();

        let order_value = price_f64 * tusd_qty;
        if order_value < 5.0 {
            tusd_qty += 1.0;
            warn!("order value {} too small, increase quantity to {} so new value is {}", order_value, tusd_qty, price_f64 * tusd_qty);
        }

        let tusd_sell = OrderRequest {
            new_client_order_id: Some(self.new_client_order_id()),
            symbol,
            quantity: Some(tusd_qty),
            price: Some(price_f64),
            order_type: OrderType::Limit,
            side: OrderSide::Sell,
            time_in_force: Some(TimeInForce::GTC),
            ..OrderRequest::default()
        };
        self.hft_comm.send_order_request(tusd_sell.clone().into_mm());

        Ok(tusd_sell)
    }

    fn fdusd_usdt_new_order(&mut self) -> anyhow::Result<()> {
        let usdt_balance = {
            let balances = self.hft_comm.balances();
            let b = balances.read().unwrap();
            b.get_balance("USDT").ok_or(anyhow::anyhow!("USDT balance not found"))?
        };
        // place order to convert usdt to fdusd (buy fdusd with usdt) (only by filled qty)
        let m_usdt = self.market_best_set.fdusd_usdt();
        let filled = self.tusd_usdt_update().filled_size();
        if filled.is_zero() {
            bail!("fdusd_usdt_new_order filled is zero: {:?}", self.tusd_usdt_update());
        }
        //filled.rescale(m_usdt.market.qty_precision);
        let filled = filled.to_f64().unwrap_or_default().round();
        if filled > usdt_balance.to_f64().unwrap_or_default() {   // usdt_balance may not be fresh so we can't rely on it
            warn!("fdusd_usdt_new_order filled qty {} is more than usdt_balance {}", filled, usdt_balance);
            //filled = usdt_balance;
        }

        let mut price = m_usdt.best_book.ask_price();
        let symbol = m_usdt.market.name.clone();
        price.rescale(m_usdt.market.price_precision);
        let fdusd_buy = OrderRequest {
            new_client_order_id: Some(self.new_client_order_id()),
            symbol,
            quantity: Some(filled),
            price: Some(price.to_f64().unwrap_or_default()),
            order_type: OrderType::Limit,
            side: OrderSide::Buy,
            time_in_force: Some(TimeInForce::GTC),
            ..OrderRequest::default()
        };
        self.hft_comm.send_order_request(fdusd_buy.into_mm());

        Ok(())
    }

    

    /* fn redo_btc_fdusd_order(&mut self) -> anyhow::Result<()> {

        let m_fdusd = self.market_best_set.btc_fdusd();
        let symbol = m_fdusd.market.name.clone();
        let remaining = self.btc_fdusd_update().remaining_size().ok_or(anyhow!("update_market_best_set status {:?}: btc_fdusd_update remaining_size is None: {:?}", self.status, self.btc_fdusd_update()))?;
        // can be filled in the meantime
        if remaining <= dec!(0) {
            return Ok(())
        }
        let _fdusd_price = m_fdusd.best_book.ask_price;
        let btc_buy = OrderRequest {
            new_client_order_id: Some(self.new_client_order_id()),
            symbol, //"BTCFDUSD".to_string(),
            quantity: Some(remaining.to_f64().unwrap_or_default()),
            //price: Some(fdusd_price.to_f64().unwrap_or_default()),
            order_type: OrderType::Market,
            side: OrderSide::Buy,
            time_in_force: None, //Some(TimeInForce::IC),
            ..OrderRequest::default()
        };
        self.hft_comm.send_order_request(btc_buy);

        Ok(())
    }
 */
    /* fn btc_fdusd_new_order(&mut self, quantity: Option<Decimal>) -> anyhow::Result<OrderRequest> {

        let m_fdusd = self.market_best_set.btc_fdusd();
        let fdusd_price = m_fdusd.best_book.ask_price;

        // buy from BTCFDUSD
        let filled = if let Some(qty) = quantity {
            let fdusd_balance = {
                let balances = self.hft_comm.balances();
                let b = balances.read().unwrap();
                b.get_balance("FDUSD").ok_or(anyhow::anyhow!("FDUSD balance not found"))?
            };
            let required_funds = fdusd_price * qty;
            // need to check balance only when buying
            if self.arbt_type == SELL_BTC_TUSD_BUY_FDUSD && required_funds > fdusd_balance {
                bail!("btc_tusd_order_updated filled qty {} in required {} FDUSD is more than fdusd_balance {}", qty, required_funds, fdusd_balance);
                //TODO or continue with lower quantity ?
            }
            qty
        }
        else {
            self.arbt_quantity()?
        };

        if !m_fdusd.market.taker_fee.is_zero() {
            // avoid taker fee ,TODO for now there is no fee, but put in comment just in case
            //price -= m_fdusd.market.min_provide_size;
        }

        // check and set minimal (NOMINAL) order value in init_placing for BTCTUSD
        if fdusd_price * filled < dec!(5) {  
            self.risk_factor = dec!(0.5);
            bail!("min BTCFDUSD order value {} too small, increase risk factor to {:?}", fdusd_price * filled, self.risk_factor);
        }

        let symbol = m_fdusd.market.name.clone();
        let btc_buy = OrderRequest {
            new_client_order_id: Some(self.new_client_order_id()),
            symbol, //"BTCFDUSD".to_string(),
            quantity: Some(filled.to_f64().unwrap_or_default()),
            //price: Some(fdusd_price.to_f64().unwrap_or_default()),
            order_type: OrderType::Market,
            side: OrderSide::Buy,
            time_in_force: None, //Some(TimeInForce::IC),
            ..OrderRequest::default()
        };
        self.hft_comm.send_order_request(btc_buy.clone());

        Ok(btc_buy)
    } */

    pub fn arbt_quantity(&self) -> anyhow::Result<Decimal> {

        let (btc_balance, fdusd_balance, bnb_balance) = {
            let balances = self.hft_comm.balances();
            let b = balances.read();
            if b.is_err() {
                bail!("arbt_quantity balances read error: {:?}", b);
            }
            let b = b.unwrap();
            (
                b.get_balance("BTC").ok_or(anyhow::anyhow!("BTC balance not found"))?,
                b.get_balance("FDUSD").ok_or(anyhow::anyhow!("FDUSD balance not found"))?,
                b.get_balance("BNB").ok_or(anyhow::anyhow!("FDUSD balance not found"))?
            )
        };

        if bnb_balance <= dec!(0.0001) {
            bail!("BNB balance too low: {:?}", bnb_balance);
        }

        let m_tusd = self.market_best_set.btc_tusd();
        let m_fdusd = self.market_best_set.btc_fdusd();

        let fdusd_balance_in_btc = fdusd_balance / m_fdusd.best_book.ask_price() - m_fdusd.market.min_provide_size;

        // start small with part of balance
        let parts = [
            btc_balance * self.risk_factor,
            fdusd_balance_in_btc * self.risk_factor,
            // we are LimitMakre so no need to limit ourselfs by BTCTUSD qty
            //m_tusd.best_book.bid_quantity,
            //m_tusd.best_book.ask_quantity,
            m_fdusd.best_book.ask_quantity(),
            m_fdusd.best_book.bid_quantity(),
        ];
        let mut min_quantity = parts.into_iter().min().unwrap_or_default();
        min_quantity.rescale(m_tusd.market.qty_precision);

        let parts = [
            btc_balance * self.risk_factor * dec!(2),
            fdusd_balance_in_btc * self.risk_factor * dec!(2),
            // we are LimitMakre so no need to limit ourselfs by BTCTUSD qty
            //m_tusd.best_book.bid_quantity,
            //m_tusd.best_book.ask_quantity,
            m_fdusd.best_book.ask_quantity(),
            m_fdusd.best_book.bid_quantity(),
        ];
        let mut max_quantity = parts.into_iter().min().unwrap_or_default();
        max_quantity.rescale(m_tusd.market.qty_precision);

        let price = match self.arbt_type {
            SELL_BTC_TUSD_BUY_FDUSD => m_tusd.best_bid_with_price_increment(),
            BUY_BTC_TUSD_SELL_FDUSD => m_tusd.best_ask_less_price_increment(),
            _ => unreachable!(),
        };

        if min_quantity == max_quantity {
            //check if min_quantity * price (bid or ask depending of arbt type) is bigger then min size for TUSDUSDT & FDUSDUSDT
            self.is_qty_ok_for_whole_arbt(min_quantity)?;
            return Ok(min_quantity)
        }

        // find quantity that multiplied by btctusd price gives value as close as possible to integer value
        // because next markets opperate in integer values only (e.g.TUSDUSDT and FDUSDUSDT)
        // that increases chances for profit

        let qty_diff_iter_dec = (max_quantity - min_quantity) / m_tusd.market.min_provide_size;
        let qty_diff_iter = qty_diff_iter_dec.to_usize().unwrap_or_default();
        let mut vals: Vec<(Decimal, Decimal)> = Vec::with_capacity(qty_diff_iter);

        let mut qty = min_quantity;
        while qty <= max_quantity {
            vals.push((qty, qty * price));
            qty += m_tusd.market.min_provide_size;
        }
        let best_int = crate::arbt::find_closest_to_int(&vals);
        debug!("arbt {} best_int: {:?} for min_qty: {} max_qty: {}", self.id, best_int, min_quantity, max_quantity);

        // check if best_int is bigger then min size for TUSDUSDT & FDUSDUSDT
        self.is_qty_ok_for_whole_arbt(best_int.0)?;

        Ok(best_int.0)
    }

    pub fn is_qty_ok_for_whole_arbt(&self, qty: Decimal) -> anyhow::Result<()> {

        let m_tusd = self.market_best_set.btc_tusd();
        let m_fdusd = self.market_best_set.btc_fdusd();
        let best_set = &self.market_best_set;

        match self.arbt_type {
            SELL_BTC_TUSD_BUY_FDUSD => {
                let mut value = qty * m_tusd.best_bid_with_price_increment();
                // round to intger (dollar) value
                value = value.round();
                
                let value1 = value * best_set.market_best_price(ArbtMarket::TUSDUSDT, self.arbt_type.tusdusdt);
                let value2 = value1 * best_set.market_best_price(ArbtMarket::FDUSDUSDT, self.arbt_type.fdusdusdt);

                let min = vec![value, value1, value2].into_iter().min().unwrap_or_default();
                if min < dec!(5) {
                    bail!("arbt {} {:?} qty {} value {} is less then min size 5", self.id, self.status(), qty, min);
                }
            },
            BUY_BTC_TUSD_SELL_FDUSD => {
                let mut value = qty * m_fdusd.best_book.bid_price();
                value = value.round();
                let value1 = value * best_set.market_best_price(ArbtMarket::FDUSDUSDT, self.arbt_type.tusdusdt);
                let value2 = value1 * best_set.market_best_price(ArbtMarket::TUSDUSDT, self.arbt_type.fdusdusdt);
                
                let min = vec![value, value1, value2].into_iter().min().unwrap_or_default();
                if min < dec!(5) {
                    bail!("arbt {} {:?} qty {} value {} is less then min size 5", self.id, self.status(), qty, min);
                }
            },
            _ => unreachable!(),
        }
        
        Ok(())
    }
    

    pub fn update_place_order(&mut self, place_order: Transaction) -> anyhow::Result<()> {

        let arbt_market = ArbtMarket::from_str(&place_order.symbol).ok_or(anyhow::anyhow!("no abrt market for {:?}", place_order.symbol))?;
        let arbt_update = self.arbt_update.get_mut(&arbt_market).ok_or(anyhow::anyhow!("no arbt_update for {:?}", arbt_market))?;

        let order_id = place_order.order_id;
        arbt_update.set_place_order(place_order)?;
        // reset any remaining previous canceled order update because order_id has changed
        if arbt_update.order_update().is_some_and(|ou| ou.order_id != order_id) {
            arbt_update.set_order_update(None)?;
        }


        debug!("new arbt {} placing update: {:?}", arbt_update.market_name(), arbt_update);

        // TODO we could proceed with some actions if place order is faster then order updates

        Ok(())
    }

    pub fn update_order_update(&mut self, order_update: OrderUpdate) -> anyhow::Result<()> {

        let order_arbt_market = ArbtMarket::from_str(&order_update.symbol).ok_or(anyhow::anyhow!("no abrt market for {:?}", order_update.symbol))?;
        {
            let arbt_update = self.arbt_update.get_mut(&order_arbt_market).ok_or(anyhow::anyhow!("no arbt_update for {:?}", order_arbt_market))?;
            arbt_update.set_order_update(Some(order_update.clone()))?;

            debug!("new arbt {:?} order update: {:?}", order_arbt_market, arbt_update);
            //&*arbt_update
            //arbt_update.order_status().ok_or(anyhow::anyhow!("no order_status for {:?}", arbt_update))?
        }

        let arbt_update = self.arbt_update.get(&order_arbt_market).ok_or(anyhow::anyhow!("no arbt_update for {:?}", order_arbt_market))?;
        let order_status = arbt_update.order_status().ok_or(anyhow::anyhow!("no order_status for {:?}", arbt_update))?;
        let filled = arbt_update.filled_size();

        use binance::rest_model::*;
        let arbt_status = self.status();
        //let status_market = arbt_status.arbt_market();
        // RULE you can change arbt status only when filled and if arbt status equals filled order arbt market
        match arbt_status {
            ArbtStatus::BTCTUSD(_) => {
                //let filled = self.btc_tusd_update().filled_size();

                match order_status {
                    OrderStatus::New => {
                        // do nothing
                        debug!("arbt status: {:?} order_status: {:?}", arbt_status, order_status);
                        return Ok(())
                    }
                    OrderStatus::Canceled => {
                        // we cancel remaining order when order value is < $5 if cancellation is succesfull move to the next step in arbt
                        // if cancellation is not succesfull (there was fill earlier) then the Filled logic will kick in
                        if order_update.cumulative_filled_qty > 0.0 {
                            info!("arbt {} {:?} order canceled but already partially filled: {:?}", self.id, self.status(), self.btc_tusd_update());
                            // move to next step in arbt (we are not filled but cancelled so move manually to BTCFDUSD)
                            self.set_next_status();
                            while self.is_arbt_status_filled() {
                                // keep on moving maybe we are done with arbt
                                self.set_next_status();
                            }
                            return Ok(())
                        }
                    }
                    OrderStatus::PartiallyFilled => {
                        if filled.is_zero() {
                            info!("btc_tusd_order_updated filled is zero: {:?}", self.btc_tusd_update());
                            //update_market_best_set will place new order (cancel replace)
                            return Ok(());
                        }

                        // If the remaining value is below 5 try to cancel order
                        if let Some(remaining_qty) = self.btc_tusd_update().remaining_size() {
                            let price = match self.arbt_type {
                                SELL_BTC_TUSD_BUY_FDUSD => self.market_best_set.btc_tusd().best_bid_with_price_increment(),
                                BUY_BTC_TUSD_SELL_FDUSD => self.market_best_set.btc_tusd().best_ask_less_price_increment(),
                                _ => unreachable!(),
                            };

                            let value = remaining_qty * price;
                            if value < dec!(5) {
                                warn!("arbt {} {:?} remaining_qty BTC {} value {} is less then min size 5 canceling order", self.id, self.status(), remaining_qty, value);
                                let order_cancelation = OrderCancellation {
                                    symbol: order_update.symbol.clone(),
                                    order_id: Some(order_update.order_id),
                                    orig_client_order_id: order_update.client_order_id.clone(),
                                    new_client_order_id: Some(self.new_client_order_id()),
                                    recv_window: None,
                                };
                                self.hft_comm.cancel_order(order_cancelation.into_mm());
                            }
                        }

                        // for partiall fills just proceed with next step in arbt_type flow
                        self.arbt_type.next_step(order_arbt_market)
                                     .and_then(|(market, side)| self.create_order_request(&market, &side))
                                     .and_then(|order| { self.hft_comm.send_order_request(order.into_mm()); Some(()) });
                    }
                    OrderStatus::Filled if order_arbt_market == ArbtMarket::BTCTUSD => {

                        self.market_last_filled_size(&ArbtMarket::BTCTUSD).and_then(|qty| {
                            let fdusd_price = match self.arbt_type {
                                SELL_BTC_TUSD_BUY_FDUSD => self.market_best_set.btc_fdusd().best_book.ask_price(),
                                BUY_BTC_TUSD_SELL_FDUSD => self.market_best_set.btc_fdusd().best_book.bid_price(),
                                _ => unreachable!(),
                            };
                            let fdusd_value = qty * fdusd_price;

                            if fdusd_value < dec!(5) && fdusd_value > dec!(0) {
                                warn!("arbt {} {:?} fdusd_value {} is less then min size 5 adding BTC {} to leftovers", self.id, self.status(), fdusd_value, qty);
                                self.add_leftovers(ArbtCoin::BTC, qty);
                            }
                            // there is a risk that BTCFDUSD was filled with previous partiall fill from BTCTUSD
                            if self.btc_fdusd_update().is_filled() && fdusd_value > dec!(5) {
                                let side = self.arbt_type.btcfdusd;
                                self.btc_fdusd_order_request(&side, None).map(|order| { self.hft_comm.send_order_request(order.into_mm()); }).unwrap_or_else(|e| {
                                    error!("arbt {} {:?} btc_fdusd_order_request error: {:?}", self.id, self.status(), e);
                                });
                            }
                            Some(())
                        });

                        // RULE change to next status only when filled and if arbt status equals filled order arbt market
                        while self.is_arbt_status_filled() {
                            self.status().arbt_market().and_then(|m| self.arbt_type.next_step(m))
                                                        .and_then(|(market, _side)| {
                                                            Some(self.set_status(market.arbt_status()))
                                                        }).or_else(|| {
                                                            // if next_step is None then we are done
                                                            Some(self.set_status(ArbtStatus::DONE))
                                                        });
                        }

                        // create new order for current arbt status from arbt type flow
                        self.status_market().and_then(|market| self.create_order_request(&market, &self.arbt_type.arbt_side(market)))
                                     .and_then(|order| { self.hft_comm.send_order_request(order.into_mm()); Some(()) });
                    },
                    OrderStatus::Filled => {
                        self.arbt_type.next_step(order_arbt_market)
                                     .and_then(|(market, side)| self.create_order_request(&market, &side))
                                     .and_then(|order| { self.hft_comm.send_order_request(order.into_mm()); Some(()) });

                    }
                    OrderStatus::PendingCancel => {
                        debug!("arbt status: {:?} order_status: {:?}", arbt_status, order_status);
                        return Ok(())
                    },
                    OrderStatus::Rejected => {
                        self.set_status(ArbtStatus::BTCTUSD(BtcTusdStatusStep::Placing));
                        info!("arbt {} status {:?} order Rejected", self.id, self.status);
                        // reason for  Reject and LimitMaker is most likely WOULD_MATCH_IMMEDIATELY, so just resend
                        let quantity = Decimal::from_f64(order_update.qty).unwrap_or_default();
                        let side = self.arbt_type.btctusd;
                        
                        // when rejected update quantity, if no qty then we are done
                        self.arbt_quantity().and_then(|qty| Ok(qty.min(quantity))).and_then(|qty| {
                            let order = self.btc_tusd_order_request(&side, Some(qty))?;
                            self.hft_comm.send_order_request(order.into_mm());
                            Ok(())
                        }).or_else(|e| {
                            error!("from Rejected arbt {} {:?} btc_tusd_order_request error: {:?}", self.id, self.status(), e);
                            self.set_status(ArbtStatus::DONE);
                            Err(e)
                        }).ok();
                        
                        return Ok(())
                    },
                    OrderStatus::Expired => {
                        //IOK response
                        debug!("arbt status: {:?} order_status: {:?}", arbt_status, order_status);
                        return Ok(())
                    }
                    OrderStatus::ExpiredInMatch => {
                        debug!("arbt status: {:?} order_status: {:?}", arbt_status, order_status);
                        return Ok(())
                    },
                }
            },
            ArbtStatus::BTCFDUSD(_step) => {
                match order_status {
                    OrderStatus::New => {
                        debug!("arbt status: {:?} order_status: {:?}", arbt_status, order_status);
                        return Ok(())
                    },
                    OrderStatus::PartiallyFilled => {
                        // for partiall fills just proceed with next step in arbt_type flow
                        self.arbt_type.next_step(order_arbt_market)
                                     .and_then(|(market, side)| self.create_order_request(&market, &side))
                                     .and_then(|order| { self.hft_comm.send_order_request(order.into_mm()); Some(()) });

                    }
                    OrderStatus::Filled if order_arbt_market == ArbtMarket::BTCFDUSD => {

                        // mark as filled if leftovers were used
                        self.filled_with_leftovers(ArbtCoin::BTC, filled);

                        // RULE change to next status only when filled and if arbt status equals filled order arbt market
                        while self.is_arbt_status_filled() {
                            self.status().arbt_market().and_then(|m| self.arbt_type.next_step(m))
                                                        .and_then(|(market, _side)| {
                                                            Some(self.set_status(market.arbt_status()))
                                                        }).or_else(|| {
                                                            // if next_step is None then we are done
                                                            Some(self.set_status(ArbtStatus::DONE))
                                                        });
                        }

                        // create new order for current arbt status from arbt type flow
                        self.status_market().and_then(|market| self.create_order_request(&market, &self.arbt_type.arbt_side(market)))
                                     .and_then(|order| { self.hft_comm.send_order_request(order.into_mm()); Some(()) });
                    },
                    OrderStatus::Filled => {
                        self.arbt_type.next_step(order_arbt_market)
                                     .and_then(|(market, side)| self.create_order_request(&market, &side))
                                     .and_then(|order| { self.hft_comm.send_order_request(order.into_mm()); Some(()) });

                    }
                    OrderStatus::Canceled => {
                        warn!("arbt status: {:?} order_status: {:?}", arbt_status, order_status);
                        return Ok(())
                    },
                    OrderStatus::PendingCancel => {
                        warn!("arbt status: {:?} order_status: {:?}", arbt_status, order_status);
                        return Ok(())
                    },
                    OrderStatus::Rejected => {
                        //self.set_status(ArbtStatus::DONE);
                        info!("arbt {} status {:?}  {} order rejected: {:?}", self.id, self.status, self.btc_tusd_update().market_name(), self.btc_tusd_update());
                        return Ok(())
                    },
                    /* OrderStatus::Expired if step == BtcFdusdStatusStep::Placing => {
                        self.set_status(ArbtStatus::BTCFDUSD(BtcFdusdStatusStep::Expired));
                        return Ok(())
                    }, */
                    OrderStatus::Expired => {
                        //FOK response
                        warn!("arbt status: {:?} order_status: {:?}", arbt_status, order_status);

                        let order_qty = Decimal::from_f64(order_update.qty);
                        // restore pending quantity when we got kicked out of order book
                        if let Some(qty) = self.arbt_pending_qty.get_mut(&ArbtMarket::BTCFDUSD) {
                            *qty -= order_qty.unwrap_or_default();
                        }

                        // keep FOKing that request
                        let side = self.arbt_type.btcfdusd;
                        self.btc_fdusd_order_request(&side, order_qty).map(|order| { self.hft_comm.send_order_request(order.into_mm()); }).unwrap_or_else(|e| {
                            error!("arbt {} {:?} on OrderStatus::Expired btc_fdusd_order_request error: {:?}", self.id, self.status(), e);
                        });

                        return Ok(())
                    }
                    OrderStatus::ExpiredInMatch => {
                        debug!("arbt status: {:?} order_status: {:?}", arbt_status, order_status);
                        return Ok(())
                    }
                }
            },
            ArbtStatus::TUSDUSDT => {
                
                match order_status {
                    OrderStatus::New => {
                        debug!("arbt status: {:?} order_status: {:?}", arbt_status, order_status);
                        return Ok(())
                    },
                    OrderStatus::PartiallyFilled => {
                        // for partiall fills just proceed with next step in arbt_type flow
                        self.arbt_type.next_step(order_arbt_market)
                                     .and_then(|(market, side)| self.create_order_request(&market, &side))
                                     .and_then(|order| { self.hft_comm.send_order_request(order.into_mm()); Some(()) });

                    }
                    OrderStatus::Filled if order_arbt_market == ArbtMarket::TUSDUSDT => {

                        self.filled_with_leftovers(ArbtCoin::TUSD, filled);
                        // RULE change to next status only when filled and if arbt status equals filled order arbt market
                        while self.is_arbt_status_filled() {
                            self.status().arbt_market().and_then(|m| self.arbt_type.next_step(m))
                                                        .and_then(|(market, _side)| {
                                                            Some(self.set_status(market.arbt_status()))
                                                        }).or_else(|| {
                                                            // if next_step is None then we are done
                                                            Some(self.set_status(ArbtStatus::DONE))
                                                        });
                        }

                        // create new order for current arbt status from arbt type flow
                        self.status_market().and_then(|market| self.create_order_request(&market, &self.arbt_type.arbt_side(market)))
                                     .and_then(|order| { self.hft_comm.send_order_request(order.into_mm()); Some(()) });

                    },
                    OrderStatus::Filled => {
                        self.arbt_type.next_step(order_arbt_market)
                                    .and_then(|(market, side)| self.create_order_request(&market, &side))
                                    .and_then(|order| { self.hft_comm.send_order_request(order.into_mm()); Some(()) });
                    }
                    OrderStatus::Canceled => {
                        warn!("arbt status: {:?} order_status: {:?}", arbt_status, order_status);
                        return Ok(())
                    },
                    OrderStatus::PendingCancel => {
                        warn!("arbt status: {:?} order_status: {:?}", arbt_status, order_status);
                        return Ok(())
                    },
                    OrderStatus::Rejected => {
                        //self.set_status(ArbtStatus::DONE);
                        info!("arbt {} status {:?}  {} order rejected: {:?}", self.id, self.status, self.btc_tusd_update().market_name(), self.btc_tusd_update());
                        return Ok(())
                    },
                    OrderStatus::Expired => {
                        //IOK response
                        warn!("arbt status: {:?} order_status: {:?}", arbt_status, order_status);
                        return Ok(())
                    }
                    OrderStatus::ExpiredInMatch => {
                        debug!("arbt status: {:?} order_status: {:?}", arbt_status, order_status);
                        return Ok(())
                    },
                }

            },
            ArbtStatus::FDUSDUSDT => {
                if self.btc_tusd_update().is_filled() &&
                   self.btc_fdusd_update().is_filled() &&
                   self.tusd_usdt_update().is_filled() &&
                   self.fdusd_usdt_update().is_filled()
                {
                    self.set_status(ArbtStatus::DONE);
                    return Ok(());
                }

                match order_status {

                    OrderStatus::New => {
                        debug!("arbt status: {:?} order_status: {:?}", arbt_status, order_status);
                        return Ok(())
                    },
                    OrderStatus::PartiallyFilled => {
                        // for partiall fills just proceed with next step in arbt_type flow
                        self.arbt_type.next_step(order_arbt_market)
                                     .and_then(|(market, side)| self.create_order_request(&market, &side))
                                     .and_then(|order| { self.hft_comm.send_order_request(order.into_mm()); Some(()) });

                    }
                    OrderStatus::Filled if order_arbt_market == ArbtMarket::FDUSDUSDT => {
                        // IMPORTANT! For FDUSDUSDT qty is in FDUSD but we are managing leftovers for USDT, and we 
                        // want cumulative_quote_asset_transacted_qty (USDT) leftovers to be taken care, otherwise we keep loosing USDT
                        self.fdusd_usdt_update().cummulative_quote_qty().and_then(|usdt_qty| {
                            let usdt_qty_rounded = usdt_qty.round_dp_with_strategy(0, rust_decimal::RoundingStrategy::MidpointAwayFromZero);
                            // most likely it will be negative and lower USDT we keep pushing thruh FDUSDUSDT
                            let leftovers = usdt_qty_rounded - usdt_qty;
                            self.add_leftovers(ArbtCoin::USDT, leftovers);

                            Some(())
                        });


                        self.filled_with_leftovers(ArbtCoin::USDT, filled);

                        // RULE change to next status only when filled and if arbt status equals filled order arbt market
                        while self.is_arbt_status_filled() {
                            self.status().arbt_market().and_then(|m| self.arbt_type.next_step(m))
                                                        .and_then(|(market, _side)| {
                                                            Some(self.set_status(market.arbt_status()))
                                                        }).or_else(|| {
                                                            // if next_step is None then we are done
                                                            Some(self.set_status(ArbtStatus::DONE))
                                                        });
                        }

                        // create new order for current arbt status from arbt type flow
                        self.status_market().and_then(|market| self.create_order_request(&market, &self.arbt_type.arbt_side(market)))
                                     .and_then(|order| { self.hft_comm.send_order_request(order.into_mm()); Some(()) });

                    },
                    OrderStatus::Filled => {
                        self.arbt_type.next_step(order_arbt_market)
                                     .and_then(|(market, side)| self.create_order_request(&market, &side))
                                     .and_then(|order| { self.hft_comm.send_order_request(order.into_mm()); Some(()) });
                    }
                    OrderStatus::Canceled => {
                        warn!("arbt status: {:?} order_status: {:?}", arbt_status, order_status);
                        return Ok(())
                    },
                    OrderStatus::PendingCancel => {
                        warn!("arbt status: {:?} order_status: {:?}", arbt_status, order_status);
                        return Ok(())
                    },
                    OrderStatus::Rejected => {
                        //self.set_status(ArbtStatus::DONE);
                        info!("arbt {} status {:?}  {} order rejected: {:?}", self.id, self.status, self.btc_tusd_update().market_name(), self.btc_tusd_update());
                        return Ok(())
                    },
                    OrderStatus::Expired => {
                        //IOK response
                        debug!("arbt status: {:?} order_status: {:?}", arbt_status, order_status);
                        return Ok(())
                    }
                    OrderStatus::ExpiredInMatch => {
                        debug!("arbt status: {:?} order_status: {:?}", arbt_status, order_status);
                        return Ok(())
                    },
                }
            },
            ArbtStatus::DONE => {
                debug!("NOP type: {} status: {:?} {:?}", self.arbt_type, self.status, order_update);
            },

        }
        Ok(())
    }

    fn create_order_request(&mut self, arbt_market: &ArbtMarket, side: &ArbtSide) -> Option<OrderRequest> {

        //self.check_avaliable_balance(market)?

        let order_request = match arbt_market {
            ArbtMarket::BTCTUSD => {
                // replacement for init_placing ?
                self.btc_tusd_order_request(side, None).map_err(|e| error!("btc_tusd_order_request error: {:?}", e)).ok()?
            }
            ArbtMarket::BTCFDUSD => {
                // do BTCFDUSD market request with side
                self.btc_fdusd_order_request(side, None).map_err(|e| error!("btc_fdusd_order_request error: {:?}", e)).ok()?
            },
            ArbtMarket::TUSDUSDT => {
                match self.tusd_usdt_order_request(side) {
                    Ok(order_request) => order_request,
                    Err(e) => {
                        match e.downcast_ref::<mmError>() {
                            Some(mmError::ArbtOrderRequestAlreadyFilled) => {
                                warn!("tusd_usdt_order_request error: {:?}", mmError::ArbtOrderRequestAlreadyFilled);
                                return None
                            },
                            Some(mmError::ArbtOrderRequestValueTooSmall) => {
                                warn!("tusd_usdt_order_request error: {:?}", mmError::ArbtOrderRequestValueTooSmall);
                                return None
                            },
                            _ => (),
                        }
                        error!("tusd_usdt_order_request error: {:?}", e);
                        // due to rounding errors and low order value we can get error
                        self.set_status(ArbtStatus::DONE);
                        return None
                    }
                }
            },
            ArbtMarket::FDUSDUSDT => {
                match self.fdusd_usdt_order_request(side) {
                    Ok(order_request) => order_request,
                    Err(e) => {
                        match e.downcast_ref::<mmError>() {
                            Some(mmError::ArbtOrderRequestAlreadyFilled) => {
                                warn!("fdusd_usdt_order_request error: {:?}", mmError::ArbtOrderRequestAlreadyFilled);
                                return None
                            },
                            Some(mmError::ArbtOrderRequestValueTooSmall) => {
                                warn!("fdusd_usdt_order_request error: {:?}", mmError::ArbtOrderRequestValueTooSmall);
                                return None
                            },
                            _ => (),
                        }
                        error!("fdusd_usdt_order_request error: {:?}", e);
                        // due to rounding errors and low order value we can get error
                        self.set_status(ArbtStatus::DONE);
                        return None
                    }
                }
            },
        };
        
        if let Some(qty) = self.arbt_pending_qty.get_mut(arbt_market) {
            *qty += Decimal::from_f64(order_request.quantity.unwrap_or_default()).unwrap_or_default();
        }

        Some(order_request)
    }

    fn btc_tusd_order_request(&mut self, arbt_side: &ArbtSide, quantity: Option<Decimal>) -> anyhow::Result<OrderRequest> {

        let quantity = if quantity.is_some() {
            quantity.unwrap()
        }
        else {
            self.arbt_quantity()?
        };

        // restore risk_factor
        //if self.risk_factor > dec!(0.25) {
        //    self.risk_factor = dec!(0.25);
        //}

        let m_tusd = self.market_best_set.btc_tusd();

        let profitable_price = self.market_best_set.calc_profitable_placing_price(&self.arbt_type, None);

        // place sell order for BTC/TUSD
        let tusd_price = match self.arbt_type {
            SELL_BTC_TUSD_BUY_FDUSD => {
                let mut price = if self.market_best_set.profit_sell_tusd_buy_fdusd_no_comm < dec!(0) {
                    profitable_price
                }
                else {
                    m_tusd.best_book.bid_price()
                };
                // avoid taker fee for maker with commission,
                // TODO are we still profitable?
                if price == m_tusd.best_book.bid_price() && m_tusd.market.taker_fee > dec!(0) {
                    price += m_tusd.market.price_increment;
                }
                price
            },
            BUY_BTC_TUSD_SELL_FDUSD => {
                let mut price = if self.market_best_set.profit_buy_tusd_sell_fdusd_no_comm < dec!(0) {
                    profitable_price
                }
                else {
                    m_tusd.best_book.ask_price()
                };
                if price == m_tusd.best_book.ask_price() && m_tusd.market.taker_fee > dec!(0) {
                    price -= m_tusd.market.price_increment
                }
                price
            }
            _ => unreachable!(),
        };

        // lets give some room from minmal order size 5
        if tusd_price * quantity < dec!(5) {
            //self.risk_factor = dec!(0.5);
            bail!("min order value {} too small increased risk factor to {:?}", tusd_price * quantity, self.risk_factor);
        }

        let symbol = m_tusd.market.name.clone();
        let order = OrderRequest {
            new_client_order_id: Some(self.new_client_order_id()),
            symbol,
            quantity: Some(quantity.to_f64().unwrap_or_default()),
            price: Some(tusd_price.to_f64().unwrap_or_default()),
            order_type: OrderType::LimitMaker,
            side: arbt_side.into(),
            time_in_force: None, //Some(TimeInForce::GTC),

            ..OrderRequest::default()
        };

        Ok(order)
    }

    fn btc_fdusd_order_request(&mut self, arbt_side: &ArbtSide, quantity: Option<Decimal>) -> anyhow::Result<OrderRequest> {

        let total_filled_so_far = self.market_filled_size(&ArbtMarket::BTCTUSD).unwrap_or_default();
        // so we handle partiall filled orders and min order size
        let pending_filled_so_far = self.arbt_pending_qty.get(&ArbtMarket::BTCFDUSD).copied().unwrap_or_default();
        let quantity_float = quantity.unwrap_or(total_filled_so_far - pending_filled_so_far);

        let (quantity, leftovers) = self.qty_and_leftovers(ArbtCoin::BTC, quantity_float);
        if !leftovers.is_zero() {
            info!("arbt {} {:?} using leftovers BTC {}", self.id, self.status(), leftovers);
        }

        let m_fdusd = self.market_best_set.btc_fdusd();
        let fdusd_price = match arbt_side {
            // increase our chances to get filled with FOK order
            ArbtSide::Buy => m_fdusd.best_book.ask_price() + m_fdusd.market.price_increment,
            ArbtSide::Sell => m_fdusd.best_book.bid_price() - m_fdusd.market.price_increment,
        };

        let fdusd_balance = {
            let balances = self.hft_comm.balances();
            let b = balances.read().unwrap();
            b.get_balance("FDUSD").ok_or(anyhow::anyhow!("FDUSD balance not found"))?
        };

        let required_funds = fdusd_price * quantity;
        if required_funds > fdusd_balance {
            //bail!("btc_fdusd_order_request filled qty {} in required {} FDUSD is more than fdusd_balance {}", quantity, required_funds, fdusd_balance);
            //TODO or continue with lower quantity ?
        }

        if !m_fdusd.market.taker_fee.is_zero() {
            // avoid taker fee ,TODO for now there is no fee, but put in comment just in case
            //price -= m_fdusd.market.min_provide_size;
        }

        // check and set minimal (NOMINAL) order value
        if fdusd_price * quantity < dec!(5) {
            bail!("min BTCFDUSD order value {} too small", fdusd_price * quantity);
        }

        // lock leftovers:
        let check_new_qty = self.get_qty_and_lock_leftovers(ArbtCoin::BTC, quantity_float);
        if check_new_qty != quantity {
            // double check qty calculation
            error!("arbt {} btc_fdusd_order_request quantity {} new quantity {} differes from check quantity {}", self.id, quantity_float, quantity, check_new_qty);
        }

        let symbol = m_fdusd.market.name.clone();
        /* let btc_fdusd_order = OrderRequest {
            new_client_order_id: Some(self.new_client_order_id()),
            symbol, //"BTCFDUSD".to_string(),
            quantity: Some(quantity.to_f64().unwrap_or_default()),
            //price: Some(fdusd_price.to_f64().unwrap_or_default()),
            order_type: OrderType::Market,
            side: arbt_side.into(),
            time_in_force: None, //Some(TimeInForce::IC),
            ..OrderRequest::default()
        }; */

        let btc_fdusd_order = OrderRequest {
            new_client_order_id: Some(self.new_client_order_id()),
            symbol, //"BTCFDUSD".to_string(),
            quantity: Some(quantity.to_f64().unwrap_or_default()),
            price: Some(fdusd_price.to_f64().unwrap_or_default()),
            order_type: OrderType::Limit,
            side: arbt_side.into(),
            time_in_force: Some(TimeInForce::FOK),
            ..OrderRequest::default()
        };
        

        Ok(btc_fdusd_order)
    }

    fn tusd_usdt_order_request(&mut self, arbt_side: &ArbtSide) -> anyhow::Result<OrderRequest> {

        let tusd_balance = {
            let balances = self.hft_comm.balances();
            let b = balances.read().unwrap();
            b.get_balance("TUSD").ok_or(anyhow::anyhow!("TUSD balance not found"))?
        };

        let total_filled_so_far = match self.arbt_type {
            SELL_BTC_TUSD_BUY_FDUSD => self.market_cummulative_quote_qty(&ArbtMarket::BTCTUSD).unwrap_or_default(),
            BUY_BTC_TUSD_SELL_FDUSD => self.market_filled_size(&ArbtMarket::FDUSDUSDT).unwrap_or_default(),
            _ => unreachable!(),
        };
        // so we handle partiall filled orders and min order size
        let pending_filled_so_far = self.arbt_pending_qty.get(&ArbtMarket::TUSDUSDT).copied().unwrap_or_default();
        let quantity_float = total_filled_so_far - pending_filled_so_far;
        let (quantity, _leftovers) = self.qty_and_leftovers(ArbtCoin::TUSD, quantity_float);

        let m_usdt = self.market_best_set.tusd_usdt();
        let usdt_price = match arbt_side {
            ArbtSide::Buy => m_usdt.best_book.ask_price(),
            ArbtSide::Sell => m_usdt.best_book.bid_price(),
        };
        let symbol = m_usdt.market.name.clone();
        let order_value = usdt_price * quantity;
        let order_value = order_value.round();

        match self.arbt_type {
            // we have already filled for BTCTUSD, (probably second time called due to partiall fill comming in after fill order update)
            SELL_BTC_TUSD_BUY_FDUSD if self.btc_tusd_update().is_filled() && quantity == dec!(0) => {
                return Err(mmError::ArbtOrderRequestAlreadyFilled.into());
            },
            BUY_BTC_TUSD_SELL_FDUSD if self.fdusd_usdt_update().is_filled() && quantity == dec!(0) => {
                return Err(mmError::ArbtOrderRequestAlreadyFilled.into());
            },
            // we got some partial fill that create value less than 5 so wait a bit more for more fill
            SELL_BTC_TUSD_BUY_FDUSD if !self.btc_tusd_update().is_filled() && order_value < dec!(5.0) => {
                return Err(mmError::ArbtOrderRequestValueTooSmall.into());
            },
            BUY_BTC_TUSD_SELL_FDUSD if !self.fdusd_usdt_update().is_filled() && order_value < dec!(5.0) => {
                return Err(mmError::ArbtOrderRequestValueTooSmall.into());
            },
            _ => (),
        }

        // previous order was filled and order value too small so just bail
        if order_value < dec!(5.0) {
            bail!("arbt {} quantity {} order value {} too small ", self.id, quantity, order_value);
        }
        //let tusd_qty = self.btc_tusd_update().last_or_cummulative_quote_qty();
        if total_filled_so_far <= dec!(0) {
            bail!("arbt {} tusd_usdt_order_request {:?} total_filled_so_far(market_cummulative_quote_qty) is <=0 so we can't convert to USDT: {:?}", self.id, self.arbt_type, self.btc_tusd_update());
        }

        if quantity > tusd_balance {
            info!("arbt {} tusd_usdt_order_request quantity {} is more than tusd_balance {} continue placing(slow balance update)", self.id, quantity, tusd_balance);
            //TODO or continue with lower quantity ?
            // account balance updates are slow
            //tusd_qty = Some(tusd_balance.round().to_f64().unwrap_or_default());
        }

        let check_new_qty = self.get_qty_and_lock_leftovers(ArbtCoin::TUSD, quantity_float);
        if check_new_qty != quantity {
            // double check qty calculation
            error!("arbt {} tusd_usdt_order_request quantity {} new quantity {} differes from check quantity {}", self.id, quantity_float, quantity, check_new_qty);
        }

        let order = OrderRequest {
            new_client_order_id: Some(self.new_client_order_id()),
            symbol,
            quantity: quantity.to_f64(),
            price: usdt_price.to_f64(),
            order_type: OrderType::Limit,
            side: arbt_side.into(),
            time_in_force: Some(TimeInForce::GTC),
            ..OrderRequest::default()
        };

        Ok(order)
    }

    fn fdusd_usdt_order_request(&mut self, arbt_side: &ArbtSide) -> anyhow::Result<OrderRequest> {

        let usdt_balance = {
            let balances = self.hft_comm.balances();
            let b = balances.read().unwrap();
            b.get_balance("USDT").ok_or(anyhow::anyhow!("USDT balance not found"))?
        };

        let total_filled_so_far = match self.arbt_type {
            SELL_BTC_TUSD_BUY_FDUSD => {
                //self.market_cummulative_quote_qty(&ArbtMarket::TUSDUSDT).unwrap_or_default()
                // we want to convert only the amount we need to have back
                self.market_cummulative_quote_qty(&ArbtMarket::BTCFDUSD).unwrap_or_default()
            },
            BUY_BTC_TUSD_SELL_FDUSD => self.market_cummulative_quote_qty(&ArbtMarket::BTCFDUSD).unwrap_or_default(),
            _ => unreachable!(),
        };

        let pending_filled_so_far = self.arbt_pending_qty.get(&ArbtMarket::FDUSDUSDT).copied().unwrap_or_default();
        let quantity_float = total_filled_so_far - pending_filled_so_far;

        let (quantity, new_leftovers) = self.qty_and_leftovers(ArbtCoin::USDT, quantity_float);

        if quantity_float != quantity {
            // add leftovers to quantity
            debug!("arbt {} fdusd_usdt_order_request quantity {} new quantity {} new leftovers {}", self.id, quantity_float, quantity, new_leftovers);
        }

        let m_fdusd = self.market_best_set.fdusd_usdt();
        let fdusd_price = match arbt_side {
            ArbtSide::Buy => m_fdusd.best_book.ask_price(),
            ArbtSide::Sell => m_fdusd.best_book.bid_price(),
        };

        let order_value = fdusd_price * quantity;
        let order_value = order_value.round();

        match self.arbt_type {
            // we have already filled for TUSDUSDT, (probably second time called due to partiall fill comming in after fill order update)
            SELL_BTC_TUSD_BUY_FDUSD if self.tusd_usdt_update().is_filled() && quantity == dec!(0) => {
                return Err(mmError::ArbtOrderRequestAlreadyFilled.into());
            },
            BUY_BTC_TUSD_SELL_FDUSD if self.btc_fdusd_update().is_filled() && quantity == dec!(0) => {
                return Err(mmError::ArbtOrderRequestAlreadyFilled.into());
            },
            // we got some partial fill that create value less than 5 so wait a bit more for more fill
            SELL_BTC_TUSD_BUY_FDUSD if !self.tusd_usdt_update().is_filled() && order_value < dec!(5.0) => {
                return Err(mmError::ArbtOrderRequestValueTooSmall.into());
            },
            BUY_BTC_TUSD_SELL_FDUSD if !self.btc_fdusd_update().is_filled() && order_value < dec!(5.0) => {
                return Err(mmError::ArbtOrderRequestValueTooSmall.into());
            },
            _ => (),
        }

        // previous order was filled and order value too small so just bail
        if order_value < dec!(5.0) {
            bail!("arbt {} quantity {} order value {} too small ", self.id, quantity, order_value);
        }

        // place order to convert usdt to fdusd (buy fdusd with usdt) (only by filled qty)
        if total_filled_so_far <= dec!(0) {
            bail!("fdusd_usdt_order_request total_filled_so_far is zero: {:?}", self.tusd_usdt_update());
        }

        //TODO does not make sense to check with balance for BUY_BTC_TUSD_SELL_FDUSD
        if quantity > usdt_balance {
            warn!("fdusd_usdt_new_order filled qty {} is more than usdt_balance {}", quantity, usdt_balance);
            //filled = usdt_balance;
        }

        //get new qty and lock leftovers
        let check_new_qty = self.get_qty_and_lock_leftovers(ArbtCoin::USDT, quantity_float);
        if check_new_qty != quantity {
            // double check qty calculation
            error!("arbt {} fdusd_usdt_order_request quantity {} new quantity {} differes from check quantity {}", self.id, quantity_float, quantity, check_new_qty);
        }
        let symbol = m_fdusd.market.name.clone();
        //price.rescale(m_fdusd.market.price_precision);
        let order = OrderRequest {
            new_client_order_id: Some(self.new_client_order_id()),
            symbol,
            quantity: Some(quantity.to_f64().unwrap_or_default()),
            price: Some(fdusd_price.to_f64().unwrap_or_default()),
            order_type: OrderType::Limit,
            side: arbt_side.into(),
            time_in_force: Some(TimeInForce::GTC),
            ..OrderRequest::default()
        };

        Ok(order)
    }

    pub fn update_cancel_replace(&mut self, replaced: OrderCanceledReplaced) -> anyhow::Result<()> {

        let new_order_id = replaced.new_order_response.order_id;
        let update = self.set_place_order(replaced.new_order_response)?;
        if update.order_update().is_some_and(|ou| ou.order_id != new_order_id ) {
            update.set_order_update(None)?;
        }

        // current market best set becomes arbt_market_best_set because we changed order with cancel_replace
        self.arbt_market_best_set = self.market_best_set.clone();

        if let ArbtStatus::BTCTUSD(BtcTusdStatusStep::CancelReplacing) = self.status() {
            self.set_status(ArbtStatus::BTCTUSD(BtcTusdStatusStep::Placing));
        }
        Ok(())
    }

    pub fn add_leftovers(&self, coin: ArbtCoin, value: Decimal) -> Decimal {

        let lock = self.hft_comm.leftovers();
        let mut leftovers = lock.write().unwrap();

        if value.is_zero() {
            return leftovers.get(coin);
        }

        leftovers.add(coin, value, self.id)
    }

    /// Returns new quantity and new leftovers value
    pub fn qty_and_leftovers(&self, coin: ArbtCoin, quantity: Decimal) -> (Decimal, Decimal) {
        let lock = self.hft_comm.leftovers();
        let leftovers = lock.read().unwrap();

        leftovers.get_rounded_qty_with_leftovers(coin, quantity)
    }

    /// Returns new quantity and locks leftovers value
    pub fn get_qty_and_lock_leftovers(&self, coin: ArbtCoin, quantity: Decimal) -> Decimal {
        let lock = self.hft_comm.leftovers();
        let mut leftovers = lock.write().unwrap();

        leftovers.get_and_lock(coin, quantity, self.id)
    }
    pub fn used_leftovers(&self, coin: ArbtCoin) -> Decimal {
        let lock = self.hft_comm.leftovers();
        let leftovers = lock.read().unwrap();

        leftovers.get_locked(coin, self.id)
    }

    pub fn filled_with_leftovers(&self, coin: ArbtCoin, filled: Decimal) {

        let used = self.used_leftovers(coin);
        if used.is_zero() {
            return;
        }
        
        let lock = self.hft_comm.leftovers();
        let mut leftovers = lock.write().unwrap();

        if filled > used {
            // inform leftovers that something was filled
            // WARNING we handle here basic scenario when whole order was filled
            // if order was partiall filled then we should see first if base qty was filled and
            // then how much overlapped with leftovers if any; too complex for now
            leftovers.filled(coin, used, self.id);
        }
    }

    fn set_next_status(&mut self) {
        self.status.arbt_market().and_then(|m| self.arbt_type.next_step(m))
                            .and_then(|(market, _side)| {
                                Some(self.set_status(market.arbt_status()))
                            }).or_else(|| {
                                // if next_step is None then we are done
                                Some(self.set_status(ArbtStatus::DONE))
                            });
    }

}

#[async_trait]
impl<'a, T> Arbt<'a, T> for ArbtMakerBtcUsd<'a, T> where T: ExchangeCommunication + ArbtLeftoversTrait + Send + Sync {

    async fn new(hft_comm: &'a T, arbt_type: ArbtType, market_best_set: MarketBestSet) -> anyhow::Result<Self> {

        let arbt_id = rand::random::<i32>().abs();
        let arbt_update = HashMap::from([
            (ArbtMarket::BTCTUSD, ArbtOrderUpdate::new("BTCTUSD")),
            (ArbtMarket::BTCFDUSD, ArbtOrderUpdate::new("BTCFDUSD")),
            (ArbtMarket::TUSDUSDT, ArbtOrderUpdate::new("TUSDUSDT")),
            (ArbtMarket::FDUSDUSDT, ArbtOrderUpdate::new("FDUSDUSDT")),
        ]);

        let arbt_pending_qty = HashMap::from([
            (ArbtMarket::BTCTUSD, dec!(0)),
            (ArbtMarket::BTCFDUSD, dec!(0)),
            (ArbtMarket::TUSDUSDT, dec!(0)),
            (ArbtMarket::FDUSDUSDT, dec!(0)),
        ]);

        let arbt = ArbtMakerBtcUsd {
            id: arbt_id as u64,
            arbt_type,
            //created_at: SystemTime::now(),
            hft_comm,
            status: ArbtStatus::default(),
            arbt_market_best_set: market_best_set.clone(),
            market_best_set,
            //btc_tusd_update: ArbtOrderUpdate::new("BTCTUSD"),
            //btc_fdusd_update: ArbtOrderUpdate::new("BTCFDUSD"),
            //tusd_usdt_update: ArbtOrderUpdate::new("TUSDUSDT"),
            //fdusd_usdt_update: ArbtOrderUpdate::new("FDUSDUSDT"),
            client_order_id_counter: 0,
            risk_factor: dec!(0.4),
            arbt_update,
            arbt_pending_qty
        };

        // can fail due to min value order size
        arbt.arbt_quantity()?;

        let db = arbt.hft_comm.db();
        let arbt_type_enum = arbt.arbt_type.clone().into();
        let arbt_entity = arbt::ActiveModel {
            arbt_id: Set(arbt_id),
            arbt_type: Set(arbt_type_enum),
            created_at: Set(Local::now().naive_local()),
            ..Default::default()
        };
        //tokio::spawn(async move {
            arbt_entity.insert(&*db).await.map_err(|e| anyhow::anyhow!("arbt::ActiveModel insert error: {:?}", e))?;
        //});


        Ok(arbt)
    }

    fn id(&self) -> u64 {
        self.id
    }

    fn get_update_by_name_mut(&mut self, market_name: &str) -> Option<&mut ArbtOrderUpdate> {
        match market_name {
            "BTCTUSD" => self.arbt_update.get_mut(&ArbtMarket::BTCTUSD),
            "BTCFDUSD" => self.arbt_update.get_mut(&ArbtMarket::BTCFDUSD),
            "TUSDUSDT" => self.arbt_update.get_mut(&ArbtMarket::TUSDUSDT),
            "FDUSDUSDT" => self.arbt_update.get_mut(&ArbtMarket::FDUSDUSDT),
            _ => None,
        }
    }

    #[track_caller]
    fn set_status(&mut self, status: ArbtStatus) {
        let caller_location = std::panic::Location::caller();
        info!("arbt {} {}:{} status {:?} -> {:?}", self.id, caller_location.file(), caller_location.line(), self.status, status);
        self.status = status;
        if status == ArbtStatus::DONE {
            info!("arbt {} is DONE", self.id);
        }
    }
    fn market_best_set(&self) -> &MarketBestSet {
        &self.market_best_set
    }

    fn markets_orders_updates(&self) -> Vec<&ArbtOrderUpdate> {
        vec![
            &self.btc_tusd_update(),
            &self.btc_fdusd_update(),
            &self.tusd_usdt_update(),
            &self.fdusd_usdt_update(),
        ]
    }

    fn status(&self) -> ArbtStatus {
        self.status
    }

    async fn init_placing(&mut self) -> anyhow::Result<OrderRequest> {

        /* // arbt_quantity() uses self.risk_factor
        let quantity = self.arbt_quantity()?;

        // restore risk_factor
        if self.risk_factor > dec!(0.25) {
            self.risk_factor = dec!(0.25);
        }

        let m_tusd = self.market_best_set.btc_tusd();

        // place sell order for BTC/TUSD
        let mut tusd_price = m_tusd.best_book.bid_price;

        // avoid taker fee for maker with commission
        if m_tusd.market.taker_fee > dec!(0) {
            tusd_price += m_tusd.market.price_increment;
        }

        // lets give some room from minmal order size 5
        if tusd_price * quantity < dec!(5) {
            self.risk_factor = dec!(0.5);
            bail!("min order value {} too small increased risk factor to {:?}", tusd_price * quantity, self.risk_factor);
        }

        let symbol = m_tusd.market.name.clone();
        let btc_order = match self.arbt_type {
            BUY_BTC_TUSD_SELL_FDUSD => {
                OrderRequest {
                    new_client_order_id: Some(self.new_client_order_id()),
                    symbol,
                    quantity: Some(quantity.to_f64().unwrap_or_default()),
                    price: Some(tusd_price.to_f64().unwrap_or_default()),
                    order_type: OrderType::LimitMaker,
                    side: OrderSide::Buy,
                    time_in_force: None, //Some(TimeInForce::GTC),

                    ..OrderRequest::default()
                }
            },
            SELL_BTC_TUSD_BUY_FDUSD => {
                OrderRequest {
                    new_client_order_id: Some(self.new_client_order_id()),
                    symbol,
                    quantity: Some(quantity.to_f64().unwrap_or_default()),
                    price: Some(tusd_price.to_f64().unwrap_or_default()),
                    order_type: OrderType::LimitMaker,
                    side: OrderSide::Sell,
                    time_in_force: None, // time_in_force: Some(TimeInForce::GTC) for Limit
    
                    ..OrderRequest::default()
                }
            },
            _ => bail!("unknown arbt_type {:?}", self.arbt_type),
        }; */

        let (_market, side) = self.arbt_type.first_step();
        let btc_order = self.btc_tusd_order_request(&side, None)?;
        self.hft_comm.send_order_request(btc_order.clone().into_mm());

        Ok(btc_order)
    }

    //#[instrument]
    async fn btc_tusd_order_updated(&mut self) -> anyhow::Result<()> {

        let order_update = self.btc_tusd_update().order_update().unwrap().clone();
        self.update_order_update(order_update)?;

        /* match self.status {
            ArbtStatus::BTCTUSD(_step) => {
                let filled = self.btc_tusd_update().filled_size();
                // initial update or LimitMaker cancelation
                if filled.is_zero() && (self.btc_tusd_update().is_new() || self.btc_tusd_update().is_canceled()) {
                    return Ok(())
                }
                else if self.btc_tusd_update().is_rejected() {
                    //we are done keep placing with new arbt
                    self.set_status(ArbtStatus::DONE);
                    info!("arbt {} status {:?}  {} order rejected: {:?}", self.id, self.status, self.btc_tusd_update().market_name(), self.btc_tusd_update());
                    return Ok(())
                }
                else if filled.is_zero() {
                    info!("btc_tusd_order_updated filled is zero: {:?}", self.btc_tusd_update());
                    //update_market_best_set will place new order (cancel replace)
                    return Ok(());
                }

                // for maker we wait first for BTCTUSD,
                // Switch to next step
                self.set_status(ArbtStatus::BTCFDUSD(BtcFdusdStatusStep::Placing));

                // TODO what about errors?
                self.btc_fdusd_new_order(Some(filled))?;

                self.tusd_usdt_new_order()?;
            },
            ArbtStatus::BTCFDUSD(_step) => {
                //just btc_tusd_update got an update
                debug!("NOP {} status: {:?} btc_tusd_order_updated: {:?}", self.id, self.status, self.btc_tusd_update());
            },
            ArbtStatus::TUSDUSDT => {
                debug!("NOP {} status: {:?} btc_tusd_order_updated: {:?}", self.id, self.status, self.btc_tusd_update());
            },
            ArbtStatus::FDUSDUSDT => {
                debug!("NOP {} status: {:?} btc_tusd_order_updated: {:?}", self.id, self.status, self.btc_tusd_update());
            },
            ArbtStatus::DONE => {
                debug!("NOP {} status: {:?} btc_tusd_order_updated: {:?}", self.id, self.status, self.btc_tusd_update());
            },
        } */

        Ok(())
    }

    //#[instrument]
    async fn btc_fdusd_order_updated(&mut self) -> anyhow::Result<()> {

        let order_update = self.btc_fdusd_update().order_update().unwrap().clone();
        self.update_order_update(order_update)?;

        /* match self.status {
            ArbtStatus::BTCTUSD(_step) => {
                debug!("NOP {} status: {:?} btc_fdusd_order_updated: {:?}", self.id, self.status, self.btc_fdusd_update());
            },
            ArbtStatus::BTCFDUSD(step) => {

                if step == BtcFdusdStatusStep::Placing && self.btc_fdusd_update().is_expired() { // will place again in market price change
                    self.set_status(ArbtStatus::BTCFDUSD(BtcFdusdStatusStep::Expired));
                    return Ok(())
                }

                if self.btc_fdusd_update().is_filled() {
                    // update_market_best_set() will post if order cancelled or something
                    self.set_status(ArbtStatus::TUSDUSDT);
                }
                if self.btc_fdusd_update().is_filled() && self.tusd_usdt_update().is_filled() {
                    self.set_status(ArbtStatus::FDUSDUSDT);
                }
                if self.btc_fdusd_update().is_filled() && self.tusd_usdt_update().is_filled() && self.fdusd_usdt_update().is_filled() {
                    self.set_status(ArbtStatus::DONE);
                }
                
                if self.status == ArbtStatus::FDUSDUSDT && self.fdusd_usdt_update().is_none() {
                    self.fdusd_usdt_new_order()?;
                }
            },
            ArbtStatus::TUSDUSDT => {
                debug!("NOP {} status: {:?} btc_fdusd_order_updated: {:?}", self.id, self.status, self.btc_fdusd_update());
            },
            ArbtStatus::FDUSDUSDT => {
                if self.btc_tusd_update().is_filled() &&
                   self.btc_fdusd_update().is_filled() &&
                   self.tusd_usdt_update().is_filled() &&
                   self.fdusd_usdt_update().is_filled()
                {
                    self.set_status(ArbtStatus::DONE);
                }
            },
            ArbtStatus::DONE => {
                debug!("NOP status: {:?} btc_fdusd_order_updated: {:?}", self.status, self.btc_fdusd_update());
            },
        } */
        
        Ok(())
    }

    //#[instrument]
    async fn tusd_usdt_order_updated(&mut self) -> anyhow::Result<()> {

        let order_update = self.tusd_usdt_update().order_update().unwrap().clone();
        self.update_order_update(order_update)?;

        /* match self.status {
            ArbtStatus::BTCTUSD(_step) => {
                debug!("NOP {} status: {:?} tusd_usdt_order_updated: {:?}", self.id, self.status, self.tusd_usdt_update());
            },
            ArbtStatus::BTCFDUSD(_step) => {
                if self.tusd_usdt_update().is_filled() && self.fdusd_usdt_update().is_none() {
                    self.fdusd_usdt_new_order()?;
                }
            },
            ArbtStatus::TUSDUSDT => {
                if self.btc_fdusd_update().is_filled() && self.tusd_usdt_update().is_filled() {
                    self.set_status(ArbtStatus::FDUSDUSDT);
                }
                else if self.tusd_usdt_update().is_new() {
                    // Do nothing
                    return Ok(())
                }
                else if self.tusd_usdt_update().is_canceled() || self.tusd_usdt_update().is_expired() {
                    // TODO repeat somehow this order? balance error?
                    self.set_status(ArbtStatus::DONE);
                    bail!("TODO arbt {} status {:?}  TUSDUSDT order failed: {:?}", self.id, self.status, self.tusd_usdt_update());
                }

                if self.tusd_usdt_update().is_filled() && self.fdusd_usdt_update().is_none() { // TODO should we add steps?
                    self.fdusd_usdt_new_order()?;
                }
            },
            ArbtStatus::FDUSDUSDT => {
                if self.btc_tusd_update().is_filled() &&
                   self.btc_fdusd_update().is_filled() &&
                   self.tusd_usdt_update().is_filled() &&
                   self.fdusd_usdt_update().is_filled()
                {
                    self.set_status(ArbtStatus::DONE);
                }
            },
            ArbtStatus::DONE => {
                debug!("NOP status: {:?} tusd_usdt_order_updated: {:?}", self.status, self.tusd_usdt_update());
            },
        } */

        Ok(())
    }

    //#[instrument]
    async fn fdusd_usdt_order_updated(&mut self) -> anyhow::Result<()> {

        let order_update = self.fdusd_usdt_update().order_update().unwrap().clone();
        self.update_order_update(order_update)?;

        // bought fdusd with usdt
        // check if fdusd is done, then mark arbt as done, and calculate profit ?

        /* match self.status {
            ArbtStatus::BTCTUSD(_step) => {
                debug!("NOP {} status: {:?} fdusd_usdt_order_updated: {:?}", self.id, self.status, self.fdusd_usdt_update());
            },
            ArbtStatus::BTCFDUSD(_step) => {
                debug!("NOP {} status: {:?} fdusd_usdt_order_updated: {:?}", self.id, self.status, self.fdusd_usdt_update());
            },
            ArbtStatus::TUSDUSDT => {
                debug!("NOP {} status: {:?} fdusd_usdt_order_updated: {:?}", self.id, self.status, self.fdusd_usdt_update());
            },
            ArbtStatus::FDUSDUSDT => {
                if self.btc_tusd_update().is_filled() &&
                   self.btc_fdusd_update().is_filled() &&
                   self.tusd_usdt_update().is_filled() &&
                   self.fdusd_usdt_update().is_filled()
                {
                    self.set_status(ArbtStatus::DONE);
                }
                else if self.fdusd_usdt_update().is_canceled() {
                    error!("order update FDUSDUSDT is canceled: {:?}", self.fdusd_usdt_update());
                    //TODO repeat somehow this order?
                    self.set_status(ArbtStatus::DONE);
                }
            },
            ArbtStatus::DONE => {
                debug!("NOP status: {:?} fdusd_usdt_order_updated: {:?}", self.status, self.fdusd_usdt_update());
            },
        } */
        Ok(())
    }

    //#[instrument]
    async fn update_market_best_set(&mut self, market_best_set: MarketBestSet) -> anyhow::Result<()> {
        // Prices have changed so we need to update orders

        //let placing_profit = self.arbt_market_best_set.profit_sell_tusd_buy_fdusd_no_comm;
        let new_profit = market_best_set.profit_no_comm_for_arbt_type(&self.arbt_type);

        let now = SystemTime::now().duration_since(SystemTime::UNIX_EPOCH)?.as_millis();

        // udate current market best set
        self.market_best_set = market_best_set;

        match self.status {
            ArbtStatus::BTCTUSD(step) => {
                if self.btc_tusd_update().is_none() {
                    //bail!("update_market_best_set status {:?}: btc_tusd_update empty: {:?}", self.status, self.btc_tusd_update)
                    // can happen before we place enything so no need to be fatal
                    return Ok(())
                }
                // when rejected wait for new order update
                if self.btc_tusd_update().is_filled() || self.btc_tusd_update().is_rejected() {
                    return Ok(())
                }

                let m_tusd = self.market_best_set.btc_tusd();
                let current_order_price = self.btc_tusd_update().price().ok_or(anyhow!("update_market_best_set status {:?}: btc_tusd_update price is None: {:?}", self.status, self.btc_tusd_update()))?;
                
                // avoid taker fee
                let tusd_price = match self.arbt_type.btctusd {
                    ArbtSide::Sell => m_tusd.best_book.bid_price() + m_tusd.market.price_increment,
                    ArbtSide::Buy => m_tusd.best_book.ask_price() - m_tusd.market.price_increment,
                };

                // We stopped to be profitable so cancel replace with profitable price
                let profitable_price = self.market_best_set.calc_profitable_placing_price(&self.arbt_type, None);

                // keep current price(current order) if we are still profitable
                if current_order_price == tusd_price && new_profit > PROFIT_LEVEL {
                    // slow down debugging messages
                    if now % 1000 == 0 {
                        info!("update_market_best_set: still waiting: {:?} placing price {:?} market price {:?}", self.id, current_order_price, tusd_price);
                    }
                }
                else if current_order_price == profitable_price {
                    // slow down debugging messages
                    if now % 1000 == 0 {
                        info!("update_market_best_set: still waiting with profitable price: {:?} placing price {:?} profitable price {:?}", self.id, current_order_price, profitable_price);
                    }
                }
                else if new_profit < PROFIT_LEVEL && step == BtcTusdStatusStep::Placing {

                    let remaining = self.btc_tusd_update().remaining_size();
                    //LimitMaker sends weird almost empty transaction back, so wait for order update
                    if remaining.is_none() {
                        return Ok(())
                    }

                    let mut quantity = remaining.unwrap();
                    quantity.rescale(m_tusd.market.qty_precision);
                    if quantity <= dec!(0) {
                        self.set_status(ArbtStatus::DONE);
                        bail!("btc_tusd replace cancel orders min quantity is 0 {:?}", self.btc_tusd_update());
                    }

                    let value = quantity * tusd_price;
                    if value < dec!(5) {
                        warn!("update_market_best_set arbt {} {:?} remaining_qty BTC {} value {} is less then min size 5 canceling order", self.id, self.status(), quantity, value);
                        let order_cancelation = OrderCancellation {
                            symbol: self.btc_tusd_update().market_name().to_string(),
                            order_id: Some(self.btc_tusd_update().order_id()),
                            orig_client_order_id: self.btc_tusd_update().client_order_id().clone(),
                            new_client_order_id: Some(self.new_client_order_id()),
                            recv_window: None,
                        };
                        self.hft_comm.cancel_order(order_cancelation.into_mm());
                    }
                    else {
                        // place sell order for BTC/TUSD
                        let cancel_replace = CancelReplaceRequest {
                                new_client_order_id: Some(self.new_client_order_id()),
                                symbol: self.btc_tusd_update().market_name().to_string(),
                                cancel_order_id: Some(self.btc_tusd_update().order_id()),
                                quantity: Some(quantity.to_f64().unwrap_or_default()),
                                price: Some(profitable_price.to_f64().unwrap_or_default()),
                                order_type: OrderType::LimitMaker,
                                side: self.btc_tusd_update().order_side().unwrap_or(self.arbt_type.btctusd.into()),
                                time_in_force: None, //Some(TimeInForce::GTC),
                                ..CancelReplaceRequest::default()
                        };

                        self.set_status(ArbtStatus::BTCTUSD(BtcTusdStatusStep::CancelReplacing));
                        self.hft_comm.cancel_replace_order(cancel_replace.into_mm());
                    }
                }
                // new price but still profitable so adjust price
                else if new_profit > PROFIT_LEVEL && step == BtcTusdStatusStep::Placing {

                    let remaining = self.btc_tusd_update().remaining_size();
                    //LimitMaker sends weird almost empty transaction back, so wait for order update
                    if remaining.is_none() {
                        return Ok(())
                    }

                    let mut quantity = remaining.unwrap();
                    quantity.rescale(m_tusd.market.qty_precision);
                    if quantity <= dec!(0) {
                        self.set_status(ArbtStatus::DONE);
                        bail!("btc_tusd replace cancel orders min quantity is 0 {:?}", self.btc_tusd_update());
                    }

                    let value = quantity * tusd_price;
                    if value < dec!(5) {
                        warn!("update_market_best_set arbt {} {:?} remaining_qty BTC {} value {} is less then min size 5 canceling order", self.id, self.status(), quantity, value);
                        let order_cancelation = OrderCancellation {
                            symbol: self.btc_tusd_update().market_name().to_string(),
                            order_id: Some(self.btc_tusd_update().order_id()),
                            orig_client_order_id: self.btc_tusd_update().client_order_id().clone(),
                            new_client_order_id: Some(self.new_client_order_id()),
                            recv_window: None,
                        };
                        self.hft_comm.cancel_order(order_cancelation.into_mm());
                    }
                    else {
                        // place sell order for BTC/TUSD
                        let cancel_replace = CancelReplaceRequest {
                                new_client_order_id: Some(self.new_client_order_id()),
                                symbol: self.btc_tusd_update().market_name().to_string(),
                                cancel_order_id: Some(self.btc_tusd_update().order_id()),
                                quantity: Some(quantity.to_f64().unwrap_or_default()),
                                price: Some(tusd_price.to_f64().unwrap_or_default()),
                                order_type: OrderType::LimitMaker,
                                side: self.btc_tusd_update().order_side().unwrap_or(self.arbt_type.btctusd.into()),
                                time_in_force: None, //Some(TimeInForce::GTC),
                                ..CancelReplaceRequest::default()
                        };
                        self.set_status(ArbtStatus::BTCTUSD(BtcTusdStatusStep::CancelReplacing));
                        self.hft_comm.cancel_replace_order(cancel_replace.into_mm());
                    }
                }
                else {
                    info!("update_market_best_set: still waiting: {:?} {:?} placing price {:?} market price {:?}", self.id, self.status, current_order_price, tusd_price);
                }

            },
            ArbtStatus::BTCFDUSD(_step) => {
                debug!("NOP update_market_best_set: arbt {} status: {:?}", self.id, self.status);
                /* match step {
                    BtcFdusdStatusStep::Placing => {
                        // nothing updated yet
                        if self.btc_fdusd_update().is_none() {
                            return Ok(())
                        }
        
                        // keep waiting for updates
                        if self.btc_fdusd_update().is_new() {
                            return Ok(())
                        }
                    },
                    // TODO expired is a status for IOK type of order (immendiate or kill)
                    BtcFdusdStatusStep::Expired => {
                        //if self.btc_fdusd_update.is_canceled() || self.btc_fdusd_update.is_expired() - this can be intertwined with PriceChanged event
                        error!("BTCFDUSD expired update_market_best_set: arbt {} status: {:?} btc_fdusd_update: {:?}", self.id, self.status, self.btc_fdusd_update());
                        todo!("BTCFDUSD we use market order not Limit IOK");
                        //self.set_status(ArbtStatus::BTCFDUSD(BtcFdusdStatusStep::Placing));
                        //self.redo_btc_fdusd_order()?;
                    },
                } */
            },
            ArbtStatus::TUSDUSDT => {
                debug!("NOP update_market_best_set: arbt {} status: {:?}", self.id, self.status);
                //TODO check if we need to cancel and replace (pending?) tusd_usdt order?
                
            }
            ArbtStatus::FDUSDUSDT => {
                debug!("NOP update_market_best_set: arbt {} status: {:?}", self.id, self.status);
                // Let's just wait for placing or order update to mark it as done

                //if self.btc_fdusd_update.is_canceled() || self.btc_fdusd_update.is_expired() {
                //    self.redo_btc_fdusd_order(settings).await?;
                //}

                /* if self.btc_tusd_update.is_filled() &&
                   self.btc_fdusd_update.is_filled() &&
                   self.tusd_usdt_update.is_filled() &&
                   self.fdusd_usdt_update.is_filled()
                {
                    self.set_status(ArbtStatus::DONE);
                }
                else if self.fdusd_usdt_update.is_canceled() {
                    error!("order update FDUSDUSDT is canceled: {:?}", self.fdusd_usdt_update);
                    //TODO redo somehow this order?
                    self.set_status(ArbtStatus::DONE);
                } */
            },
            ArbtStatus::DONE => {
                debug!("NOP update_market_best_set: arbt {} status: {:?}", self.id, self.status);
            },
        }
        Ok(())
    }


}



#[cfg(test)]
mod tests {

    use std::sync::{Arc, RwLock};

    use anyhow::Ok;
    use binance::{account::OrderCancellation, rest_model::{AccountInformation, AccountType, Balance, ExecutionType, OrderCanceled, OrderStatus, OrderType, Transaction}, ws_model::OrderUpdate};
    use mm::model::StrategySide;
    use sea_orm::{DatabaseConnection, Schema, DbBackend, ConnectionTrait, Database};

    use crate::involved;
    use crate::model::{SELL_BTC_TUSD_BUY_FDUSD, BUY_BTC_TUSD_SELL_FDUSD};
    use crate::model::MarketBestSet;
    use crate::model::BtcFdusdStatusStep;
    use entity;
    use entity::arbt::Entity as ArbtEntity;
    use crate::arbt;
    use crate::arbt::ArbtLeftovers;

    use super::*;
    use mm::{common_test, model::{ExchangeDatabase, StrategyOrder, StrategyOrderType}};

    fn init_logger() {
        let _ = env_logger::builder()
            //.format_module_path(true)
            //.default_format()
            // Ensure events are captured by `cargo test`
            //.is_test(true)
            // Ignore errors initializing the logger if tests race to configure it
            .try_init();
    }

    #[derive(Clone, Debug)]
    struct FakeHftCommunicationFdusd {
        pub fhc: common_test::FakeHftCommunication,
        leftovers: Arc<RwLock<ArbtLeftovers>>,
    }

    impl FakeHftCommunicationFdusd {
        async fn new() -> anyhow::Result<Self> {
            let fake_hft_communication = common_test::FakeHftCommunication::new().await?;
            let db = fake_hft_communication.db();
            let schema = Schema::new(DbBackend::Sqlite);
            let stmt = schema.create_table_from_entity(ArbtEntity);
            db.execute(db.get_database_backend().build(&stmt)).await?;

            let stmt = schema.create_table_from_entity(entity::arbt_leftovers::Entity);
            db.execute(db.get_database_backend().build(&stmt)).await?;

            let stmt = schema.create_table_from_entity(entity::arbt_leftovers_log::Entity);
            db.execute(db.get_database_backend().build(&stmt)).await?;

            let leftovers = Arc::new(RwLock::new(ArbtLeftovers::new(fake_hft_communication.db().clone())));

            Ok(FakeHftCommunicationFdusd {
                fhc: fake_hft_communication,
                leftovers,
            })
        }

        // fn balances(&self) -> Arc<RwLock<AccountInformation>> {
        //     self.fhc.balances()
        // }

        pub fn cancel_replace_requests(&self) -> Arc<RwLock<Vec<mm::model::MmOrderModify>>> {
            self.fhc.cancel_replace_requests()
        }
    }

    impl mm::model::ExchangeDatabase for FakeHftCommunicationFdusd {
        fn db(&self) -> Arc<DatabaseConnection> {
            self.fhc.db()
        }
    }

    impl ExchangeCommunication for FakeHftCommunicationFdusd {
        fn send_order_request(&self, order: mm::model::MmOrder) -> Option<mm::model::MmOrder> {
            self.fhc.send_order_request(order)
        }
        fn cancel_order(&self, order_cancel: mm::model::MmOrderCancel) -> bool {
            self.fhc.cancel_order(order_cancel)
        }
        fn cancel_replace_order(&self, order_modify: mm::model::MmOrderModify) {
            self.fhc.cancel_replace_order(order_modify)
        }
        fn is_cancel_replace_atomic(&self) -> bool {
            self.fhc.is_cancel_replace_atomic()
        }
        fn request_account_balance_update(&self) -> Vec<mm::model::Balance> {
            todo!()
        }
        fn get_best_book(&self, _market: &mm::model::StrategyMarket) -> tokio::task::JoinHandle<anyhow::Result<mm::model::BestBook>> {
            todo!()
        }
        fn order_requests(&self) -> Arc<RwLock<Vec<mm::model::MmOrder>>> {
            self.fhc.order_requests()
        }
        fn order_cancellations(&self) -> Arc<RwLock<Vec<mm::model::MmOrderCancel>>> {
            self.fhc.order_cancellations()
        }
        fn cancel_replace_requests(&self) -> Arc<RwLock<Vec<mm::model::MmOrderModify>>> {
            self.fhc.cancel_replace_requests()
        }
    }

    impl ArbtLeftoversTrait for FakeHftCommunicationFdusd {
        fn leftovers(&self) -> Arc<RwLock<ArbtLeftovers>> {
            self.leftovers.clone()
        }
        fn send_arbt_pause(&self, _arbt_id: u64, _pause: u64) {
            todo!("send_arbt_pause");
        }
        fn balances(&self) -> Arc<RwLock<AccountInformation>> {
            Arc::new(RwLock::new(mm::common_test::account_information()))
        }
    }


    #[tokio::test]
    #[ignore = "stale expected arbitrage values; kept for reference"]
    async fn test_double_post_profitable_price() -> anyhow::Result<()> {
        init_logger();

        let markets = involved::strategy_markets_conf();
        let mut market_best_set = MarketBestSet::new_from_vec(markets);
        crate::model::tests::sample_data_for_btc_tusd_sell(&mut market_best_set);
        // nothing is profitable so post on both sides with profitable price
        assert_eq!(market_best_set.arbt_type(), None);


        let hft_comm = FakeHftCommunicationFdusd::new().await?;

        let mut arbt_sell_tusd = ArbtMakerBtcUsd::new(&hft_comm, SELL_BTC_TUSD_BUY_FDUSD, market_best_set.clone()).await?;
        let mut arbt_buy_tusd = ArbtMakerBtcUsd::new(&hft_comm, BUY_BTC_TUSD_SELL_FDUSD, market_best_set.clone()).await?;

        // depending on market_best_set we can have different status
        let order_request = arbt_sell_tusd.init_placing().await?;
        assert_eq!(arbt_sell_tusd.status(), ArbtStatus::BTCTUSD(BtcTusdStatusStep::Placing));
        assert_eq!(order_request.symbol, "BTCTUSD");
        assert_eq!(order_request.side, OrderSide::Sell);
        assert_eq!(order_request.order_type, OrderType::LimitMaker);
        assert_eq!(order_request.price, Some(market_best_set.calc_profitable_placing_price(&SELL_BTC_TUSD_BUY_FDUSD, None).to_f64().unwrap_or_default()));
        assert_eq!(order_request.quantity, Some(arbt_sell_tusd.arbt_quantity()?.to_f64().unwrap_or_default()));

        let placed = Transaction {
            symbol: order_request.symbol,
            order_id: 123,
            client_order_id: order_request.new_client_order_id.unwrap(),
            transact_time: SystemTime::now().duration_since(SystemTime::UNIX_EPOCH).unwrap().as_millis() as u64,
            price: order_request.price,
            orig_qty: order_request.quantity,
            executed_qty: None,
            cummulative_quote_qty: None,
            status: Some(OrderStatus::New),
            time_in_force: None,
            order_type: Some(order_request.order_type),
            side: Some(order_request.side),
            fills: None
        };
        arbt_sell_tusd.update_place_order(placed)?;


        let order_request = arbt_buy_tusd.init_placing().await?;
        assert_eq!(arbt_buy_tusd.status(), ArbtStatus::BTCTUSD(BtcTusdStatusStep::Placing));
        assert_eq!(order_request.symbol, "BTCTUSD");
        assert_eq!(order_request.side, OrderSide::Buy);
        assert_eq!(order_request.order_type, OrderType::LimitMaker);
        assert_eq!(order_request.price, Some(market_best_set.calc_profitable_placing_price(&BUY_BTC_TUSD_SELL_FDUSD, None).to_f64().unwrap_or_default()));
        assert_eq!(order_request.quantity, Some(arbt_buy_tusd.arbt_quantity()?.to_f64().unwrap_or_default()));

        // market becomes profitable for sell, so cancel replace to new price
        market_best_set.set_ask(crate::model::ArbtMarket::FDUSDUSDT, dec!(1.0015), market_best_set.fdusd_usdt().best_book.ask_quantity());
        market_best_set.set_bid(crate::model::ArbtMarket::FDUSDUSDT, dec!(1.0014), market_best_set.fdusd_usdt().best_book.bid_quantity());
        assert!(market_best_set.profit_no_comm() > PROFIT_LEVEL);
        // market best set has type now because it is profitable
        assert_eq!(market_best_set.arbt_type(), Some(SELL_BTC_TUSD_BUY_FDUSD));

        arbt_sell_tusd.update_market_best_set(market_best_set.clone()).await?;
        // no need to cancel replace because BTCTUSD price hasn't changed
        assert_eq!(arbt_sell_tusd.status(), ArbtStatus::BTCTUSD(BtcTusdStatusStep::Placing));

        let cancel_replace = OrderCanceledReplaced {
            cancel_result: "success".to_string(),
            new_order_result: "replaced".to_string(),
            cancel_response: OrderCanceled {
                symbol: "BTCTUSD".to_string(),
                orig_client_order_id: arbt_sell_tusd.btc_tusd_update().client_order_id().unwrap_or_default(),
                order_id: arbt_sell_tusd.btc_tusd_update().order_id() as u64,
                client_order_id: arbt_sell_tusd.new_client_order_id(),
                //..OrderCanceled::default()
            },
            new_order_response: Transaction {
                symbol: "BTCTUSD".to_string(),
                order_id: 123,
                client_order_id: arbt_sell_tusd.new_client_order_id(),
                transact_time: SystemTime::now().duration_since(SystemTime::UNIX_EPOCH).unwrap().as_millis() as u64,
                price: Some(market_best_set.btc_tusd().best_bid_with_price_increment().to_f64().unwrap_or_default()),
                orig_qty: Some(arbt_sell_tusd.arbt_quantity()?.to_f64().unwrap_or_default()),
                executed_qty: None,
                cummulative_quote_qty: None,
                status: Some(OrderStatus::New),
                time_in_force: None,
                order_type: Some(OrderType::LimitMaker),
                side: Some(OrderSide::Sell),
                fills: None
            }
        };
        arbt_sell_tusd.update_cancel_replace(cancel_replace)?;
        assert_eq!(arbt_sell_tusd.status(), ArbtStatus::BTCTUSD(BtcTusdStatusStep::Placing));

        // price changed but we are still profitable so change price
        let price_changed = market_best_set.btc_tusd().best_book.bid_price() - market_best_set.btc_tusd().market.price_increment;
        market_best_set.set_bid(crate::model::ArbtMarket::BTCTUSD, price_changed, market_best_set.fdusd_usdt().best_book.ask_quantity());
        assert!(market_best_set.profit_no_comm() > PROFIT_LEVEL);
        arbt_sell_tusd.update_market_best_set(market_best_set.clone()).await?;
        assert_eq!(arbt_sell_tusd.status(), ArbtStatus::BTCTUSD(BtcTusdStatusStep::CancelReplacing));


        // reset to unprofitable
        crate::model::tests::sample_data_for_btc_tusd_sell(&mut market_best_set);
        assert_eq!(market_best_set.arbt_type(), None);
        info!("market_best_set profit: {:?}", market_best_set.profit_no_comm());
        assert!(market_best_set.profit_no_comm_for_arbt_type(&arbt_sell_tusd.arbt_type) < PROFIT_LEVEL);

        arbt_sell_tusd.update_market_best_set(market_best_set.clone()).await?;
        assert_eq!(arbt_sell_tusd.btc_tusd_update().remaining_size(), arbt_sell_tusd.btc_tusd_update().size());

        assert_eq!(arbt_sell_tusd.status(), ArbtStatus::BTCTUSD(BtcTusdStatusStep::CancelReplacing));
        {
            let arc_lock = hft_comm.cancel_replace_requests();
            let cancel_replace_requests = arc_lock.read().unwrap();
            assert_eq!(cancel_replace_requests.len(), 1);
            assert_eq!(cancel_replace_requests[0].market_name, "BTCTUSD");
        }


        //let mut filled = order_update_filled();

        Ok(())

    }

    #[tokio::test]
    async fn test_arbt_cancel_and_cancel_replace_btc_tusd() -> anyhow::Result<()> {
        init_logger();

        let markets = involved::strategy_markets_conf();
        let mut market_best_set = MarketBestSet::new_from_vec(markets);
        crate::model::tests::sample_data_for_btc_tusd_sell(&mut market_best_set);
        assert_eq!(market_best_set.arbt_type(), None);

        let hft_comm = FakeHftCommunicationFdusd::new().await?;
        let mut arbt = ArbtMakerBtcUsd::new(&hft_comm, SELL_BTC_TUSD_BUY_FDUSD, market_best_set.clone()).await?;
        let profitable_price = market_best_set.calc_profitable_placing_price(&arbt.arbt_type, None);

        let order_request = arbt.init_placing().await?;
        let order_request_price = order_request.price.and_then(|p| Decimal::from_f64(p)).unwrap_or_default();
        // market data is not profitable so we will place with profitable price
        assert_eq!(order_request_price, profitable_price);

        let mut new_order = common_test::order_update_new_ask_raw();
        common_test::update_order_update_with_order_request(&mut new_order, &order_request);
        new_order.cumulative_filled_qty = 0.0;
        let order_update_price = Decimal::from_f64(new_order.price).unwrap();
        assert_eq!(order_update_price, profitable_price);

        arbt.set_order_update(new_order)?;
        assert_eq!(arbt.status(), ArbtStatus::BTCTUSD(BtcTusdStatusStep::Placing));

        let mut arbt_clone = arbt.clone();

        // we are not profitable so order will be replaced with profitable for us price
        let profit_level = market_best_set.profit_no_comm_for_arbt_type(&arbt.arbt_type);
        assert!(profit_level < PROFIT_LEVEL, "profit_level: {:?}", profit_level);
        
        debug!("profitable_price: {:?} best_bid_with_price_increment: {:?} tusd price: {:?} order_update_price: {:?}", profitable_price, market_best_set.btc_tusd().best_bid_with_price_increment(), arbt.btc_tusd_update().price().unwrap(), order_update_price);

        // bid price is better than our profitable price
        assert!(profitable_price > market_best_set.btc_tusd().best_bid_with_price_increment());
        assert_eq!(order_update_price, arbt.btc_tusd_update().price().unwrap());
  

        arbt.update_market_best_set(market_best_set.clone()).await?;
        // do not replace because we are still with profitable price
        assert_eq!(arbt.status(), ArbtStatus::BTCTUSD(BtcTusdStatusStep::Placing));
        /* {
            let order_cancellations = hft_comm.order_cancellations.read().unwrap();
            assert_eq!(order_cancellations.len(), 0);

            let cancel_replace_requests = hft_comm.cancel_replace_requests.read().unwrap();
            assert_eq!(cancel_replace_requests.len(), 1);
            assert_eq!(cancel_replace_requests[0].market_name, "BTCTUSD");
        } */

        // make market best set profitable
        market_best_set.set_ask(crate::model::ArbtMarket::FDUSDUSDT, dec!(1.0015), market_best_set.fdusd_usdt().best_book.ask_quantity());
        market_best_set.set_bid(crate::model::ArbtMarket::FDUSDUSDT, dec!(1.0014), market_best_set.fdusd_usdt().best_book.bid_quantity());
        assert!(market_best_set.profit_sell_tusd_buy_fdusd_no_comm > PROFIT_LEVEL);
        assert_eq!(market_best_set.arbt_type(), Some(SELL_BTC_TUSD_BUY_FDUSD));

        // price changed so we need to cancel and replace
        let btc_tusd_price = market_best_set.btc_tusd().best_book.bid_price() - market_best_set.btc_tusd().market.price_increment;
        market_best_set.set_bid(crate::model::ArbtMarket::BTCTUSD, btc_tusd_price, market_best_set.btc_tusd().best_book.bid_quantity());
        //println!("btc_tusd_update: {:?}", arbt.btc_tusd_update);
        assert!(arbt_clone.btc_tusd_update().remaining_size() > Some(dec!(0)));
        arbt_clone.update_market_best_set(market_best_set.clone()).await?;
        assert_eq!(arbt_clone.status(), ArbtStatus::BTCTUSD(BtcTusdStatusStep::CancelReplacing));
        {
            let arc_lock = hft_comm.cancel_replace_requests();
            let cancel_replace_requests = arc_lock.read().unwrap();
            assert_eq!(cancel_replace_requests.len(), 1);
            assert_eq!(cancel_replace_requests[0].market_name, "BTCTUSD");
        }

        Ok(())
    }

    #[tokio::test]
    async fn test_place_btc_tusd_placing_rejected() -> anyhow::Result<()> {

        let markets = involved::strategy_markets_conf();
        let mut market_best_set = MarketBestSet::new_from_vec(markets);
        crate::model::tests::sample_data_for_btc_tusd_sell(&mut market_best_set);

        let hft_comm = FakeHftCommunicationFdusd::new().await?;

        let mut arbt = ArbtMakerBtcUsd::new(&hft_comm, SELL_BTC_TUSD_BUY_FDUSD, market_best_set).await?;
        let mut arbt2 = arbt.clone();
        assert_eq!(arbt.status(), ArbtStatus::BTCTUSD(BtcTusdStatusStep::Placing));

        //arbt.init_placing(&market_best_set).await?;

        let rejected = common_test::order_update_rejected_ask_raw();
        let matched = arbt.set_order_update(rejected.clone())?;
        assert_eq!(matched.market_name(), rejected.symbol);
        assert_eq!(matched.is_rejected(), true);
        assert_eq!(&rejected.symbol, "BTCTUSD");

        //arbt.run_market_order_updated(&rejected.symbol).await?;
        arbt.btc_tusd_order_updated().await?;

        // when rejected send again
        assert_eq!(arbt.status(), ArbtStatus::BTCTUSD(BtcTusdStatusStep::Placing));
        drop(arbt);


        let placing = common_test::order_update_new_ask_raw();
        let matched = arbt2.set_order_update(placing.clone())?;
        assert_eq!(matched.market_name(), placing.symbol);
        assert_eq!(matched.is_new(), true);
        assert_eq!(arbt2.status(), ArbtStatus::BTCTUSD(BtcTusdStatusStep::Placing));

        let partially_filled = common_test::order_update_partially_filled_ask_raw();
        {
            let matched = arbt2.set_order_update(partially_filled.clone())?;
            assert_eq!(matched.market_name(), partially_filled.symbol);
        }
        arbt2.btc_tusd_order_updated().await?;
        assert_eq!(arbt2.status(), ArbtStatus::BTCTUSD(BtcTusdStatusStep::Placing));

        //let filled = order_update_filled();

        Ok(())
    }

    #[tokio::test]
    async fn test_arbt_buy() -> anyhow::Result<()> {

        let markets = involved::strategy_markets_conf();
        let mut market_best_set = MarketBestSet::new_from_vec(markets);
        crate::model::tests::sample_data_for_btc_tusd_sell(&mut market_best_set);

        //let balances = account_information();
        //let (_, shutdown_rx) = tokio::sync::watch::channel(false);

        let hft_comm = FakeHftCommunicationFdusd::new().await?;

        let mut arbt_buy_tusd = ArbtMakerBtcUsd::new(&hft_comm, BUY_BTC_TUSD_SELL_FDUSD, market_best_set.clone()).await?;

        let order_request = arbt_buy_tusd.init_placing().await?;
        assert_eq!(arbt_buy_tusd.status(), ArbtStatus::BTCTUSD(BtcTusdStatusStep::Placing));
        assert_eq!(order_request.symbol, "BTCTUSD");
        assert_eq!(order_request.side, OrderSide::Buy);
        assert_eq!(order_request.order_type, OrderType::LimitMaker);
        assert_eq!(order_request.price, Some(market_best_set.calc_profitable_placing_price(&BUY_BTC_TUSD_SELL_FDUSD, None).to_f64().unwrap_or_default()));
        assert_eq!(order_request.quantity, Some(arbt_buy_tusd.arbt_quantity()?.to_f64().unwrap_or_default()));
        let mut filled = common_test::order_update_filled_ask_raw();
        {
            let arc_lock = hft_comm.fhc.order_requests();
            let order_requests = arc_lock.read().unwrap();
            assert_eq!(order_requests.len(), 1);
            assert_eq!(order_requests[0].market_name, order_request.symbol);
            common_test::update_order_update_with_order_request(&mut filled, &order_request);
        }

        assert_eq!(arbt_buy_tusd.status_market(), Some(ArbtMarket::BTCTUSD));
        assert_eq!(arbt_buy_tusd.arbt_type.next_step(ArbtMarket::BTCTUSD), Some((ArbtMarket::BTCFDUSD, ArbtSide::Sell)));
        //let matched = arbt_buy_tusd.set_order_update(filled.clone())?;
        //assert_eq!(matched.market_name(), filled.symbol);
        //assert_eq!(matched.is_filled(), true);
        //assert_eq!(matched.remaining_size(), Some(dec!(0)));

        arbt_buy_tusd.update_order_update(filled.clone())?;

        assert_eq!(arbt_buy_tusd.status_market(), Some(ArbtMarket::BTCFDUSD));
        assert_eq!(arbt_buy_tusd.arbt_type.next_step(ArbtMarket::BTCFDUSD), Some((ArbtMarket::FDUSDUSDT, ArbtSide::Sell)));
        assert_eq!(arbt_buy_tusd.status(), ArbtStatus::BTCFDUSD(BtcFdusdStatusStep::Placing));
        assert_eq!(arbt_buy_tusd.btc_tusd_update().is_filled(), true);
        assert_eq!(arbt_buy_tusd.btc_fdusd_update().is_filled(), false);
        assert_eq!(arbt_buy_tusd.tusd_usdt_update().is_filled(), false);

        {
            // check order requests for btc_fdusd and tusd_usdt
            let arc_lock  = hft_comm.fhc.order_requests();
            let order_requests = arc_lock.read().unwrap();
            assert_eq!(order_requests.len(), 2);
            assert_eq!(order_requests[0].market_name, "BTCTUSD");
            assert_eq!(order_requests[1].market_name, "BTCFDUSD");
            assert_eq!(order_requests[1].side, StrategySide::Sell);
            assert_eq!(order_requests[1].order_type, StrategyOrderType::Limit);
            // no price for Market order
            //assert_eq!(order_requests[1].price, None); //Some(market_best_set.btc_fdusd.best_bid_with_price_increment().to_f64().unwrap_or_default()));
            // got fill BTCFDUSD
            common_test::update_order_update_with_mm_order(&mut filled, &order_requests[1]);
        }

        arbt_buy_tusd.update_order_update(filled.clone())?;
        //let matched = arbt_sell_tusd.set_order_update(filled.clone())?;
        //assert_eq!(matched.market_name(), filled.symbol);
        //arbt_sell_tusd.btc_fdusd_order_updated().await?;
        assert_eq!(arbt_buy_tusd.status(), ArbtStatus::FDUSDUSDT);

        {
            let arc_lock  = hft_comm.fhc.order_requests();
            let order_requests = arc_lock.read().unwrap();
            common_test::update_order_update_with_mm_order(&mut filled, &order_requests[2]);
        }
        arbt_buy_tusd.update_order_update(filled.clone())?;
        assert_eq!(arbt_buy_tusd.status(), ArbtStatus::TUSDUSDT);

        {
            // check order request for fdusd_usdt
            let arc_lock  = hft_comm.fhc.order_requests();
            let order_requests = arc_lock.read().unwrap();
            assert_eq!(order_requests.len(), 4);
            assert_eq!(order_requests[2].market_name, "FDUSDUSDT");
            assert_eq!(order_requests[2].side, StrategySide::Sell);
            assert_eq!(order_requests[2].order_type, StrategyOrderType::Limit);
            assert_eq!(order_requests[2].price, market_best_set.fdusd_usdt().best_book.bid_price());
            assert_eq!(order_requests[3].market_name, "TUSDUSDT");
            assert_eq!(order_requests[3].side, StrategySide::Buy);
            assert_eq!(order_requests[3].order_type, StrategyOrderType::Limit);
            assert_eq!(order_requests[3].price, market_best_set.tusd_usdt().best_bid_with_price_increment());

            common_test::update_order_update_with_mm_order(&mut filled, &order_requests[3]);
        }
        arbt_buy_tusd.update_order_update(filled.clone())?;
  
        assert!(arbt_buy_tusd.btc_tusd_update().is_filled());
        assert!(arbt_buy_tusd.btc_fdusd_update().is_filled());
        assert!(arbt_buy_tusd.tusd_usdt_update().is_filled());
        assert_eq!(arbt_buy_tusd.fdusd_usdt_update().is_filled(), true);
        assert_eq!(arbt_buy_tusd.status(), ArbtStatus::DONE);

        Ok(())
    }

    #[tokio::test]
    async fn test_arbt_sell() -> anyhow::Result<()> {
        init_logger();

        let markets = involved::strategy_markets_conf();
        let mut market_best_set = MarketBestSet::new_from_vec(markets);
        crate::model::tests::sample_data_for_btc_tusd_sell(&mut market_best_set);
        assert_eq!(market_best_set.arbt_type(), None);

        //let balances = account_information();
        //let (_, shutdown_rx) = tokio::sync::watch::channel(false);

        let hft_comm = FakeHftCommunicationFdusd::new().await?;

        let mut arbt_sell_tusd = ArbtMakerBtcUsd::new(&hft_comm, SELL_BTC_TUSD_BUY_FDUSD, market_best_set.clone()).await?;
        // depending on market_best_set we can have different status
        let order_request = arbt_sell_tusd.init_placing().await?;
        assert_eq!(arbt_sell_tusd.status(), ArbtStatus::BTCTUSD(BtcTusdStatusStep::Placing));
        assert_eq!(order_request.symbol, "BTCTUSD");
        assert_eq!(order_request.side, OrderSide::Sell);
        assert_eq!(order_request.order_type, OrderType::LimitMaker);
        assert_eq!(order_request.price, Some(market_best_set.calc_profitable_placing_price(&SELL_BTC_TUSD_BUY_FDUSD, None).to_f64().unwrap_or_default()));
        assert_eq!(order_request.quantity, Some(arbt_sell_tusd.arbt_quantity()?.to_f64().unwrap_or_default()));
        let mut filled = common_test::order_update_filled_ask_raw();
        {
            let arc_lock  = hft_comm.fhc.order_requests();
            let order_requests = arc_lock.read().unwrap();
            assert_eq!(order_requests.len(), 1);
            // got fill BTC/TUSD
            common_test::update_order_update_with_order_request(&mut filled, &order_request);
        }

        assert_eq!(arbt_sell_tusd.status_market(), Some(ArbtMarket::BTCTUSD));
        assert_eq!(arbt_sell_tusd.arbt_type.next_step(ArbtMarket::BTCTUSD), Some((ArbtMarket::BTCFDUSD, ArbtSide::Buy)));
        let matched = arbt_sell_tusd.set_order_update(filled.clone())?;
        assert_eq!(matched.market_name(), filled.symbol);
        assert_eq!(matched.is_filled(), true);
        assert_eq!(matched.remaining_size(), Some(dec!(0)));

        arbt_sell_tusd.btc_tusd_order_updated().await?;
        assert_eq!(arbt_sell_tusd.status_market(), Some(ArbtMarket::BTCFDUSD));
        assert_eq!(arbt_sell_tusd.arbt_type.next_step(ArbtMarket::BTCFDUSD), Some((ArbtMarket::TUSDUSDT, ArbtSide::Sell)));
        assert_eq!(arbt_sell_tusd.status(), ArbtStatus::BTCFDUSD(BtcFdusdStatusStep::Placing));
        assert_eq!(arbt_sell_tusd.btc_tusd_update().is_filled(), true);
        assert_eq!(arbt_sell_tusd.btc_fdusd_update().is_filled(), false);
        assert_eq!(arbt_sell_tusd.tusd_usdt_update().is_filled(), false);

        {
            // check order requests for btc_fdusd and tusd_usdt
            let arc_lock  = hft_comm.fhc.order_requests();
            let order_requests = arc_lock.read().unwrap();
            assert_eq!(order_requests.len(), 2);
            assert_eq!(order_requests[0].market_name, "BTCTUSD");
            assert_eq!(order_requests[1].market_name, "BTCFDUSD");
            assert_eq!(order_requests[1].side, StrategySide::Buy);
            assert_eq!(order_requests[1].order_type, StrategyOrderType::Limit);
            // no price for Market order
            //assert_eq!(order_requests[1].price, None); //Some(market_best_set.btc_fdusd.best_bid_with_price_increment().to_f64().unwrap_or_default()));
            // got fill BTCFDUSD
            common_test::update_order_update_with_mm_order(&mut filled, &order_requests[1]);
        }
        let matched = arbt_sell_tusd.set_order_update(filled.clone())?;
        assert_eq!(matched.market_name(), filled.symbol);
        arbt_sell_tusd.btc_fdusd_order_updated().await?;
        assert_eq!(arbt_sell_tusd.status(), ArbtStatus::TUSDUSDT);


        {
            let arc_lock  = hft_comm.fhc.order_requests();
            let order_requests = arc_lock.read().unwrap();
            common_test::update_order_update_with_mm_order(&mut filled, &order_requests[2]);
        }
        arbt_sell_tusd.set_order_update(filled.clone())?;
        arbt_sell_tusd.tusd_usdt_order_updated().await?;
        assert_eq!(arbt_sell_tusd.status(), ArbtStatus::FDUSDUSDT);

        {
            // check order request for fdusd_usdt
            let arc_lock  = hft_comm.fhc.order_requests();
            let order_requests = arc_lock.read().unwrap();
            assert_eq!(order_requests.len(), 4);
            assert_eq!(order_requests[2].market_name, "TUSDUSDT");
            assert_eq!(order_requests[2].side, StrategySide::Sell);
            assert_eq!(order_requests[2].order_type, StrategyOrderType::Limit);
            assert_eq!(order_requests[2].price, market_best_set.tusd_usdt().best_book.bid_price());
            assert_eq!(order_requests[3].market_name, "FDUSDUSDT");
            assert_eq!(order_requests[3].side, StrategySide::Buy);
            assert_eq!(order_requests[3].order_type, StrategyOrderType::Limit);
            assert_eq!(order_requests[3].price, market_best_set.fdusd_usdt().best_bid_with_price_increment());

            common_test::update_order_update_with_mm_order(&mut filled, &order_requests[3]);
        }
        let updated = arbt_sell_tusd.set_order_update(filled.clone())?;
        assert_eq!(updated.order_status(), Some(&OrderStatus::Filled));
        arbt_sell_tusd.fdusd_usdt_order_updated().await?;
        assert!(arbt_sell_tusd.btc_tusd_update().is_filled());
        assert!(arbt_sell_tusd.btc_fdusd_update().is_filled());
        assert!(arbt_sell_tusd.tusd_usdt_update().is_filled());
        assert_eq!(arbt_sell_tusd.fdusd_usdt_update().is_filled(), true);
        assert_eq!(arbt_sell_tusd.status(), ArbtStatus::DONE);

        Ok(())
    }

    // should calculate the correct arbt quantity based on balances and market prices
    #[tokio::test]
    async fn test_arbt_quantity() -> anyhow::Result<()> {
        init_logger();

        let markets = involved::strategy_markets_conf();
        let mut market_best_set = MarketBestSet::new_from_vec(markets);
        crate::model::tests::sample_data_for_btc_tusd_sell(&mut market_best_set);

        //let balances = account_information();
        //let (_, shutdown_rx) = tokio::sync::watch::channel(false);

        let hft_comm = FakeHftCommunicationFdusd::new().await?;
        let m_tusd = market_best_set.btc_tusd();
        let m_fdusd = market_best_set.btc_fdusd();

        let arbt_sell_tusd = ArbtMakerBtcUsd::new(&hft_comm, SELL_BTC_TUSD_BUY_FDUSD, market_best_set.clone()).await?;
        let arbt_buy_tusd = ArbtMakerBtcUsd::new(&hft_comm, BUY_BTC_TUSD_SELL_FDUSD, market_best_set.clone()).await?;

        let fdusd_balance = hft_comm.balances().read().unwrap().get_balance("FDUSD").unwrap();
        let btc_balance = hft_comm.balances().read().unwrap().get_balance("BTC").unwrap();
        let mut fdusd_balance_in_btc = fdusd_balance / m_fdusd.best_book.ask_price() - m_fdusd.market.min_provide_size;
        fdusd_balance_in_btc.rescale(m_tusd.market.qty_precision);
        debug!("fdusd_balance_in_btc: {}", fdusd_balance_in_btc);
        

        assert!(btc_balance > fdusd_balance_in_btc);
        assert!(m_tusd.best_book.bid_quantity() > fdusd_balance_in_btc);
        assert!(m_tusd.best_book.ask_quantity() > fdusd_balance_in_btc);
        assert!(m_fdusd.best_book.bid_quantity() > fdusd_balance_in_btc);
        assert!(m_fdusd.best_book.ask_quantity() > fdusd_balance_in_btc);

        let mut min_qty = fdusd_balance_in_btc * arbt_sell_tusd.risk_factor;
        min_qty.rescale(m_tusd.market.qty_precision);
        let mut max_qty = fdusd_balance_in_btc * arbt_sell_tusd.risk_factor * dec!(2);
        max_qty.rescale(m_tusd.market.qty_precision);

        let mut qty = min_qty;
        let mut vals_sell = Vec::new();
        while qty <= max_qty {
            vals_sell.push((qty, qty * m_tusd.best_bid_with_price_increment()));
            qty += m_tusd.market.min_provide_size;
        }
        debug!("vals: {:?}", vals_sell);
        let found = arbt::find_closest_to_int(&vals_sell);
        debug!("found: {:?}", found);
        assert_eq!(arbt_sell_tusd.arbt_quantity()?, found.0);


        let mut qty = min_qty;
        let mut vals_buy = Vec::new();
        while qty <= max_qty {
            vals_buy.push((qty, qty * m_tusd.best_ask_less_price_increment()));
            qty += m_tusd.market.min_provide_size;
        }
        debug!("vals: {:?}", vals_buy);
        let found = arbt::find_closest_to_int(&vals_buy);
        debug!("found: {:?}", found);
        assert_eq!(arbt_buy_tusd.arbt_quantity()?, found.0);

        Ok(())
    }

    #[tokio::test]
    async fn test_find_values_closest_to_int() {
        init_logger();

        let vals = vec![
            (0.00001, 7.7889312), (0.00002, 7.7889348), (0.00003, 7.7889312), (0.00004, 7.7864382), (0.00005, 7.9976),
            (0.00006, 8.0032   ), (0.00007, 7.78896  ), (0.00008, 7.79022  ), (0.00009, 8.2216496), (0.00010, 8.6543680),
            (0.00011, 8.9      ), (0.00012, 9.1      ), (0.00013, 9.0870864), (0.00014, 9.0870885), (0.00022, 9.0556)
        ].into_iter().map(|(volume, value)| (Decimal::from_f64(volume).unwrap(), Decimal::from_f64(value).unwrap())).collect::<Vec<(Decimal, Decimal)>>();

        let closest = arbt::find_closest_to_int(&vals);
        assert_eq!(closest, (dec!(0.00005), dec!(7.9976)));
    }

    #[tokio::test]
    async fn test_real_profit() -> anyhow::Result<()> {
        init_logger();

        /*
            select symbol, sum(qty) as qty, sum(qty_last_executed) as qty_last, avg(last_executed_price) as price, sum(last_quote_asset_transacted_qty) from order_update
            where current_order_status in ('filled', 'partially_filled') group by symbol;
            symbol   |   qty   | qty_last |         price          |    sum
            -----------+---------+----------+------------------------+-----------
            BTCFDUSD  | 0.00018 |  0.00018 |     41948.960000000000 | 7.5508128        BUY
            BTCTUSD   | 0.00038 |  0.00019 |     42314.490000000000 | 8.0397531        SELL
            FDUSDUSDT |       8 |        8 | 0.99960000000000000000 |    7.9968        BUY
            TUSDUSDT  |       8 |        8 | 0.99070000000000000000 |    7.9256        SELL
            select ((8.0397531 - 0.00001 * 42314.49)  * 0.9907 * 0.9996  - (8.0397531 - 8)*0.9907 * 0.9996 - (7.9256 - 8)*0.9996 ) - 7.5508128;
                ?column?
            ------------------
            0.026945231430972
        */
        let mut market_best_set = MarketBestSet::new_from_vec(involved::strategy_markets_conf());
        crate::model::tests::sample_data_for_btc_tusd_sell(&mut market_best_set);
        let hft_com = FakeHftCommunicationFdusd::new().await?;
        let mut arbt_sell_tusd = ArbtMakerBtcUsd::new(&hft_com, SELL_BTC_TUSD_BUY_FDUSD, market_best_set.clone()).await?;

        let mut btc_tusd = common_test::order_update_filled_ask_raw();
        btc_tusd.symbol = "BTCTUSD".to_string();
        btc_tusd.side = OrderSide::Sell;
        btc_tusd.order_type = OrderType::LimitMaker;
        btc_tusd.price = 42314.49;
        btc_tusd.qty = 0.00038;
        btc_tusd.cumulative_filled_qty = 0.00019;
        btc_tusd.last_executed_price = 42314.49;
        btc_tusd.cumulative_quote_asset_transacted_qty = 8.0397531;
        arbt_sell_tusd.set_order_update(btc_tusd)?;

        let mut btc_fdusd = common_test::order_update_filled_ask_raw();
        btc_fdusd.symbol = "BTCFDUSD".to_string();
        btc_fdusd.side = OrderSide::Buy;
        btc_fdusd.order_type = OrderType::Limit;
        btc_fdusd.price = 41948.96;
        btc_fdusd.qty = 0.00018;
        btc_fdusd.cumulative_filled_qty = 0.00018;
        btc_fdusd.last_executed_price = 41948.96;
        btc_fdusd.cumulative_quote_asset_transacted_qty = 7.5508128;
        arbt_sell_tusd.set_order_update(btc_fdusd)?;

        let mut fdusd_usdt = common_test::order_update_filled_ask_raw();
        fdusd_usdt.symbol = "FDUSDUSDT".to_string();
        fdusd_usdt.side = OrderSide::Buy;
        fdusd_usdt.order_type = OrderType::Limit;
        fdusd_usdt.price = 0.9996;
        fdusd_usdt.qty = 8.0;
        fdusd_usdt.cumulative_filled_qty = 8.0;
        fdusd_usdt.last_executed_price = 0.9996;
        fdusd_usdt.cumulative_quote_asset_transacted_qty = 7.9968;
        arbt_sell_tusd.set_order_update(fdusd_usdt)?;

        let mut tusd_usdt = common_test::order_update_filled_ask_raw();
        tusd_usdt.symbol = "TUSDUSDT".to_string();
        tusd_usdt.side = OrderSide::Sell;
        tusd_usdt.order_type = OrderType::Limit;
        tusd_usdt.price = 0.9907;
        tusd_usdt.qty = 8.0;
        tusd_usdt.cumulative_filled_qty = 8.0;
        tusd_usdt.last_executed_price = 0.9907;
        tusd_usdt.cumulative_quote_asset_transacted_qty = 7.9256;
        arbt_sell_tusd.set_order_update(tusd_usdt)?;


        let mut real_profit = Decimal::from_f64(arbt_sell_tusd.real_profit()).unwrap_or_default();
        real_profit.rescale(10);
        assert_eq!(real_profit, dec!(0.0269452314));

        let arbt_profit = arbt_sell_tusd.arbt_profit();
        let mut arbt_profit = Decimal::from_f64(arbt_profit).unwrap_or_default();
        arbt_profit.rescale(10);
        assert_ne!(real_profit, arbt_profit);



        /*
            select symbol, sum(qty) as qty, sum(qty_last_executed) as qty_last, avg(last_executed_price) as price, sum(last_quote_asset_transacted_qty) from order_update
            where current_order_status in ('filled', 'partially_filled') group by symbol;
              symbol   |   qty   | qty_last |         price          |    sum
            -----------+---------+----------+------------------------+-----------
            BTCFDUSD  | 0.00014 |  0.00014 |     69283.540000000000 | 9.6996956         SELL
            BTCTUSD   | 0.00014 |  0.00014 |     69116.390000000000 | 9.6762946         BUY
            FDUSDUSDT |      10 |       10 | 0.99800000000000000000 |      9.98         SELL
            TUSDUSDT  |      10 |       10 | 1.00100000000000000000 |     10.01         BUY
            // Sell - (qty diff converted to fdusd) - (leftovers converted in step one) - (leftovers converted in step two) - Buy
            select ((9.6996956 - 0.00000 * 69283.54)  * 0.998 * 1.001  - (9.6996956 - 10)*0.998 * 1.001 - (9.98 - 10)*1.001 ) - 9.6762946;
                ?column?
            -----------------
            0.3337054000000
        */
        let mut arbt_buy_tusd = ArbtMakerBtcUsd::new(&hft_com, BUY_BTC_TUSD_SELL_FDUSD, market_best_set.clone()).await?;

        let mut btc_fdusd = common_test::order_update_filled_ask_raw();
        btc_fdusd.symbol = "BTCFDUSD".to_string();
        btc_fdusd.side = OrderSide::Sell;
        btc_fdusd.order_type = OrderType::Limit;
        btc_fdusd.price = 69283.54;
        btc_fdusd.qty = 0.00014;
        btc_fdusd.cumulative_filled_qty = 0.00014;
        btc_fdusd.last_executed_price = 69283.54;
        btc_fdusd.cumulative_quote_asset_transacted_qty = 9.6996956;
        arbt_buy_tusd.set_order_update(btc_fdusd)?;

        let mut btc_tusd = common_test::order_update_filled_ask_raw();
        btc_tusd.symbol = "BTCTUSD".to_string();
        btc_tusd.side = OrderSide::Buy;
        btc_tusd.order_type = OrderType::LimitMaker;
        btc_tusd.price = 69116.39;
        btc_tusd.qty = 0.00014;
        btc_tusd.cumulative_filled_qty = 0.00014;
        btc_tusd.last_executed_price = 69116.39;
        btc_tusd.cumulative_quote_asset_transacted_qty = 9.6762946;
        arbt_buy_tusd.set_order_update(btc_tusd)?;

        let mut fdusd_usdt = common_test::order_update_filled_ask_raw();
        fdusd_usdt.symbol = "FDUSDUSDT".to_string();
        fdusd_usdt.side = OrderSide::Sell;
        fdusd_usdt.order_type = OrderType::Limit;
        fdusd_usdt.price = 0.998;
        fdusd_usdt.qty = 10.0;
        fdusd_usdt.cumulative_filled_qty = 10.0;
        fdusd_usdt.last_executed_price = 0.998;
        fdusd_usdt.cumulative_quote_asset_transacted_qty = 9.98;
        arbt_buy_tusd.set_order_update(fdusd_usdt)?;

        let mut tusd_usdt = common_test::order_update_filled_ask_raw();
        tusd_usdt.symbol = "TUSDUSDT".to_string();
        tusd_usdt.side = OrderSide::Buy;
        tusd_usdt.order_type = OrderType::Limit;
        tusd_usdt.price = 1.001;
        tusd_usdt.qty = 10.0;
        tusd_usdt.cumulative_filled_qty = 10.0;
        tusd_usdt.last_executed_price = 1.001;
        tusd_usdt.cumulative_quote_asset_transacted_qty = 10.01;
        arbt_buy_tusd.set_order_update(tusd_usdt)?;


        let mut real_profit = Decimal::from_f64(arbt_buy_tusd.real_profit()).unwrap_or_default();
        real_profit.rescale(7);
        assert_eq!(real_profit, dec!(0.3337054));

        let arbt_profit = arbt_buy_tusd.arbt_profit();
        let mut arbt_profit = Decimal::from_f64(arbt_profit).unwrap_or_default();
        arbt_profit.rescale(10);
        assert_ne!(real_profit, arbt_profit);


        Ok(())
    }
}