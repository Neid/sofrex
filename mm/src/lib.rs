pub mod model;
pub mod error;
pub mod bnc;
pub mod mexc;
pub mod kucoin;
pub mod bitget;
pub mod hyperliquid;
pub mod strategy;
pub mod indicators;
pub mod ingress;
pub mod terminal_ui;
pub mod pnl;
pub mod stat_util;
pub mod grpc;
//#[cfg(test)]
pub mod common_test;
pub mod model_entity_match;
pub mod diag;

use chrono::{DateTime, Utc};
use tokio::sync::mpsc;
use tracing::warn;
use std::panic::Location;

use crate::model::MmCommand;


#[track_caller]
fn log_channel_capacity(channel: &mpsc::Sender<MmCommand>, channel_name: &str, event_time: Option<DateTime<Utc>>) {
    // capacity goes down when send() and goes up when recv()
    let utilization: f64 = channel.capacity() as f64 / channel.max_capacity() as f64;
    if utilization < 0.8 {
        let caller_location = Location::caller();
        let file_path = caller_location.file();
        let line_num = caller_location.line();
        
        let latency = Utc::now().timestamp_millis() - event_time.map(|t| t.timestamp_millis()).unwrap_or_default();
        warn!("{:?} {:?} {:?} capacity: {} latency: {} ms", file_path, line_num, channel_name, channel.capacity(), latency);
    }
}
