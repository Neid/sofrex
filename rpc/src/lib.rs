pub mod proto {
    tonic::include_proto!("strategy");
}

pub use proto::{
    strategy_stream_client::StrategyStreamClient,
    strategy_stream_server::{StrategyStream, StrategyStreamServer},
    BalanceEntry, ControlAction, ControlRequest, ControlResponse, StrategySnapshot, SubscribeRequest,
    TradeEvent,
};

pub mod server;
pub use server::grpc_token;
