use std::pin::Pin;
use tokio_stream::StreamExt;
use tokio_stream::wrappers::BroadcastStream;
use tonic::{Request, Response, Status};
use tracing::{error, info};

use crate::{
    ControlRequest, ControlResponse, StrategySnapshot, StrategyStream,
    StrategyStreamServer, SubscribeRequest,
};

pub struct StrategyStreamService {
    snapshot_tx: tokio::sync::broadcast::Sender<StrategySnapshot>,
    ctrl_tx:     tokio::sync::mpsc::Sender<ControlRequest>,
}

impl StrategyStreamService {
    pub fn new(
        snapshot_tx: tokio::sync::broadcast::Sender<StrategySnapshot>,
        ctrl_tx:     tokio::sync::mpsc::Sender<ControlRequest>,
    ) -> Self {
        Self { snapshot_tx, ctrl_tx }
    }
}

#[tonic::async_trait]
impl StrategyStream for StrategyStreamService {
    type SubscribeStream =
        Pin<Box<dyn futures_core::Stream<Item = Result<StrategySnapshot, Status>> + Send>>;

    async fn subscribe(
        &self,
        _req: Request<SubscribeRequest>,
    ) -> Result<Response<Self::SubscribeStream>, Status> {
        info!("Dashboard connected to gRPC stream");
        let rx = self.snapshot_tx.subscribe();
        let stream = BroadcastStream::new(rx).map(
            |r: Result<StrategySnapshot, _>| {
                r.map_err(|e| Status::internal(format!("stream lagged: {e}")))
            },
        );
        Ok(Response::new(Box::pin(stream)))
    }

    async fn control(
        &self,
        req: Request<ControlRequest>,
    ) -> Result<Response<ControlResponse>, Status> {
        let cmd = req.into_inner();
        info!("Received control command: {:?}", cmd.action());
        self.ctrl_tx.send(cmd).await
            .map_err(|e| Status::internal(format!("ctrl channel error: {e}")))?;
        Ok(Response::new(ControlResponse { ok: true, message: "ok".into() }))
    }
}

/// Read the shared gRPC auth token from the environment.
/// Set `GRPC_TOKEN` on both the strategy server and the dashboard.
/// If unset on the server, all connections are accepted (no auth).
pub fn grpc_token() -> Option<String> {
    std::env::var("GRPC_TOKEN").ok().filter(|t| !t.is_empty())
}

/// Bind and serve the gRPC endpoint.
/// Reads `GRPC_TOKEN` from env — if set, every RPC must carry
/// `Authorization: Bearer <token>` metadata or it is rejected.
pub async fn start(
    addr: std::net::SocketAddr,
    snapshot_tx: tokio::sync::broadcast::Sender<StrategySnapshot>,
    ctrl_tx:     tokio::sync::mpsc::Sender<ControlRequest>,
) {
    start_with_token(addr, snapshot_tx, ctrl_tx, grpc_token()).await;
}

pub async fn start_with_token(
    addr: std::net::SocketAddr,
    snapshot_tx: tokio::sync::broadcast::Sender<StrategySnapshot>,
    ctrl_tx:     tokio::sync::mpsc::Sender<ControlRequest>,
    auth_token:  Option<String>,
) {
    info!("Starting gRPC server on {addr}{}",
        if auth_token.is_some() { " (token auth enabled)" } else { " (no auth)" });

    let svc = StrategyStreamService::new(snapshot_tx, ctrl_tx);

    // Always wrap with an interceptor; it is a no-op when auth_token is None.
    let expected = auth_token.map(|t| format!("Bearer {t}"));
    let svc = StrategyStreamServer::with_interceptor(svc, move |req: Request<()>| {
        if let Some(exp) = &expected {
            match req.metadata().get("authorization") {
                Some(v) if v.to_str().map(|s| s == exp).unwrap_or(false) => Ok(req),
                _ => Err(Status::unauthenticated("invalid or missing GRPC_TOKEN")),
            }
        } else {
            Ok(req)
        }
    });

    if let Err(e) = tonic::transport::Server::builder()
        .add_service(svc)
        .serve(addr)
        .await
    {
        error!("gRPC server exited: {e}");
    }
}
