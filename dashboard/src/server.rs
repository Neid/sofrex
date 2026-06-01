use anyhow::Result;
use axum::{Router, middleware, routing::{delete, get, post}};
use axum::extract::FromRef;
use axum_extra::extract::cookie::Key;
use axum_server::tls_rustls::RustlsConfig;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use tower_http::compression::CompressionLayer;
use tracing::info;

use crate::{
    auth::{auth_middleware, get_login, logout, post_login},
    db::DbPool,
    model::ConnectionRegistry,
    routes::{
        charts_markets, charts_one, charts_redirect, charts_wmid,
        connections_add, connections_list, connections_page, connections_remove,
        diag_by_id,
        root_redirect,
        tab_balances, tab_control, tab_earnings, tab_exposure,
        tab_index, tab_metrics, tab_pnl, tab_stats, tab_status,
        tab_summary, tab_ws, ws_charts,
    },
};

#[derive(Clone)]
pub struct AppState {
    pub registry:     Arc<ConnectionRegistry>,
    pub cookie_key:   Key,
    pub auth_token:   Option<String>,
    pub db_pool:      Option<DbPool>,
    pub sea_orm_db:   Option<Arc<sea_orm::DatabaseConnection>>,
    /// Shared state fed by direct exchange WebSocket subscriptions (charts.toml).
    pub market_state: Arc<crate::model::DashboardState>,
}

impl FromRef<AppState> for Key {
    fn from_ref(s: &AppState) -> Self {
        s.cookie_key.clone()
    }
}

pub struct DashboardConfig {
    pub port: u16,
    pub session_secret: Option<Vec<u8>>,
    pub tls_cert:       Option<PathBuf>,
    pub tls_key:        Option<PathBuf>,
    pub auth_token:     Option<String>,
    pub db_pool:        Option<DbPool>,
    pub sea_orm_db:     Option<Arc<sea_orm::DatabaseConnection>>,
    pub market_state:   Arc<crate::model::DashboardState>,
}

impl Default for DashboardConfig {
    fn default() -> Self {
        Self {
            port:           3000,
            session_secret: None,
            tls_cert:       None,
            tls_key:        None,
            auth_token:     None,
            db_pool:        None,
            sea_orm_db:     None,
            market_state:   crate::model::DashboardState::new(),
        }
    }
}

pub async fn serve(config: DashboardConfig, registry: Arc<ConnectionRegistry>) -> Result<()> {
    let cookie_key = match config.session_secret {
        Some(secret) => {
            let key_bytes: Vec<u8> = secret.iter().cycle().take(64).copied().collect();
            Key::from(&key_bytes)
        }
        None => Key::generate(),
    };

    let app_state = AppState {
        registry,
        cookie_key,
        auth_token:   config.auth_token,
        db_pool:      config.db_pool,
        sea_orm_db:   config.sea_orm_db,
        market_state: config.market_state,
    };

    let protected = Router::new()
        // root
        .route("/", get(root_redirect))
        // per-tab
        .route("/tab/{tab_id}",              get(tab_index))
        .route("/tab/{tab_id}/summary",      get(tab_summary))
        .route("/tab/{tab_id}/ws",           get(tab_ws))
        .route("/tab/{tab_id}/api/metrics",  get(tab_metrics))
        .route("/tab/{tab_id}/api/exposure", get(tab_exposure))
        .route("/tab/{tab_id}/api/pnl",      get(tab_pnl))
        .route("/tab/{tab_id}/api/earnings", get(tab_earnings))
        .route("/tab/{tab_id}/api/balances", get(tab_balances))
        .route("/tab/{tab_id}/api/stats",    get(tab_stats))
        .route("/tab/{tab_id}/api/status",   get(tab_status))
        .route("/tab/{tab_id}/api/control",  post(tab_control))
        // connections management
        .route("/connections", get(connections_page))
        .route("/api/connections", get(connections_list).post(connections_add))
        .route("/api/connections/{id}", delete(connections_remove))
        // charts tab
        .route("/charts",         get(charts_redirect))
        .route("/charts/markets", get(charts_markets))
        .route("/charts/wmid",    get(charts_wmid))
        .route("/charts/one",     get(charts_one))
        .route("/ws/charts",      get(ws_charts))
        // on-the-fly diagnostic report
        .route("/diag/{id}",      get(diag_by_id))
        // auth
        .route("/logout", post(logout))
        .route_layer(middleware::from_fn_with_state(app_state.clone(), auth_middleware));

    let router = Router::new()
        .merge(protected)
        .route("/login", get(get_login).post(post_login))
        .layer(CompressionLayer::new())
        .with_state(app_state);

    let addr: SocketAddr = format!("0.0.0.0:{}", config.port).parse()?;

    match (config.tls_cert, config.tls_key) {
        (Some(cert), Some(key)) => {
            let tls_config = RustlsConfig::from_pem_file(&cert, &key).await?;
            info!("dashboard listening on https://{addr} (cert: {})", cert.display());
            axum_server::bind_rustls(addr, tls_config)
                .serve(router.into_make_service())
                .await?;
        }
        _ => {
            let listener = tokio::net::TcpListener::bind(addr).await?;
            info!("dashboard listening on http://{addr}");
            axum::serve(listener, router).await?;
        }
    }
    Ok(())
}
