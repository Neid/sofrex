use thiserror::Error;

pub type Result<T> = std::result::Result<T, Error>;

#[derive(Debug, Error)]
pub enum Error {
    #[error("Market maker error: {0}")]
    MarketMaker(String),

    #[error("Not authenticated")]
    NotAuthenticated,

    #[error("Arbt order request market already filled")]
    ArbtOrderRequestAlreadyFilled,

    #[error("Arbt order request value too small")]
    ArbtOrderRequestValueTooSmall,

    //#[error("placing limit order requires price")]
    //PlacingLimitOrderRequiresPrice,

    //#[error(transparent)]
    //SerdeQs(#[from] serde_qs::Error),

    #[error(transparent)]
    Reqwest(#[from] reqwest::Error),

    #[error(transparent)]
    Json(#[from] serde_json::Error),

    #[error(transparent)]
    SystemTime(#[from] std::time::SystemTimeError),

    #[error(transparent)]
    TokioTungstenite(#[from] tokio_tungstenite::tungstenite::Error),

    #[error(transparent)]
    StringUtf8Error(#[from] std::string::FromUtf8Error),
}