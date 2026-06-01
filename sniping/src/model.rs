
use clap::Parser;


use mm::model::{AvailableExchange, AvailableMarket};

#[derive(Parser, Debug, Clone)]
#[command(version, about, long_about = None)]
pub struct Cli {
    // /// Disable trading, only read data from exchange (no credentials required)
    // #[clap(long, action)]
    // pub no_user_stream: bool,

    ///// Save in addition best bid/ask and trade data to database
    //#[clap(short, long, action)]
    //pub save_to_db: bool,

    /// Disable Terminal User Interface (TUI), (it can consume a bit of CPU)
    #[clap(long, action)]
    pub no_tui: bool,

    /// Exchange to making on
    #[clap(value_enum)]
    pub exchange: AvailableExchange,
    
    /// Market name to making on
    #[clap(value_enum)]
    pub market: AvailableMarket,

    /// Sniping threshold in percentage (e.g., 0.4 means 0.4%)
    #[arg(long, default_value_t = 0.4)]
    pub snt: f64,

    /// Profit target in basis points (e.g., 8 means 0.0008)
    #[arg(long, default_value_t = 8.0)]
    pub profit_target: f64,

    /// Loss cutting poin in  basis points (e.g., 2 means 0.0002)
    #[arg(long, default_value_t = 2.0)]
    pub loss_cutter: f64,
}
