
use tokio::sync::mpsc;
use tokio::time;
use std::env;

use crate::model::Command;



pub async fn start_ticking(send_interval: mpsc::Sender<Command>) -> tokio::task::JoinHandle<()>
{
    tokio::spawn(async move {
        let secs = env::var("INTERVAL_TICK").unwrap_or("5".to_string());
        let secs: u64 = secs.parse().unwrap();
        log::info!("ENV INTERVAL_TICK (seconds): {}", secs);
        let mut interval = time::interval(time::Duration::from_secs(secs));

        loop {
            interval.tick().await;
            let cmd = Command::IntervalTick;
            // ignore errors
            send_interval
                .send(cmd)
                .await
                .unwrap_or_else(|e| log::error!("Send IntervalTick error: {:?}", e));
        }
    })
}
