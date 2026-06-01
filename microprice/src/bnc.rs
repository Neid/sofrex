use std::sync::{Arc, atomic::AtomicBool};

use binance::ws_model::{CombinedStreamEvent, WebsocketEvent, WebsocketEventUntag};
use mm::model::{ExchangeName, MarketType, MmCommand, StrategyMarket};
use tracing::{debug, error};
//use std::thread;
use tungstenite::{connect, Message};
use crossbeam_channel::Sender;
use url::Url;
use serde_json::from_str;

pub fn start_bnc_stream_thread(bnc_tx: Sender<MmCommand>, shutdown: Arc<AtomicBool>) -> std::thread::JoinHandle<anyhow::Result<()>> {
    

    std::thread::spawn(move || {

        let bnc_market = StrategyMarket::get(ExchangeName::Binance, MarketType::Perpetual, "SOLUSDT").ok_or(anyhow::anyhow!("StrategyMarket not found"))?;
        let name_lowercase = bnc_market.name_clone().to_lowercase();
        let perp_one_stream_url = format!("wss://fstream.binance.com/ws/{name_lowercase}@bookTicker");
        debug!("Binance perp one stream URL: {:?}", perp_one_stream_url);
        let url = Url::parse(&perp_one_stream_url).unwrap();
        debug!("Connecting to Binance perp stream at {:?}", url);

        let (mut socket, response) = connect(url.as_str()).map_err(|e| anyhow::anyhow!("Connection error: {e}"))?;

        debug!("Connected to the server");
        debug!("Response HTTP code: {}", response.status());
        debug!("Response headers:");
        for (ref header, ref header_value) in response.headers() {
            debug!("* {}: {:?}", header, header_value);
        }

        loop {
            let msg = socket.read().expect("Error reading message");
            match msg {
                Message::Text(text) => {
                    if text.is_empty() {
                        continue;
                    }
                    //debug!("Perp stream {:?} text: {:?}", market_name_clone, text);
                    // "e" is a tag for marking different events (WebsocketEvent elements)
                    if text.contains("\"e\":") {
                        match from_str::<WebsocketEvent>(&text) {
                            Ok(event) => {
                                let mm_command = event.try_into();
                                match mm_command {
                                    Ok(cmd) => {
                                        //debug!("Perp stream WebsocketEvent {:?} MmCommand: {:?}", bnc_market.name, cmd);
                                        // send to processing queue
                                        bnc_tx.send(cmd).expect("Error sending MmCommand to processing queue");
                                    }
                                    Err(e) => {
                                        error!("Perp stream {:?} MmCommand conversion error: {:?}\ntext: {:?}", bnc_market.name, e, text);
                                        continue;
                                    }
                                }
                            },
                            Err(e) => {
                                error!("Perp stream {:?} event parse error: {:?}\ntext: {:?}", bnc_market.name, e, text);
                                continue;
                            }
                        }
                    } else {
                        match from_str::<CombinedStreamEvent<WebsocketEventUntag>>(&text) {
                            Ok(event) => {
                                todo!("ADD TryFrom trait Perp stream WebsocketEventUntag {:?} event: {:?}", bnc_market.name, event);
                            },
                            Err(e) => {
                                error!("Perp stream {:?} event parse error: {:?}\ntext: {:?}", bnc_market.name, e, text);
                                continue;
                            }
                        }
                    }
                },
                Message::Binary(bin) => {
                    debug!("Perp stream {:?} binary: {:?}", bnc_market.name, bin);
                },
                Message::Ping(content) => {
                    //ws_sender.send(msg).await;
                    socket.send(Message::Pong(content)).expect("Error sending Pong message");
                },
                Message::Pong(pong) => {
                    debug!("Perp stream {:?} ping/pong/binary: {:?}", bnc_market.name, pong);
                },
                Message::Close(close_frame) => {
                    error!("Perp stream {:?} closed {:?}", bnc_market.name, close_frame);
                    //web_socket.disconnect().await.map_err(|e| error!("Perp stream {:?} disconnect error: {:?}", market_names_all, e)).ok();
                    break;   // this will reconnect
                },
                Message::Frame(frame) => {
                    debug!("Perp stream {:?} frame: {:?}", bnc_market.name, frame);
                },
            }
            if shutdown.load(std::sync::atomic::Ordering::Relaxed) {
                debug!("Shutting down worker thread");
                break;
            }
        }

        anyhow::Ok(())
    })

}