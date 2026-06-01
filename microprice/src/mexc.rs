use std::sync::{Arc, atomic::{AtomicBool, Ordering}};

use mm::{mexc, model::{ExchangeCommunication, MmCommand, MmOrderCancelResult}};
use tracing::{debug, error};
//use std::thread;
use tungstenite::{Message, WebSocket, connect, stream::MaybeTlsStream};
use crossbeam_channel::{Receiver, Sender};
use url::Url;
use chrono::{DateTime, Utc};


use mexc_pb::pb::websocket::PushDataV3ApiWrapper;
use prost::Message as ProstMessage;

#[derive(Debug)]
pub enum MexcApiMsg {
    MmOrder(mm::model::MmOrder),
    MmCancel(mm::model::MmOrderCancel),
    //MmCancelAll(Box<mm::model::MmCancelAll>),
    MmCancelReplace(mm::model::MmOrderCancelReplace),
}


pub fn connect_with_listen_key(listen_key: &str) -> anyhow::Result<WebSocket<MaybeTlsStream<std::net::TcpStream>>> {
    let url = Url::parse(format!("wss://wbs-api.mexc.com/ws?listenKey={listen_key}").as_str()).unwrap();

    let (socket, response) = connect(url.as_str()).map_err(|e| anyhow::anyhow!("Connection error: {e}"))?;

    debug!("Connected to the Mexc server");
    debug!("Response HTTP code: {}", response.status());
    debug!("Response headers:");
    for (ref header, ref header_value) in response.headers() {
        debug!("* {}: {:?}", header, header_value);
    }

    Ok(socket)
}



pub fn start_mexc_api_thread(mexc_rx: Receiver<MexcApiMsg>, shutdown_mexc: Arc<AtomicBool>, mexc_tx_mm_command: Sender<MmCommand>) -> std::thread::JoinHandle<anyhow::Result<()>> {
    
    std::thread::spawn(move || {

        let api = mm::mexc::MexcApiBlocking::new(mm::mexc::MexcApiSettings::default());
        api.pre_warm();

        loop {
            let msg = mexc_rx.recv();
            match msg {
                Ok(MexcApiMsg::MmOrder(mm_order)) => {
                    if let Some(order_with_order_id) = api.send_order_request(mm_order) {
                        // Websocket updates do always send order updates, but to be sure, we send back the order with order_id
                        mexc_tx_mm_command.send(MmCommand::OrderInfo(Box::new(order_with_order_id)))?;
                    }
                }
                Ok(MexcApiMsg::MmCancel(mm_order_cancel)) => {
                    if api.cancel_order(mm_order_cancel.clone()) {
                        // Send confirmation of cancellation
                        mexc_tx_mm_command.send(MmCommand::OrderCancelResult(MmOrderCancelResult {
                            cancel: mm_order_cancel,
                            error: None,
                            success: true
                        }))?;
                    }
                    else {
                        // Cancellation failed probably because order was already filled or canceled
                        mexc_tx_mm_command.send(MmCommand::OrderCancelResult(MmOrderCancelResult {
                            cancel: mm_order_cancel,
                            error: Some(anyhow::anyhow!("Failed to cancel order")),
                            success: false
                        }))?;
                    }
                }
                Ok(MexcApiMsg::MmCancelReplace(_mm_order_cancel_replace)) => {
                    todo!("MmCancelReplace not there - use Cancel and New")
                }
                Err(e) => {
                    error!("Error receiving Mexc API message: {}", e);
                }
            }
            if shutdown_mexc.load(Ordering::Relaxed) {
                debug!("Shutting down Mexc API thread");
                break;
            }
        }
        anyhow::Ok(())
    })
}

pub fn start_mexc_stream_thread(mexc_tx: Sender<MmCommand>, shutdown_mexc: Arc<AtomicBool>) -> std::thread::JoinHandle<anyhow::Result<()>> {


    std::thread::spawn(move || {
        let client = mexc::MexcApiBlocking::new(mexc::MexcApiSettings::default());
        client.pre_warm();
        // POST /api/v3/userDataStream to get listenKey
        // send ping every 30 minutes to keep alive:
        // PUT /api/v3/userDataStream
        let listen_key = client.get_listen_key()?;
        let mut listen_key = listen_key.listen_key;
        debug!("Mexc listen key: {:?}", listen_key);

        let mut socket = connect_with_listen_key(&listen_key)?;

        let market_name = "SOLUSDT".to_string();
        let channels = vec![
            format!("spot@public.aggre.bookTicker.v3.api.pb@10ms@{market_name}"),
            format!("spot@public.aggre.deals.v3.api.pb@10ms@{market_name}"),
            "spot@private.deals.v3.api.pb".to_string(),
            "spot@private.orders.v3.api.pb".to_string(),
            "spot@private.account.v3.api.pb".to_string(),
        ];

        let message = crate::model::SendableMessage::Subscription(channels);
        let json = serde_json::to_string(&message)?;
        let message = Message::Text(json.into());
        debug!("Sending subscription message: {:?}", message);
        socket.send(message.clone()).expect("Error sending message");

        let keepalive_interval = std::time::Duration::from_mins(30);
        let mut last_ping = std::time::Instant::now();

        loop {
            //Io(Os { code: 104, kind: ConnectionReset, message: "Connection reset by peer" })
            let msg = socket.read();
            if let Err(ref e) = msg {
                error!("Error reading message from Mexc websocket: {}", e);
                // reconnect
                error!("Reconnecting to Mexc websocket...");
                listen_key = client.get_listen_key()?.listen_key;
                debug!("New Mexc listen key: {:?}", listen_key);
                socket = connect_with_listen_key(&listen_key)?;

                // resubscribe to channels
                socket.send(message.clone()).expect("Error sending message");

                continue;
            }
            match msg? {
                Message::Text(text) => {
                    let text = text.to_string();
                    error!("Received text message from websocket: {}", text);

                    // sample output after subscription
                    //Text(Utf8Bytes(b"{\"method\":\"SUBSCRIPTION\",\"params\":[\"spot@public.aggre.bookTicker.v3.api.pb@10ms@SOLUSDT\",\"spot@private.deals.v3.api.pb\",\"spot@private.orders.v3.api.pb\",\"spot@private.account.v3.api.pb\"]}"))
                }
                Message::Binary(bin) => {
                    //debug!("Received binary message from websocket: {:?}", bin);
                    match PushDataV3ApiWrapper::decode(bin) {
                        Ok(pb_message) => {
                            let market_name = Arc::from(pb_message.symbol());
                            let create_time = DateTime::from_timestamp_millis(pb_message.create_time()).unwrap_or_else(|| Utc::now());
                            let send_time = DateTime::from_timestamp_millis(pb_message.send_time()).unwrap_or_else(|| create_time);

                            match pb_message.body {
                                Some(body) => {
                                    let mm_command = mm::mexc::convert_protobuf_body_into_mm_command(body, market_name, send_time);
                                    match mm_command {
                                        Ok(commands) => {
                                            for cmd in commands {
                                                mexc_tx.send(cmd)?;
                                            }
                                        }
                                        Err(err) => {
                                            error!("Error converting protobuf body into MmCommand: {}", err);
                                        }
                                    }
                                }
                                None => {
                                    error!("Received Mexc protobuf message with empty body");
                                }
                            }
                        }
                        Err(err) => {
                            //cancellation_token.cancel();
                            error!("Failed to decode protobuf message: {}", err);
                            continue;
                        }
                    }
                }
                Message::Ping(content) => {
                    //ws_sender.send(msg).await;
                    socket.send(Message::Pong(content))?;
                },
                Message::Pong(pong) => {
                    debug!("Mexc stream {:?} ping/pong/binary: {:?}", market_name, pong);
                },
                Message::Close(close_frame) => {
                    error!("Mexc stream {:?} closed {:?}", market_name, close_frame);
                    listen_key = client.get_listen_key()?.listen_key;
                    debug!("New Mexc listen key: {:?}", listen_key);
                    socket = connect_with_listen_key(&listen_key)?;
                },
                Message::Frame(frame) => {
                    debug!("Mexc stream {:?} frame: {:?}", market_name, frame);
                },
            }
            if shutdown_mexc.load(std::sync::atomic::Ordering::Relaxed) {
                debug!("Shutting down Mexc worker thread");
                break;
            }

            if last_ping.elapsed() >= keepalive_interval {
                let client_clone = client.clone();
                let listen_key_clone = listen_key.clone();
                std::thread::spawn(move || {
                    match client_clone.send_keep_alive_listen_key(&listen_key_clone) {
                        Ok(msg) => debug!("Mexc keepalive response: {}", msg),
                        Err(e) => error!("Error sending Mexc keepalive: {}", e),
                    }
                });
                last_ping = std::time::Instant::now();
            }
        }

        anyhow::Ok(())
    })
}