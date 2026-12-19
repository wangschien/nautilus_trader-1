// -------------------------------------------------------------------------------------------------
//  Copyright (C) 2015-2026 Nautech Systems Pty Ltd. All rights reserved.
//  https://nautechsystems.io
//
//  Licensed under the GNU Lesser General Public License Version 3.0 (the "License");
//  You may not use this file except in compliance with the License.
//  You may obtain a copy of the License at https://www.gnu.org/licenses/lgpl-3.0.en.html
//
//  Unless required by applicable law or agreed to in writing, software
//  distributed under the License is distributed on an "AS IS" BASIS,
//  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
//  See the License for the specific language governing permissions and
//  limitations under the License.
// -------------------------------------------------------------------------------------------------

use std::{collections::BTreeMap, time::Duration};

use futures_util::{SinkExt, StreamExt};
use nautilus_common::live::dst::{task, time};
use nautilus_core::time::get_atomic_clock_realtime;
use nautilus_kalshi::{
    config::KalshiDataClientConfig,
    websocket::{
        client::{KalshiWebSocketClient, KalshiWsEvent},
        messages::{
            KalshiChannel, KalshiDataMessage, KalshiSubscription, KalshiUpdateAction,
            KalshiUpdated, KalshiWsMessage,
        },
        parse::decode_frame,
    },
};
use nautilus_network::dst::net::{TcpListener, TcpStream};
use rstest::rstest;
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio_tungstenite::{
    WebSocketStream, accept_async, accept_hdr_async,
    tungstenite::{Message, handshake::server},
};

use super::{
    http::{assert_auth_request, assert_no_connection, bind_peer, read_headers},
    keys,
};

fn frame(name: &str) -> String {
    let frames: BTreeMap<String, String> =
        serde_json::from_str(include_str!("../../test_data/websocket.json")).unwrap();
    frames[name].clone()
}

fn replayed_data() -> KalshiWsMessage {
    let wire: serde_json::Value = serde_json::from_str(&frame("replayed_data")).unwrap();
    KalshiWsMessage::OrderbookDelta(KalshiDataMessage {
        id: None,
        sid: 21,
        seq: Some(1),
        sending_ts_ms: Some(1_570_000_000_789),
        msg: wire["msg"].clone(),
    })
}

fn book() -> KalshiSubscription {
    KalshiSubscription {
        channel: KalshiChannel::OrderbookDelta,
        market_tickers: vec!["MARKET-A".into()],
    }
}

fn config(address: std::net::SocketAddr) -> KalshiDataClientConfig {
    KalshiDataClientConfig {
        api_key_id: Some("auth-test-id".into()),
        private_key: Some(keys::rsa_pkcs8().into()),
        base_url_ws: Some(format!("ws://{address}/custom/ws/v3").into()),
        ws_timeout_secs: 2,
        ..Default::default()
    }
}

async fn receive(ws_client: &mut WebSocketStream<TcpStream>) -> Message {
    time::timeout(Duration::from_secs(5), ws_client.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
}

async fn expect_command(ws_client: &mut WebSocketStream<TcpStream>, name: &str) {
    assert_eq!(receive(ws_client).await, Message::text(frame(name)));
}

async fn expect_command_at_id(ws_client: &mut WebSocketStream<TcpStream>, name: &str, id: u64) {
    let Message::Text(actual) = receive(ws_client).await else {
        panic!("Expected text command");
    };

    let actual: serde_json::Value = serde_json::from_str(&actual).unwrap();
    let expected: serde_json::Value = serde_json::from_str(&frame_at_id(name, id)).unwrap();
    assert_eq!(actual, expected);
}

async fn send_frame(ws_client: &mut WebSocketStream<TcpStream>, name: &str) {
    ws_client.send(Message::text(frame(name))).await.unwrap();
}

async fn send_frame_at_id(ws_client: &mut WebSocketStream<TcpStream>, name: &str, id: u64) {
    ws_client
        .send(Message::text(frame_at_id(name, id)))
        .await
        .unwrap();
}

async fn event(
    receiver: &mut tokio::sync::mpsc::UnboundedReceiver<KalshiWsEvent>,
) -> KalshiWsEvent {
    time::timeout(Duration::from_secs(5), receiver.recv())
        .await
        .unwrap()
        .unwrap()
}

async fn until_ready(
    receiver: &mut tokio::sync::mpsc::UnboundedReceiver<KalshiWsEvent>,
    generation: u64,
) {
    loop {
        if matches!(event(receiver).await, KalshiWsEvent::Ready { generation: current } if current == generation)
        {
            return;
        }
    }
}

async fn connect_book_peer(
    client: &KalshiWebSocketClient,
    listener: &TcpListener,
    acknowledgment: &str,
) -> WebSocketStream<TcpStream> {
    let (connected, socket) = tokio::join!(client.connect(), async {
        let (stream, _) = listener.accept().await.unwrap();
        let mut socket = accept_async(stream).await.unwrap();
        expect_command_at_id(&mut socket, "book_subscribe", 1).await;
        send_frame_at_id(&mut socket, acknowledgment, 1).await;
        socket
    });
    connected.unwrap();
    socket
}

async fn expect_heartbeat_pong(socket: &mut WebSocketStream<TcpStream>) {
    let payload = b"heartbeat".to_vec();
    socket
        .send(Message::Ping(payload.clone().into()))
        .await
        .unwrap();
    assert_eq!(receive(socket).await, Message::Pong(payload.into()));
}

async fn elapse_until(deadline: time::Instant) {
    tokio::time::pause();
    time::sleep_until(deadline).await;
    tokio::time::resume();
}

#[rstest]
#[case::control_only(true)]
#[case::data_only(false)]
#[tokio::test]
async fn inbound_frames_keep_websocket_active(#[case] send_ping: bool) {
    time::timeout(Duration::from_secs(50), async {
        let (listener, address) = bind_peer(0).await;
        let (client, mut events) = KalshiWebSocketClient::new(config(address)).unwrap();
        client.subscribe(book()).unwrap();
        let mut socket = connect_book_peer(&client, &listener, "book_subscribed").await;
        until_ready(&mut events, 0).await;

        let start = time::Instant::now();

        for cycle in 1..=4 {
            elapse_until(start + Duration::from_secs(10 * cycle)).await;
            assert!(client.is_active());

            if send_ping {
                expect_heartbeat_pong(&mut socket).await;
            } else {
                let wire = frame_at_sequence("valid_data", cycle);
                let message = decode_frame(wire.as_bytes()).unwrap();
                socket.send(Message::text(wire)).await.unwrap();
                assert_eq!(
                    event(&mut events).await,
                    KalshiWsEvent::Message {
                        generation: 0,
                        message,
                    }
                );
            }

            assert!(client.is_active());
        }

        client.stop().await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn replacement_delivers_after_original_receive_deadline() {
    time::timeout(Duration::from_secs(45), async {
        let (listener, address) = bind_peer(0).await;
        let (client, mut events) = KalshiWebSocketClient::new(config(address)).unwrap();
        client.subscribe(book()).unwrap();
        let original = connect_book_peer(&client, &listener, "book_subscribed").await;
        until_ready(&mut events, 0).await;

        let start = time::Instant::now();
        elapse_until(start + Duration::from_secs(10)).await;
        assert!(client.is_active());
        client.stop().await.unwrap();
        assert!(!client.is_active());
        drop(original);

        let mut replacement = connect_book_peer(&client, &listener, "book_resubscribed_3").await;
        until_ready(&mut events, 1).await;
        assert!(time::Instant::now() < start + Duration::from_secs(30));

        for seconds in [20, 30] {
            elapse_until(start + Duration::from_secs(seconds)).await;
            expect_heartbeat_pong(&mut replacement).await;
            assert!(client.is_active());
        }

        elapse_until(start + Duration::from_secs(31)).await;
        send_frame(&mut replacement, "replayed_data").await;
        assert_eq!(
            event(&mut events).await,
            KalshiWsEvent::Message {
                generation: 1,
                message: replayed_data(),
            }
        );
        assert!(client.is_active());
        client.stop().await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn initialization_authentication_control_and_duplicate_references() {
    time::timeout(Duration::from_secs(10), async {
        let (listener, address) = bind_peer(18260).await;
        let (handshake_tx, handshake_rx) = tokio::sync::oneshot::channel();
        let (commands_tx, commands_rx) = tokio::sync::oneshot::channel();

        let peer = task::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut handshake_tx = Some(handshake_tx);

            #[allow(
                clippy::result_large_err,
                reason = "Tungstenite callback requires this error type"
            )]
            let callback = move |request: &server::Request, response: server::Response| {
                let raw = request
                    .headers()
                    .iter()
                    .map(|(name, value)| format!("{name}: {}\r\n", value.to_str().unwrap()))
                    .collect::<String>();
                assert_auth_request(&raw, "/custom/ws/v3", true);
                handshake_tx.take().unwrap().send(()).unwrap();
                Ok(response)
            };

            let mut ws_client = accept_hdr_async(stream, callback).await.unwrap();
            commands_rx.await.unwrap();
            expect_command(&mut ws_client, "book_subscribe").await;
            ws_client
                .send(Message::Ping(b"heartbeat".to_vec().into()))
                .await
                .unwrap();
            let frames = [receive(&mut ws_client).await, receive(&mut ws_client).await];
            assert!(frames.contains(&Message::Pong(b"heartbeat".to_vec().into())));
            assert!(frames.contains(&Message::text(frame("ticker_subscribe"))));
            send_frame(&mut ws_client, "book_subscribed").await;
            send_frame(&mut ws_client, "ticker_subscribed").await;
            assert_eq!(
                receive(&mut ws_client).await,
                Message::text(frame("book_unsubscribe_3"))
            );
            ws_client
                .send(Message::text(frame("book_unsubscribed_3")))
                .await
                .unwrap();
            let _ = ws_client.next().await;
        });

        let (client, mut events) = KalshiWebSocketClient::new(config(address)).unwrap();
        client.subscribe(book()).unwrap();
        client.subscribe(book()).unwrap();
        let connecting = client.clone();
        let connect = task::spawn(async move { connecting.connect().await });
        handshake_rx.await.unwrap();
        assert!(!client.is_active());
        client
            .subscribe(KalshiSubscription {
                channel: KalshiChannel::Ticker,
                market_tickers: vec!["MARKET-B".into()],
            })
            .unwrap();

        commands_tx.send(()).unwrap();
        connect.await.unwrap().unwrap();
        assert!(client.is_active());
        until_ready(&mut events, 0).await;
        client.unsubscribe(&book()).unwrap();
        assert!(client.is_active());
        client.unsubscribe(&book()).unwrap();

        loop {
            if let KalshiWsEvent::Message {
                message: KalshiWsMessage::Unsubscribed { sid: 11, .. },
                ..
            } = event(&mut events).await
            {
                break;
            }
        }

        client.stop().await.unwrap();
        client.stop().await.unwrap();
        client.reset().await.unwrap();
        client.dispose().await.unwrap();
        client.dispose().await.unwrap();
        assert!(!client.is_active());
        assert_eq!(
            client.subscribe(book()).unwrap_err().to_string(),
            "Kalshi WebSocket client is disposed"
        );
        assert_eq!(
            client.connect().await.unwrap_err().to_string(),
            "Kalshi WebSocket client is disposed"
        );
        peer.await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn removal_while_subscribing_and_resubscribe_during_unsubscribe() {
    time::timeout(Duration::from_secs(10), async {
        let (listener, address) = bind_peer(18261).await;
        let (subscribing_tx, subscribing_rx) = tokio::sync::oneshot::channel();
        let (removed_tx, removed_rx) = tokio::sync::oneshot::channel();
        let (unsubscribing_tx, unsubscribing_rx) = tokio::sync::oneshot::channel();
        let (resubscribe_tx, resubscribe_rx) = tokio::sync::oneshot::channel();

        let peer = task::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut ws_client = accept_async(stream).await.unwrap();
            expect_command(&mut ws_client, "book_subscribe").await;
            send_frame(&mut ws_client, "wrong_channel").await;
            send_frame(&mut ws_client, "wrong_id").await;
            subscribing_tx.send(()).unwrap();
            removed_rx.await.unwrap();
            send_frame(&mut ws_client, "book_subscribed").await;
            expect_command(&mut ws_client, "book_unsubscribe_2").await;
            unsubscribing_tx.send(()).unwrap();
            resubscribe_rx.await.unwrap();
            send_frame(&mut ws_client, "unsubscribed_without_id").await;
            send_frame(&mut ws_client, "book_subscribed").await;
            expect_command(&mut ws_client, "book_resubscribe_3").await;
            send_frame(&mut ws_client, "book_resubscribed_3").await;
            send_frame(&mut ws_client, "replayed_data").await;
            let _ = ws_client.next().await;
        });

        let (client, mut events) = KalshiWebSocketClient::new(config(address)).unwrap();
        client.subscribe(book()).unwrap();
        let connecting = client.clone();
        let connect = task::spawn(async move { connecting.connect().await });
        subscribing_rx.await.unwrap();
        client.unsubscribe(&book()).unwrap();
        removed_tx.send(()).unwrap();
        unsubscribing_rx.await.unwrap();
        assert!(!client.is_active());
        client.subscribe(book()).unwrap();
        resubscribe_tx.send(()).unwrap();
        connect.await.unwrap().unwrap();
        until_ready(&mut events, 0).await;
        assert_eq!(
            event(&mut events).await,
            KalshiWsEvent::Message {
                generation: 0,
                message: replayed_data()
            }
        );
        client.stop().await.unwrap();
        peer.await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn updates_correlate_sid_filter_snapshot_and_malformed_recovery() {
    time::timeout(Duration::from_secs(10), async {
        let (listener, address) = bind_peer(18262).await;
        let peer = task::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut ws_client = accept_async(stream).await.unwrap();
            expect_command(&mut ws_client, "book_subscribe").await;
            send_frame(&mut ws_client, "book_subscribed").await;
            expect_command(&mut ws_client, "add_market").await;
            send_frame(&mut ws_client, "stale_terminal_id").await;
            send_frame(&mut ws_client, "stale_terminal_sid").await;
            send_frame(&mut ws_client, "mismatched_terminal_sid").await;
            send_frame(&mut ws_client, "wrong_update_sid").await;
            ws_client
                .send(Message::text(frame_at_sequence("wrong_update_markets", 1)))
                .await
                .unwrap();
            send_frame(&mut ws_client, "added_market").await;
            expect_command(&mut ws_client, "delete_market").await;
            send_frame(&mut ws_client, "deleted_market").await;
            expect_command(&mut ws_client, "snapshot").await;
            send_frame(&mut ws_client, "malformed").await;
            send_frame(&mut ws_client, "stale_data").await;
            send_frame(&mut ws_client, "snapshot_ok").await;
            send_frame(&mut ws_client, "snapshot_wrong_id").await;
            send_frame(&mut ws_client, "snapshot_wrong_sid").await;
            ws_client
                .send(Message::text(frame_at_sequence("snapshot_wrong_market", 6)))
                .await
                .unwrap();
            ws_client
                .send(Message::text(frame_at_sequence("snapshot_data", 7)))
                .await
                .unwrap();
            expect_command(&mut ws_client, "add_after_snapshot").await;
            send_frame(&mut ws_client, "added_after_snapshot").await;
            let _ = ws_client.next().await;
        });

        let (client, mut events) = KalshiWebSocketClient::new(config(address)).unwrap();
        client.subscribe(book()).unwrap();
        client.connect().await.unwrap();
        until_ready(&mut events, 0).await;
        client
            .update_subscription(
                &book(),
                KalshiUpdateAction::AddMarkets,
                vec!["MARKET-C".into()],
            )
            .unwrap();
        assert_eq!(
            event(&mut events).await,
            KalshiWsEvent::Message {
                generation: 0,
                message: KalshiWsMessage::Ok {
                    id: Some(2),
                    sid: Some(11),
                    seq: Some(2),
                    sending_ts_ms: Some(1_570_000_000_321),
                    msg: Some(KalshiUpdated {
                        market_tickers: vec!["MARKET-A".into(), "MARKET-C".into()],
                    }),
                },
            }
        );
        until_ready(&mut events, 0).await;
        client
            .update_subscription(
                &book(),
                KalshiUpdateAction::DeleteMarkets,
                vec!["MARKET-A".into()],
            )
            .unwrap();
        until_ready(&mut events, 0).await;
        client
            .update_subscription(
                &book(),
                KalshiUpdateAction::GetSnapshot,
                vec!["MARKET-C".into()],
            )
            .unwrap();

        loop {
            match event(&mut events).await {
                KalshiWsEvent::Message {
                    generation,
                    message,
                } if message
                    == decode_frame(frame_at_sequence("snapshot_data", 7).as_bytes()).unwrap() =>
                {
                    assert_eq!(generation, 0);
                    break;
                }
                KalshiWsEvent::Error { message, .. } => {
                    assert_eq!(message, "Malformed Kalshi WebSocket frame");
                }
                KalshiWsEvent::Message {
                    message: KalshiWsMessage::Ok { .. },
                    ..
                } => {}
                other => panic!("unexpected event: {other:?}"),
            }
        }

        client
            .update_subscription(
                &book(),
                KalshiUpdateAction::AddMarkets,
                vec!["MARKET-A".into()],
            )
            .unwrap();
        until_ready(&mut events, 0).await;
        client.stop().await.unwrap();
        peer.await.unwrap();
    })
    .await
    .unwrap();
}

fn frame_at_id(name: &str, id: u64) -> String {
    let mut value: serde_json::Value = serde_json::from_str(&frame(name)).unwrap();
    value["id"] = id.into();
    value.to_string()
}

fn frame_at_sequence(name: &str, sequence: u64) -> String {
    let mut value: serde_json::Value = serde_json::from_str(&frame(name)).unwrap();
    value["seq"] = sequence.into();
    value.to_string()
}

#[rstest]
#[case("overflow", 25, true)]
#[case("channel_error", 10, true)]
#[case("overflow", 25, false)]
#[tokio::test]
async fn reconnect_replays_active_and_pending_except_removed_intent(
    #[case] error: &str,
    #[case] code: u32,
    #[case] remove_pending: bool,
) {
    time::timeout(Duration::from_secs(12), async {
        let (listener, address) = bind_peer(18263).await;
        let error_frame = decode_frame(frame(error).as_bytes()).unwrap();
        let error = error.to_owned();
        let (pending_tx, pending_rx) = tokio::sync::oneshot::channel();
        let (removed_tx, removed_rx) = tokio::sync::oneshot::channel();

        let peer = task::spawn(async move {
            let mut timestamps = Vec::new();
            let mut first_socket = None;
            let mut pending_tx = Some(pending_tx);
            let mut removed_rx = Some(removed_rx);

            for attempt in 0..2 {
                let (stream, _) = listener.accept().await.unwrap();

                #[allow(
                    clippy::result_large_err,
                    reason = "Tungstenite callback requires this error type"
                )]
                let callback = |request: &server::Request, response: server::Response| {
                    let raw = request
                        .headers()
                        .iter()
                        .map(|(name, value)| format!("{name}: {}\r\n", value.to_str().unwrap()))
                        .collect::<String>();
                    timestamps.push(assert_auth_request(&raw, "/custom/ws/v3", true));
                    Ok(response)
                };

                let mut ws_client = accept_hdr_async(stream, callback).await.unwrap();
                if attempt == 0 {
                    expect_command(&mut ws_client, "book_subscribe").await;
                    send_frame(&mut ws_client, "book_subscribed").await;
                    expect_command(&mut ws_client, "ticker_subscribe").await;
                    pending_tx.take().unwrap().send(()).unwrap();
                    removed_rx.take().unwrap().await.unwrap();

                    while nautilus_core::time::get_atomic_clock_realtime().get_time_ms()
                        <= timestamps[0]
                    {
                        task::yield_now().await;
                    }

                    send_frame(&mut ws_client, &error).await;
                    first_socket = Some(ws_client);
                } else {
                    drop(first_socket.take());
                    expect_command(&mut ws_client, "replayed_book_3").await;
                    send_frame(&mut ws_client, "wrong_id").await;
                    send_frame(&mut ws_client, "book_resubscribed_3").await;
                    send_frame(&mut ws_client, "valid_data").await;
                    if !remove_pending {
                        expect_command(&mut ws_client, "ticker_replay").await;
                        send_frame(&mut ws_client, "ticker_replayed").await;
                    }

                    send_frame(&mut ws_client, "replayed_data").await;
                    let _ = ws_client.next().await;
                }
            }

            assert!(timestamps[1] > timestamps[0]);
        });

        let (client, mut events) = KalshiWebSocketClient::new(config(address)).unwrap();
        client.subscribe(book()).unwrap();

        let ticker = KalshiSubscription {
            channel: KalshiChannel::Ticker,
            market_tickers: vec!["MARKET-B".into()],
        };

        client.subscribe(ticker.clone()).unwrap();
        let connecting = client.clone();
        let connect = task::spawn(async move { connecting.connect().await });
        pending_rx.await.unwrap();
        expect_subscribed(&mut events, 0, 11).await;

        if remove_pending {
            client.unsubscribe(&ticker).unwrap();
        }

        removed_tx.send(()).unwrap();
        assert_eq!(
            event(&mut events).await,
            KalshiWsEvent::Error {
                generation: 0,
                message: format!("Kalshi WebSocket protocol error {code}")
            }
        );
        assert_eq!(
            event(&mut events).await,
            KalshiWsEvent::Message {
                generation: 0,
                message: error_frame
            }
        );
        connect.await.unwrap().unwrap();
        expect_subscribed(&mut events, 1, 21).await;
        if !remove_pending {
            expect_subscribed(&mut events, 1, 22).await;
        }
        assert_eq!(
            event(&mut events).await,
            KalshiWsEvent::Ready { generation: 1 }
        );
        assert_eq!(
            event(&mut events).await,
            KalshiWsEvent::Message {
                generation: 1,
                message: replayed_data()
            }
        );
        client.stop().await.unwrap();
        peer.await.unwrap();
    })
    .await
    .unwrap();
}

#[rstest]
#[case(26)]
#[case(27)]
#[tokio::test]
async fn rejected_subscribe_retains_intent_without_immediate_retry(#[case] code: u32) {
    time::timeout(Duration::from_secs(10), async {
        let (listener, address) = bind_peer(18264).await;
        let (expired_tx, expired_rx) = tokio::sync::oneshot::channel();
        let (fenced_tx, fenced_rx) = tokio::sync::oneshot::channel();

        let peer = task::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut ws_client = accept_async(stream).await.unwrap();
            expect_command(&mut ws_client, "book_subscribe").await;
            send_frame(&mut ws_client, &format!("limit_{code}")).await;
            assert_no_connection(&listener, address, async {
                let monitor = async {
                    while let Some(Ok(frame)) = ws_client.next().await {
                        assert!(
                            !frame.is_text(),
                            "Unexpected retry on the original connection"
                        );
                    }
                    std::future::pending::<()>().await;
                };
                tokio::select! {
                    () = monitor => unreachable!(),
                    result = expired_rx => result.unwrap(),
                }
            })
            .await;
            fenced_tx.send(()).unwrap();
            let (stream, _) = listener.accept().await.unwrap();
            let mut ws_client = accept_async(stream).await.unwrap();
            expect_command_at_id(&mut ws_client, "replay_after_rejection", 1).await;
            send_frame_at_id(&mut ws_client, "ack_after_rejection", 1).await;
            send_frame(&mut ws_client, "replayed_data").await;
            let _ = ws_client.next().await;
        });

        let (client, mut events) = KalshiWebSocketClient::new(config(address)).unwrap();
        client.subscribe(book()).unwrap();
        let connecting = client.clone();
        let connect = task::spawn(async move { connecting.connect().await });
        assert_eq!(
            event(&mut events).await,
            KalshiWsEvent::Error {
                generation: 0,
                message: format!("Kalshi WebSocket protocol error {code}")
            }
        );
        assert!(!client.is_active());
        let error = connect.await.unwrap().unwrap_err();
        assert_eq!(
            error.to_string(),
            "Kalshi WebSocket subscription restoration timed out"
        );
        expired_tx.send(()).unwrap();
        fenced_rx.await.unwrap();
        client.connect().await.unwrap();
        until_ready(&mut events, 1).await;
        assert_eq!(
            event(&mut events).await,
            KalshiWsEvent::Message {
                generation: 1,
                message: replayed_data()
            }
        );
        client.stop().await.unwrap();
        peer.await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn update_timeout_recovers_despite_continuous_frames() {
    time::timeout(Duration::from_secs(10), async {
        let (listener, address) = bind_peer(18265).await;
        let peer = task::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut ws_client = accept_async(stream).await.unwrap();
            expect_command(&mut ws_client, "book_subscribe").await;
            send_frame(&mut ws_client, "book_subscribed").await;
            expect_command(&mut ws_client, "add_market").await;
            let data = frame("valid_data");
            let traffic = task::spawn(async move {
                while ws_client.send(Message::text(data.clone())).await.is_ok() {
                    task::yield_now().await;
                }
            });

            let (stream, _) = listener.accept().await.unwrap();
            let mut ws_client = accept_async(stream).await.unwrap();
            traffic.abort();
            let _ = traffic.await;
            expect_command(&mut ws_client, "replay_updated_filter").await;
            send_frame(&mut ws_client, "book_resubscribed_3").await;
            let _ = ws_client.next().await;
        });

        let (client, mut events) = KalshiWebSocketClient::new(config(address)).unwrap();
        client.subscribe(book()).unwrap();
        client.connect().await.unwrap();
        until_ready(&mut events, 0).await;
        client
            .update_subscription(
                &book(),
                KalshiUpdateAction::AddMarkets,
                vec!["MARKET-C".into()],
            )
            .unwrap();

        loop {
            if let KalshiWsEvent::Error {
                generation,
                message,
            } = event(&mut events).await
            {
                assert_eq!(generation, 0);
                assert_eq!(
                    message,
                    "Kalshi WebSocket command acknowledgement timed out"
                );
                break;
            }
        }

        until_ready(&mut events, 1).await;
        assert!(client.is_active());
        client.stop().await.unwrap();
        peer.await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn reset_clears_references_and_consumer_close_stops_transport() {
    time::timeout(Duration::from_secs(10), async {
        let (listener, address) = bind_peer(18266).await;

        let peer = task::spawn(async move {
            for attempt in 0..2 {
                let (stream, _) = listener.accept().await.unwrap();
                let mut ws_client = accept_async(stream).await.unwrap();
                expect_command(&mut ws_client, "book_subscribe").await;
                send_frame(&mut ws_client, "book_subscribed").await;
                if attempt == 1 {
                    expect_command(&mut ws_client, "book_unsubscribe_2").await;
                    send_frame(&mut ws_client, "book_unsubscribed_2").await;
                }

                assert!(matches!(
                    ws_client.next().await,
                    None | Some(Err(_) | Ok(Message::Close(_)))
                ));
            }
        });

        let (client, mut events) = KalshiWebSocketClient::new(config(address)).unwrap();
        client.subscribe(book()).unwrap();
        client.subscribe(book()).unwrap();
        client.connect().await.unwrap();
        client.reset().await.unwrap();

        while events.try_recv().is_ok() {}
        client.connect().await.unwrap();
        until_ready(&mut events, 1).await;
        client.subscribe(book()).unwrap();
        until_ready(&mut events, 1).await;
        client.unsubscribe(&book()).unwrap();

        loop {
            if matches!(
                event(&mut events).await,
                KalshiWsEvent::Message {
                    message: KalshiWsMessage::Unsubscribed { sid: 11, .. },
                    ..
                }
            ) {
                break;
            }
        }

        drop(events);
        peer.await.unwrap();
        client.stop().await.unwrap();
        client.dispose().await.unwrap();
    })
    .await
    .unwrap();
}

#[rstest]
#[case(KalshiChannel::OrderbookDelta, vec![], "order books require market tickers")]
#[case(KalshiChannel::Ticker, vec![String::new()], "market tickers must not be empty")]
#[case(KalshiChannel::Ticker, vec!["A".into(),"A".into()], "duplicate market ticker")]
#[case(KalshiChannel::MarketLifecycleV2, vec!["A".into()], "channel does not support market filters")]
fn invalid_subscription_arguments_are_rejected(
    #[case] channel: KalshiChannel,
    #[case] market_tickers: Vec<String>,
    #[case] expected: &str,
) {
    let (client, _) = KalshiWebSocketClient::new(KalshiDataClientConfig::default()).unwrap();

    let subscription = KalshiSubscription {
        channel,
        market_tickers,
    };

    assert_eq!(
        client.subscribe(subscription).unwrap_err().to_string(),
        expected
    );
}

#[rstest]
fn positions_accept_documented_market_filters() {
    let (client, _receiver) =
        KalshiWebSocketClient::new(KalshiDataClientConfig::default()).unwrap();

    let subscription = KalshiSubscription {
        channel: KalshiChannel::MarketPositions,
        market_tickers: vec!["MARKET-A".into()],
    };

    assert_eq!(
        client.subscribe(subscription).map_err(|e| e.to_string()),
        Ok(())
    );
}

#[tokio::test]
async fn ticker_updates_request_snapshots_only_for_added_markets() {
    time::timeout(Duration::from_secs(10), async {
        let (listener, address) = bind_peer(18270).await;
        let peer = task::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut ws_client = accept_async(stream).await.unwrap();
            expect_command(&mut ws_client, "ticker_subscribe_1").await;
            send_frame(&mut ws_client, "ticker_subscribed_1").await;
            expect_command(&mut ws_client, "ticker_add").await;
            send_frame(&mut ws_client, "ticker_added").await;
            expect_command(&mut ws_client, "ticker_delete").await;
            send_frame(&mut ws_client, "ticker_deleted").await;
            let _ = ws_client.next().await;
        });

        let original = KalshiSubscription {
            channel: KalshiChannel::Ticker,
            market_tickers: vec!["MARKET-B".into()],
        };

        let (client, mut events) = KalshiWebSocketClient::new(config(address)).unwrap();
        client.subscribe(original.clone()).unwrap();
        client.connect().await.unwrap();
        until_ready(&mut events, 0).await;
        client
            .update_subscription(
                &original,
                KalshiUpdateAction::AddMarkets,
                vec!["MARKET-C".into()],
            )
            .unwrap();
        until_ready(&mut events, 0).await;
        client
            .update_subscription(
                &original,
                KalshiUpdateAction::DeleteMarkets,
                vec!["MARKET-B".into()],
            )
            .unwrap();
        until_ready(&mut events, 0).await;
        client.stop().await.unwrap();
        peer.await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn lifecycle_event_fee_updates_require_subscription_ownership() {
    time::timeout(Duration::from_secs(10), async {
        let (listener, address) = bind_peer(18271).await;
        let peer = task::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut ws_client = accept_async(stream).await.unwrap();
            expect_command(&mut ws_client, "lifecycle_subscribe").await;
            send_frame(&mut ws_client, "lifecycle_subscribed").await;
            send_frame(&mut ws_client, "event_fee_wrong_sid").await;
            send_frame(&mut ws_client, "event_fee_update").await;
            let _ = ws_client.next().await;
        });

        let (client, mut events) = KalshiWebSocketClient::new(config(address)).unwrap();
        client
            .subscribe(KalshiSubscription {
                channel: KalshiChannel::MarketLifecycleV2,
                market_tickers: vec![],
            })
            .unwrap();

        client.connect().await.unwrap();
        until_ready(&mut events, 0).await;
        let expected_msg = serde_json::from_str::<serde_json::Value>(&frame("event_fee_update"))
            .unwrap()["msg"]
            .clone();
        assert_eq!(
            event(&mut events).await,
            KalshiWsEvent::Message {
                generation: 0,
                message: KalshiWsMessage::EventFeeUpdate(KalshiDataMessage {
                    id: None,
                    sid: 31,
                    seq: Some(17),
                    sending_ts_ms: Some(1_570_000_000_654),
                    msg: expected_msg,
                }),
            }
        );
        client.stop().await.unwrap();
        peer.await.unwrap();
    })
    .await
    .unwrap();
}

const MANAGED_PATH: &str = "/custom/ws/v3";

struct SignedUpgrade {
    timestamp: u64,
    signature: String,
}

fn check_signed_upgrade(
    headers: &str,
    rsa: bool,
    lower_bound: u64,
    previous: Option<&SignedUpgrade>,
) -> SignedUpgrade {
    let access_fields = [
        "kalshi-access-key",
        "kalshi-access-timestamp",
        "kalshi-access-signature",
    ];
    let fields: Vec<_> = headers
        .lines()
        .filter_map(|line| line.split_once(": "))
        .collect();

    for name in access_fields {
        assert_eq!(
            fields
                .iter()
                .filter(|(field, _)| field.eq_ignore_ascii_case(name))
                .count(),
            1
        );
    }
    let receipt = get_atomic_clock_realtime().get_time_ms();
    let timestamp = assert_auth_request(headers, MANAGED_PATH, rsa);
    assert!((lower_bound..=receipt).contains(&timestamp));
    assert!(receipt - timestamp <= 30_000);
    let signature = fields
        .iter()
        .find(|(key, _)| key.eq_ignore_ascii_case(access_fields[2]))
        .unwrap()
        .1
        .to_owned();

    if let Some(previous) = previous {
        assert!(timestamp > previous.timestamp);
        assert_ne!(signature, previous.signature);
    }
    SignedUpgrade {
        timestamp,
        signature,
    }
}

async fn accept_signed_upgrade(
    stream: TcpStream,
    rsa: bool,
    lower_bound: u64,
    previous: Option<&SignedUpgrade>,
) -> (WebSocketStream<TcpStream>, SignedUpgrade) {
    let mut signed = None;
    #[allow(
        clippy::result_large_err,
        reason = "Tungstenite callback requires this error type"
    )]
    let callback = |request: &server::Request, response: server::Response| {
        assert_eq!(request.uri().path(), MANAGED_PATH);
        for name in [
            "kalshi-access-key",
            "kalshi-access-timestamp",
            "kalshi-access-signature",
        ] {
            assert_eq!(request.headers().get_all(name).iter().count(), 1);
        }
        let headers = request
            .headers()
            .iter()
            .map(|(name, value)| format!("{name}: {}\r\n", value.to_str().unwrap()))
            .collect::<String>();
        signed = Some(check_signed_upgrade(&headers, rsa, lower_bound, previous));
        Ok(response)
    };
    let socket = accept_hdr_async(stream, callback).await.unwrap();
    (socket, signed.unwrap())
}

async fn later_signing_time(previous: &SignedUpgrade) -> u64 {
    loop {
        let now = get_atomic_clock_realtime().get_time_ms();
        if now > previous.timestamp {
            return now;
        }
        task::yield_now().await;
    }
}

async fn expect_subscribed(
    events: &mut tokio::sync::mpsc::UnboundedReceiver<KalshiWsEvent>,
    expected_generation: u64,
    expected_sid: u64,
) {
    let KalshiWsEvent::Message {
        generation,
        message: KalshiWsMessage::Subscribed { msg, .. },
    } = event(events).await
    else {
        panic!("Expected subscription acknowledgment");
    };
    assert_eq!(generation, expected_generation);
    assert_eq!(msg.sid, expected_sid);
}

async fn expect_generation_data(
    socket: &mut WebSocketStream<TcpStream>,
    events: &mut tokio::sync::mpsc::UnboundedReceiver<KalshiWsEvent>,
    generation: u64,
    sid: u64,
) {
    let mut data: Value = serde_json::from_str(&frame("replayed_data")).unwrap();
    data["sid"] = sid.into();
    let data = data.to_string();
    let expected = decode_frame(data.as_bytes()).unwrap();
    socket.send(Message::text(data)).await.unwrap();
    assert_eq!(event(events).await, KalshiWsEvent::Ready { generation });
    assert_eq!(
        event(events).await,
        KalshiWsEvent::Message {
            generation,
            message: expected
        }
    );
    assert!(events.try_recv().is_err());
}

#[rstest]
#[case::rsa(&keys::rsa_pkcs8(), true)]
#[case::ed25519(&keys::ed25519_pkcs8(), false)]
#[tokio::test]
async fn managed_reconnect_resigns_and_replays_retained_intent(
    #[case] pem: &str,
    #[case] rsa: bool,
) {
    time::timeout(Duration::from_secs(25), async {
        let (listener, address) = bind_peer(0).await;
        let mut config = config(address);
        config.base_url_ws = Some(format!("ws://{address}/custom/extra/../ws/v3").into());
        config.private_key = Some(pem.into());
        let (client, mut events) = KalshiWebSocketClient::new(config).unwrap();
        client.subscribe(book()).unwrap();
        let ticker = KalshiSubscription {
            channel: KalshiChannel::Ticker,
            market_tickers: vec!["MARKET-B".into()],
        };
        client.subscribe(ticker.clone()).unwrap();

        let start = get_atomic_clock_realtime().get_time_ms();
        let initial_peer = async {
            let (stream, _) = listener.accept().await.unwrap();
            let (mut socket, signed) = accept_signed_upgrade(stream, rsa, start, None).await;
            expect_command(&mut socket, "book_subscribe").await;
            send_frame(&mut socket, "book_subscribed").await;
            expect_command(&mut socket, "ticker_subscribe").await;
            send_frame(&mut socket, "ticker_subscribed").await;
            (socket, signed)
        };
        let (connected, (mut socket, mut signed)) = tokio::join!(client.connect(), initial_peer);
        connected.unwrap();
        let mut sid = 11;
        expect_subscribed(&mut events, 0, sid).await;
        expect_subscribed(&mut events, 0, 12).await;
        expect_generation_data(&mut socket, &mut events, 0, sid).await;

        for generation in 1..=3 {
            let mut lower_bound = later_signing_time(&signed).await;
            drop(socket);
            let (mut stream, _) = listener.accept().await.unwrap();
            assert!(!client.is_active());
            assert!(events.try_recv().is_err());

            if generation == 1 {
                client.unsubscribe(&ticker).unwrap();
                client.update_subscription(&book(), KalshiUpdateAction::AddMarkets, vec!["MARKET-C".into()]).unwrap();

                let headers = read_headers(&mut stream).await;
                assert!(headers.starts_with("GET /custom/ws/v3 HTTP/1.1\r\n"));
                signed = check_signed_upgrade(&headers, rsa, lower_bound, Some(&signed));
                lower_bound = later_signing_time(&signed).await;
                stream.write_all(b"HTTP/1.1 503 Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").await.unwrap();
                drop(stream);
                (stream, _) = listener.accept().await.unwrap();
                assert!(!client.is_active());
                assert!(events.try_recv().is_err());
            }

            (socket, signed) = accept_signed_upgrade(stream, rsa, lower_bound, Some(&signed)).await;
            let id = generation + 2;
            let next_sid = 20 + generation;
            expect_command_at_id(&mut socket, "replay_updated_filter", id).await;
            assert!(!client.is_active());

            socket.send(Message::text(json!({
                "id": id - 1, "type": "subscribed", "msg": { "channel": "orderbook_delta", "sid": sid }
            }).to_string())).await.unwrap();
            let mut stale: Value = serde_json::from_str(&frame("valid_data")).unwrap();
            stale["sid"] = sid.into();
            socket.send(Message::text(stale.to_string())).await.unwrap();
            expect_heartbeat_pong(&mut socket).await;
            assert!(time::timeout(Duration::from_millis(50), events.recv()).await.is_err());
            assert!(time::timeout(Duration::from_millis(50), socket.next()).await.is_err());
            assert!(!client.is_active());

            socket.send(Message::text(json!({
                "id": id, "type": "subscribed", "msg": { "channel": "orderbook_delta", "sid": next_sid }
            }).to_string())).await.unwrap();
            sid = next_sid;
            expect_subscribed(&mut events, generation, sid).await;
            expect_generation_data(&mut socket, &mut events, generation, sid).await;
            assert!(client.is_active());
        }
        client.stop().await.unwrap();
    })
    .await
    .unwrap();
}

#[derive(Clone, Copy)]
enum Shutdown {
    Stop,
    Reset,
    Dispose,
}

impl Shutdown {
    async fn run(self, client: &KalshiWebSocketClient) {
        match self {
            Self::Stop => client.stop().await,
            Self::Reset => client.reset().await,
            Self::Dispose => client.dispose().await,
        }
        .unwrap();
    }
}

#[rstest]
#[case::stop(Shutdown::Stop)]
#[case::reset(Shutdown::Reset)]
#[case::dispose(Shutdown::Dispose)]
#[tokio::test]
async fn managed_shutdown_prevents_redial_and_respects_intent(
    #[case] shutdown: Shutdown,
    #[values(false, true)] held_replacement: bool,
) {
    time::timeout(Duration::from_secs(25), async {
        let (listener, address) = bind_peer(0).await;
        let (client, mut events) = KalshiWebSocketClient::new(config(address)).unwrap();
        let clone = client.clone();
        client.subscribe(book()).unwrap();

        let first_upgrade = async {
            let (stream, _) = listener.accept().await.unwrap();
            let (mut socket, signed) = accept_signed_upgrade(stream, true, 0, None).await;
            expect_command(&mut socket, "book_subscribe").await;
            send_frame(&mut socket, "book_subscribed").await;
            (socket, signed)
        };
        let (result, (socket, signed)) = tokio::join!(client.connect(), first_upgrade);
        result.unwrap();
        expect_subscribed(&mut events, 0, 11).await;
        assert_eq!(
            event(&mut events).await,
            KalshiWsEvent::Ready { generation: 0 }
        );
        assert_no_connection(&listener, address, async { clone.connect().await.unwrap() }).await;

        let mut lower_bound = later_signing_time(&signed).await;
        let (active, mut held, signed) = if held_replacement {
            drop(socket);
            let (mut stream, _) = listener.accept().await.unwrap();
            let raw = read_headers(&mut stream).await;
            assert!(raw.starts_with("GET /custom/ws/v3 HTTP/1.1\r\n"));
            let signed = check_signed_upgrade(&raw, true, lower_bound, Some(&signed));
            assert!(!client.is_active());
            (None, Some(stream), signed)
        } else {
            (Some(socket), None, signed)
        };

        shutdown.run(&clone).await;
        shutdown.run(&client).await;
        assert!(!client.is_active());

        if let Some(stream) = &mut held {
            assert_eq!(stream.read(&mut [0]).await.unwrap(), 0);
        }
        drop(active);
        assert_no_connection(
            &listener,
            address,
            elapse_until(time::Instant::now() + Duration::from_secs(7)),
        )
        .await;
        assert!(events.try_recv().is_err());

        if matches!(shutdown, Shutdown::Dispose) {
            assert_no_connection(&listener, address, async {
                assert!(clone.connect().await.is_err());
                assert!(clone.subscribe(book()).is_err());
            })
            .await;
        } else {
            lower_bound = later_signing_time(&signed).await;
            let explicit_peer = async {
                let (stream, _) = listener.accept().await.unwrap();
                let (mut socket, _) =
                    accept_signed_upgrade(stream, true, lower_bound, Some(&signed)).await;

                if matches!(shutdown, Shutdown::Stop) {
                    expect_command(&mut socket, "book_subscribe").await;
                    send_frame(&mut socket, "book_subscribed").await;
                }
                socket
            };
            let (result, mut socket) = tokio::join!(clone.connect(), explicit_peer);
            result.unwrap();

            if matches!(shutdown, Shutdown::Stop) {
                expect_subscribed(&mut events, 1, 11).await;
            }
            assert_eq!(
                event(&mut events).await,
                KalshiWsEvent::Ready { generation: 1 }
            );
            assert!(
                time::timeout(Duration::from_millis(50), socket.next())
                    .await
                    .is_err()
            );
            assert!(events.try_recv().is_err());
            client.stop().await.unwrap();
        }
    })
    .await
    .unwrap();
}
