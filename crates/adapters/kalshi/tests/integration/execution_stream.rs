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

use std::{
    cell::{Cell, RefCell},
    collections::{BTreeMap, HashMap},
    future::Future,
    rc::Rc,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    task::Poll,
    time::Duration,
};

use futures_util::{FutureExt, SinkExt, StreamExt};
use nautilus_common::{
    actor::{DataActor, DataActorNative},
    cache::{Cache, external_netting_position_id},
    clients::{DataClient, ExecutionClient},
    clock::{Clock, VirtualClock},
    enums::Environment,
    factories::{ClientConfig, ExecutionClientFactory},
    live::runner::{replace_data_event_sender, replace_exec_event_sender, set_exec_event_sender},
    messages::{
        DataEvent, ExecutionEvent,
        data::{SubscribeBookDeltas, SubscribeQuotes},
        execution::{
            BatchCancelOrders, CancelAllOrders, CancelOrder, ExecutionReport, GenerateFillReports,
            GenerateOrderStatusReport, GenerateOrderStatusReports, GeneratePositionStatusReports,
            ModifyOrder, QueryAccount, QueryOrder, SubmitOrder, TradingCommand,
        },
    },
    msgbus::{
        self, TypedIntoHandler, publish_instrument,
        stubs::get_any_saving_handler,
        switchboard::{MessagingSwitchboard, get_instrument_topic},
    },
    testing::wait_until_async,
};
use nautilus_core::{UUID4, UnixNanos, time::get_atomic_clock_realtime};
use nautilus_execution::engine::ExecutionEngine;
use nautilus_kalshi::{
    common::{
        consts::{KALSHI_CLIENT_ID, KALSHI_VENUE, WS_PING_INTERVAL},
        enums::KalshiEnvironment,
        parse::parse_instrument_id,
    },
    config::{KalshiDataClientConfig, KalshiExecutionClientConfig},
    data::KalshiDataClient,
    execution::KalshiExecutionClient,
    factories::KalshiExecutionClientFactory,
    http::{
        client::KalshiHttpClient,
        models::{Event, Field, Market},
        parse::parse_instrument,
    },
};
use nautilus_live::{
    ExecutionClientCore,
    book::conformance::BookStreamChecker,
    builder::LiveNodeBuilder,
    config::{LiveExecutionEngineConfig, LiveNodeConfig},
    execution::{
        manager::{ExecutionManager, ExecutionManagerConfig},
        submission::SubmissionRecoveryPolicy,
    },
    node::{NodeRunMode, NodeState},
    runner::AsyncRunner,
    testing::ExecutionHarness,
};
use nautilus_model::{
    accounts::AccountAny,
    data::{Data, InstrumentClose},
    enums::{
        AccountType, BookType, ContingencyType, InstrumentCloseType, LiquiditySide, OmsType,
        OrderSide, OrderStatus, OrderType, PositionSide, TimeInForce,
    },
    events::{
        AccountState, OrderAccepted, OrderEventAny, OrderFilled, OrderPendingCancel,
        OrderPendingUpdate, OrderRejected, OrderSubmitted,
    },
    identifiers::{
        AccountId, ClientOrderId, InstrumentId, PositionId, StrategyId, TradeId, VenueOrderId,
    },
    instruments::{BinaryOption, Instrument, InstrumentAny},
    orders::{Order, OrderAny, builder::OrderTestBuilder},
    position::Position,
    reports::PositionStatusReport,
    types::{AccountBalance, Currency, Money, Price, Quantity},
};
use nautilus_trading::{
    nautilus_strategy,
    strategy::{StrategyConfig, StrategyCore},
};
use rstest::rstest;
use rust_decimal::Decimal;
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio_tungstenite::{accept_async, tungstenite::Message};

use super::{http_request::read_headers, keys};

/// One `LiveNode` per process. The startup proof and the submit test share this lock.
/// Design:102, root 8.
static LIVE_NODE: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

struct Peer {
    config: KalshiExecutionClientConfig,
    balance: Arc<Mutex<Value>>,
    orders: Arc<Mutex<Value>>,
    order_lookup: Arc<Mutex<Option<Value>>>,
    orders_archive: Arc<Mutex<Option<Value>>>,
    fills: Arc<Mutex<Value>>,
    positions: Arc<Mutex<Value>>,
    positions_settled: Arc<Mutex<Value>>,
    subscriptions: Arc<Mutex<Vec<String>>>,
    subscription_payloads: Arc<Mutex<Vec<Value>>>,
    scoped_positions: Arc<ScopedPositionPeer>,
    notification: Arc<Mutex<Option<Value>>>,
    notification_ready: Arc<tokio::sync::Notify>,
    balance_reads: Arc<AtomicUsize>,
    balance_gate: Arc<tokio::sync::Semaphore>,
    cutoff_gate: Arc<tokio::sync::Semaphore>,
    cutoff_read: Arc<tokio::sync::Notify>,
    cutoff_reads: Arc<AtomicUsize>,
    history_position_reads: Arc<AtomicUsize>,
    balance_read: Arc<tokio::sync::Notify>,
    position_read: Arc<tokio::sync::Notify>,
    position_response_gate: Arc<Mutex<Option<ResponseGate>>>,
    sessions: Arc<AtomicUsize>,
    submissions: Arc<SubmissionPeer>,
    changes: Arc<MutationPeer>,
    batches: Arc<BatchPeer>,
    limits: Arc<Mutex<Value>>,
    costs: Arc<Mutex<Value>>,
    market: Arc<Mutex<Value>>,
    market_overrides: Arc<Mutex<HashMap<String, Value>>>,
    market_gate: Arc<tokio::sync::Semaphore>,
    market_response_gates: Arc<Mutex<HashMap<String, ResponseGate>>>,
    market_read: Arc<tokio::sync::Notify>,
    limits_gate: Arc<tokio::sync::Semaphore>,
    limits_read: Arc<tokio::sync::Notify>,
    http: tokio::task::JoinHandle<()>,
    websocket: tokio::task::JoinHandle<()>,
}

#[derive(Default)]
struct ScopedPositionPeer {
    enabled: std::sync::atomic::AtomicBool,
    targets: Mutex<Vec<String>>,
    request_lines: Mutex<Vec<String>>,
    pages: Mutex<HashMap<String, Value>>,
    missing_markets: Mutex<Vec<String>>,
    event_overrides: Mutex<HashMap<String, Value>>,
    series_overrides: Mutex<HashMap<String, Value>>,
    fail_bulk: std::sync::atomic::AtomicBool,
    notice_sent: tokio::sync::Notify,
    startup_notice_channel: Mutex<Option<&'static str>>,
    balance_trace: Mutex<Option<tokio::sync::oneshot::Sender<StartupWireTrace>>>,
    heartbeat_enabled: std::sync::atomic::AtomicBool,
    heartbeat_pongs: AtomicUsize,
}

struct StartupWireTrace {
    requests: Vec<String>,
    balances: usize,
}

struct ResponseGate {
    requested: tokio::sync::oneshot::Sender<()>,
    respond: tokio::sync::oneshot::Receiver<()>,
}

impl Peer {
    async fn scoped(fail: Option<&'static str>) -> Self {
        let peer = Self::new(fail).await;
        peer.scoped_positions.enabled.store(true, Ordering::SeqCst);
        peer
    }

    async fn new(fail: Option<&'static str>) -> Self {
        Self::with_timeout(fail, 2).await
    }

    fn park_next_position_response(
        &self,
    ) -> (
        tokio::sync::oneshot::Receiver<()>,
        tokio::sync::oneshot::Sender<()>,
    ) {
        let (requested, request) = tokio::sync::oneshot::channel();
        let (release, respond) = tokio::sync::oneshot::channel();
        let mut gate = self.position_response_gate.lock().unwrap();
        assert!(gate.replace(ResponseGate { requested, respond }).is_none());
        (request, release)
    }

    fn park_next_market_response(
        &self,
        ticker: &str,
    ) -> (
        tokio::sync::oneshot::Receiver<()>,
        tokio::sync::oneshot::Sender<()>,
    ) {
        let (requested, request) = tokio::sync::oneshot::channel();
        let (release, respond) = tokio::sync::oneshot::channel();
        assert!(
            self.market_response_gates
                .lock()
                .unwrap()
                .insert(ticker.to_owned(), ResponseGate { requested, respond })
                .is_none()
        );
        (request, release)
    }

    async fn with_timeout(fail: Option<&'static str>, http_timeout_secs: u64) -> Self {
        Self::with_scope(fail, http_timeout_secs, 0).await
    }

    async fn with_scope(
        fail: Option<&'static str>,
        http_timeout_secs: u64,
        subaccount: u32,
    ) -> Self {
        let http_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let websocket_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();

        let config = KalshiExecutionClientConfig {
            api_key_id: Some("private-test-key".into()),
            private_key: Some(keys::rsa_pkcs8().into()),
            base_url_http: Some(format!("http://{}", http_listener.local_addr().unwrap()).into()),
            base_url_ws: Some(
                format!("ws://{}/ws", websocket_listener.local_addr().unwrap()).into(),
            ),
            ws_timeout_secs: 6,
            http_timeout_secs,
            exchange_index: 3,
            subaccount,
            ..Default::default()
        };

        let mut f: Value =
            serde_json::from_str(include_str!("../../test_data/rest_responses.json")).unwrap();
        f["order"]["order"]["subaccount_number"] = subaccount.into();
        let mut initial = f["balance"].clone();
        initial["balance_dollars"] = "1.0001".into();
        initial["updated_ts"] = 1_792_800_000.into();
        let balance = Arc::new(Mutex::new(initial));
        let current = Arc::clone(&balance);
        let history_position_reads = Arc::new(AtomicUsize::new(0));
        let history_positions = Arc::clone(&history_position_reads);
        let balance_reads = Arc::new(AtomicUsize::new(0));
        let reads = Arc::clone(&balance_reads);

        let balance_gate = Arc::new(tokio::sync::Semaphore::new(
            tokio::sync::Semaphore::MAX_PERMITS,
        ));

        let cutoff_gate = Arc::new(tokio::sync::Semaphore::new(
            tokio::sync::Semaphore::MAX_PERMITS,
        ));

        let response_gates = HashMap::from([
            ("/portfolio/balance", Arc::clone(&balance_gate)),
            ("/historical/cutoff", Arc::clone(&cutoff_gate)),
        ]);
        let cutoff_read = Arc::new(tokio::sync::Notify::new());
        let read_cutoff = Arc::clone(&cutoff_read);
        let cutoff_reads = Arc::new(AtomicUsize::new(0));
        let cutoff_reads_http = Arc::clone(&cutoff_reads);
        let balance_read = Arc::new(tokio::sync::Notify::new());
        let read = Arc::clone(&balance_read);
        let position_read = Arc::new(tokio::sync::Notify::new());
        let read_position = Arc::clone(&position_read);
        let position_response_gate = Arc::new(Mutex::new(None::<ResponseGate>));
        let position_gate_http = Arc::clone(&position_response_gate);
        let orders = Arc::new(Mutex::new(f["empty_orders"].clone()));
        let orders_http = Arc::clone(&orders);
        let order_lookup = Arc::new(Mutex::new(None::<Value>));
        let lookup_http = Arc::clone(&order_lookup);
        let orders_archive = Arc::new(Mutex::new(None::<Value>));
        let archive_http = Arc::clone(&orders_archive);
        let fills = Arc::new(Mutex::new(f["empty_fills"].clone()));
        let fills_http = Arc::clone(&fills);
        let positions = Arc::new(Mutex::new(f["empty_positions"].clone()));
        let positions_http = Arc::clone(&positions);
        let positions_settled = Arc::new(Mutex::new(f["empty_positions"].clone()));
        let positions_settled_http = Arc::clone(&positions_settled);
        let mut definitions: Value =
            serde_json::from_str(include_str!("../../test_data/instruments.json")).unwrap();
        definitions["definitions"]["live"]["event"]["exchange_index"] = 3.into();
        definitions["definitions"]["live"]["market"]["exchange_index"] = 3.into();
        definitions["series"]["series"]["exchange_index"] = 3.into();

        let submissions = Arc::new(SubmissionPeer {
            writes: Mutex::new(Vec::new()),
            written: tokio::sync::Notify::new(),
            outcome: Mutex::new(String::from("resting")),
            ack_gate: Arc::new(tokio::sync::Semaphore::new(0)),
            body_gate: Arc::new(tokio::sync::Semaphore::new(0)),
        });

        let changes = Arc::new(MutationPeer {
            writes: Mutex::new(Vec::new()),
            mode: Mutex::new("success".into()),
            written: tokio::sync::Notify::new(),
            ack_gate: Arc::new(tokio::sync::Semaphore::new(0)),
            response_status: Mutex::new(None),
        });

        let batches = Arc::new(BatchPeer {
            writes: Mutex::new(Vec::new()),
            mode: Mutex::new("success".into()),
            written: tokio::sync::Notify::new(),
            ack_gate: Arc::new(tokio::sync::Semaphore::new(0)),
            body_gate: Arc::new(tokio::sync::Semaphore::new(0)),
        });

        let batches_http = Arc::clone(&batches);
        let limits = Arc::new(Mutex::new(f["limits"].clone()));
        let costs = Arc::new(Mutex::new(f["costs"].clone()));
        let limits_http = Arc::clone(&limits);
        let costs_http = Arc::clone(&costs);
        let changes_http = Arc::clone(&changes);
        let submissions_http = Arc::clone(&submissions);

        let market = Arc::new(Mutex::new(
            definitions["definitions"]["live"]["market"].clone(),
        ));

        let market_http = Arc::clone(&market);
        let market_overrides = Arc::new(Mutex::new(HashMap::<String, Value>::new()));
        let overrides_http = Arc::clone(&market_overrides);

        let market_gate = Arc::new(tokio::sync::Semaphore::new(1));
        let gate_http = Arc::clone(&market_gate);
        let market_response_gates = Arc::new(Mutex::new(HashMap::<String, ResponseGate>::new()));
        let market_gates_http = Arc::clone(&market_response_gates);
        let market_read = Arc::new(tokio::sync::Notify::new());
        let read_market = Arc::clone(&market_read);
        let limits_gate = Arc::new(tokio::sync::Semaphore::new(1));
        let limits_read = Arc::new(tokio::sync::Notify::new());
        let gate_limits = Arc::clone(&limits_gate);
        let read_limits = Arc::clone(&limits_read);

        let scoped_positions = Arc::new(ScopedPositionPeer::default());
        let scope_http = Arc::clone(&scoped_positions);
        let http = tokio::spawn(async move {
            loop {
                let (mut stream, _) = http_listener.accept().await.unwrap();
                if stream.peek(&mut [0_u8]).await.unwrap() == 0 {
                    continue;
                }

                let headers = read_headers(&mut stream).await;
                let request_line = headers.lines().next().unwrap();
                let target = request_line.split_whitespace().nth(1).unwrap();
                let path = target.split('?').next().unwrap();
                scope_http.targets.lock().unwrap().push(target.to_string());
                scope_http
                    .request_lines
                    .lock()
                    .unwrap()
                    .push(request_line.to_owned());
                let scoped = scope_http.enabled.load(Ordering::SeqCst);
                let missing_market = scoped
                    && path
                        .strip_prefix("/markets/")
                        .or_else(|| path.strip_prefix("/historical/markets/"))
                        .is_some_and(|ticker| {
                            scope_http
                                .missing_markets
                                .lock()
                                .unwrap()
                                .iter()
                                .any(|id| id == ticker)
                        });

                if path == "/portfolio/events/orders/batched" {
                    batches_http
                        .respond(stream, &headers, &f, &orders_http, subaccount)
                        .await;
                    continue;
                }

                if path.starts_with("/portfolio/events/orders/") {
                    changes_http.respond(stream, &headers, &orders_http).await;
                    continue;
                }

                if path == "/portfolio/events/orders" {
                    submissions_http
                        .respond(stream, &headers, &f, &orders_http)
                        .await;
                    continue;
                }

                if matches!(
                    path,
                    "/portfolio/balance"
                        | "/portfolio/orders"
                        | "/portfolio/fills"
                        | "/portfolio/positions"
                ) {
                    assert!(
                        target.contains("exchange_index=3"),
                        "unscoped request {target}"
                    );
                    assert!(
                        target.contains(&format!("subaccount={subaccount}")),
                        "unscoped request {target}"
                    );
                }

                if path == "/portfolio/positions" && !target.contains("settlement_status=settled") {
                    let gate = position_gate_http.lock().unwrap().take();
                    let parked = gate.is_some();
                    let cursor = query_value(target, "cursor").unwrap_or_default().to_owned();
                    let ticker = query_value(target, "ticker").map(str::to_owned);
                    let fail_position = fail == Some(path);
                    let scope = Arc::clone(&scope_http);
                    let current = Arc::clone(&positions_http);
                    let read = Arc::clone(&read_position);
                    let respond = async move {
                        if let Some(ResponseGate { requested, respond }) = gate {
                            let _ = requested.send(());
                            if respond.await.is_err() {
                                return;
                            }
                        }
                        let mut positions = scope
                            .pages
                            .lock()
                            .unwrap()
                            .get(&cursor)
                            .cloned()
                            .unwrap_or_else(|| current.lock().unwrap().clone());
                        let status = if fail_position
                            || (ticker.is_none() && scope.fail_bulk.load(Ordering::SeqCst))
                        {
                            403
                        } else {
                            200
                        };
                        if scoped && let Some(ticker) = &ticker {
                            positions["market_positions"]
                                .as_array_mut()
                                .unwrap()
                                .retain(|row| row["ticker"] == ticker.as_str());
                        }
                        read.notify_one();
                        let response = peer_response(status, positions);
                        let _ = stream.write_all(response.as_bytes()).await;
                    };
                    if parked {
                        tokio::spawn(respond);
                    } else {
                        respond.await;
                    }
                    continue;
                }

                let mut missing_order = false;
                let body = match path {
                    "/account/limits" => limits_http.lock().unwrap().clone(),
                    "/account/endpoint_costs" => costs_http.lock().unwrap().clone(),
                    "/portfolio/balance" => {
                        let balance = current.lock().unwrap().clone();
                        let count = reads.fetch_add(1, Ordering::SeqCst) + 1;
                        if let Some(capture) = scope_http.balance_trace.lock().unwrap().take() {
                            let trace = StartupWireTrace {
                                requests: scope_http.request_lines.lock().unwrap().clone(),
                                balances: count,
                            };
                            let _ = capture.send(trace);
                        }
                        read.notify_one();
                        balance
                    }
                    "/historical/cutoff" => f["cutoff"].clone(),
                    "/portfolio/orders" => orders_http.lock().unwrap().clone(),
                    "/historical/orders" => archive_http
                        .lock()
                        .unwrap()
                        .clone()
                        .unwrap_or_else(|| orders_http.lock().unwrap().clone()),
                    _ if path.starts_with("/portfolio/orders/") => {
                        let order = lookup_http
                            .lock()
                            .unwrap()
                            .clone()
                            .expect("unexpected order lookup");
                        missing_order = order.is_string();
                        assert_eq!(
                            path.strip_prefix("/portfolio/orders/").unwrap(),
                            if missing_order {
                                order.as_str()
                            } else {
                                order["order_id"].as_str()
                            }
                            .unwrap()
                        );
                        json!({"order": order})
                    }
                    "/portfolio/fills" | "/historical/fills" => fills_http.lock().unwrap().clone(),
                    "/portfolio/positions" => positions_settled_http.lock().unwrap().clone(),
                    "/historical/positions" => {
                        history_positions.fetch_add(1, Ordering::SeqCst);
                        f["empty_positions"].clone()
                    }
                    _ if path.starts_with("/events/") => {
                        let ticker = path.strip_prefix("/events/").unwrap();
                        let events = scope_http.event_overrides.lock().unwrap();
                        let event = events
                            .get(ticker)
                            .unwrap_or(&definitions["definitions"]["live"]["event"]);
                        json!({"event": event, "markets": []})
                    }
                    _ if missing_market => Value::Null,
                    _ if path.starts_with("/series/") => {
                        let ticker = path.strip_prefix("/series/").unwrap();
                        match scope_http.series_overrides.lock().unwrap().get(ticker) {
                            Some(series) => json!({"series": series}),
                            None => definitions["series"].clone(),
                        }
                    }
                    _ if path.starts_with("/markets/") => {
                        let ticker = path.strip_prefix("/markets/").unwrap();
                        let market = overrides_http
                            .lock()
                            .unwrap()
                            .get(ticker)
                            .cloned()
                            .unwrap_or_else(|| market_http.lock().unwrap().clone());
                        json!({"market": market})
                    }
                    _ => panic!("unexpected request {target}"),
                };

                let status = if fail == Some(path)
                    || (path == "/portfolio/positions"
                        && query_value(target, "ticker").is_none()
                        && scope_http.fail_bulk.load(Ordering::SeqCst))
                {
                    403
                } else if missing_market || missing_order {
                    404
                } else {
                    200
                };
                let response = peer_response(status, body);

                if let Some(ResponseGate { requested, respond }) = path
                    .strip_prefix("/markets/")
                    .and_then(|ticker| market_gates_http.lock().unwrap().remove(ticker))
                {
                    tokio::spawn(async move {
                        requested.send(()).unwrap();
                        if respond.await.is_ok() {
                            let _ = stream.write_all(response.as_bytes()).await;
                        }
                    });
                    continue;
                }

                if let Some(gate) = response_gates.get(path) {
                    let gate = Arc::clone(gate);
                    let read_cutoff = (path == "/historical/cutoff")
                        .then(|| (Arc::clone(&read_cutoff), Arc::clone(&cutoff_reads_http)));

                    tokio::spawn(async move {
                        // Signal from the task that acquires the gate on the test runtime.
                        // Count the arrival before notifying: notify_waiters keeps no permit.
                        if let Some((read_cutoff, cutoff_reads)) = read_cutoff {
                            cutoff_reads.fetch_add(1, Ordering::SeqCst);
                            read_cutoff.notify_waiters();
                        }

                        gate.acquire_owned().await.unwrap().forget();
                        let _ = stream.write_all(response.as_bytes()).await;
                    });

                    continue;
                }

                if path.starts_with("/markets/") || path == "/account/limits" {
                    let (gate, read) = if path == "/account/limits" {
                        (Arc::clone(&gate_limits), Arc::clone(&read_limits))
                    } else {
                        (Arc::clone(&gate_http), Arc::clone(&read_market))
                    };

                    tokio::spawn(async move {
                        read.notify_one();
                        let _permit = gate.acquire_owned().await.unwrap();
                        let _ = stream.write_all(response.as_bytes()).await;
                    });

                    continue;
                }

                stream.write_all(response.as_bytes()).await.unwrap();
                stream.flush().await.unwrap();
            }
        });

        let subscriptions = Arc::new(Mutex::new(Vec::new()));
        let channels = Arc::clone(&subscriptions);
        let subscription_payloads = Arc::new(Mutex::new(Vec::new()));
        let sessions = Arc::new(AtomicUsize::new(0));
        let active = Arc::clone(&sessions);

        let notification = Arc::new(Mutex::new(None::<Value>));
        let pending = Arc::clone(&notification);
        let notification_ready = Arc::new(tokio::sync::Notify::new());

        let websocket = tokio::spawn(Self::run_websocket(
            websocket_listener,
            channels,
            Arc::clone(&subscription_payloads),
            active,
            pending,
            Arc::clone(&notification_ready),
            Arc::clone(&scoped_positions),
        ));

        Self {
            config,
            balance,
            orders,
            order_lookup,
            orders_archive,
            fills,
            positions,
            positions_settled,
            subscriptions,
            subscription_payloads,
            scoped_positions,
            notification,
            notification_ready,
            balance_reads,
            balance_gate,
            cutoff_gate,
            cutoff_read,
            cutoff_reads,
            history_position_reads,
            balance_read,
            position_read,
            position_response_gate,
            sessions,
            submissions,
            changes,
            batches,
            limits,
            costs,
            market,
            market_overrides,
            market_gate,
            market_response_gates,
            market_read,
            limits_gate,
            limits_read,
            http,
            websocket,
        }
    }

    async fn run_websocket(
        websocket_listener: tokio::net::TcpListener,
        channels: Arc<Mutex<Vec<String>>>,
        payloads: Arc<Mutex<Vec<Value>>>,
        active: Arc<AtomicUsize>,
        pending: Arc<Mutex<Option<Value>>>,
        notification_ready: Arc<tokio::sync::Notify>,
        scoped_positions: Arc<ScopedPositionPeer>,
    ) {
        loop {
            let (stream, _) = websocket_listener.accept().await.unwrap();
            active.fetch_add(1, Ordering::SeqCst);
            let mut ws_client = accept_async(stream).await.unwrap();
            let mut sid = 0;
            let mut private_sids = std::collections::HashMap::new();
            let mut startup_notice_channel = scoped_positions
                .startup_notice_channel
                .lock()
                .unwrap()
                .take();
            let mut deferred_acks = Vec::new();
            let heartbeat_enabled = scoped_positions.heartbeat_enabled.load(Ordering::SeqCst);
            let mut heartbeat = tokio::time::interval_at(
                tokio::time::Instant::now() + WS_PING_INTERVAL,
                WS_PING_INTERVAL,
            );

            loop {
                let notice = tokio::select! {
                    frame = ws_client.next() => {
                let Some(frame) = frame else { break; };
                let text = match frame.unwrap() {
                    Message::Text(text) => text,
                    Message::Close(_) => {
                        let _ = ws_client.close(None).await;
                        break;
                    }
                    Message::Pong(payload) if heartbeat_enabled && payload.as_ref() == b"heartbeat" => {
                        scoped_positions.heartbeat_pongs.fetch_add(1, Ordering::SeqCst);
                        continue;
                    }
                    _ => continue,
                };

                let value: Value = serde_json::from_str(&text).unwrap();
                if value["cmd"] != "subscribe" {
                    continue;
                }

                let channel = value["params"]["channels"][0].as_str().unwrap().to_string();
                channels.lock().unwrap().push(channel.clone());
                payloads.lock().unwrap().push(value["params"].clone());
                sid += 1;
                let ack = Message::text(json!({"type":"subscribed","id":value["id"],"msg":{"channel":channel,"sid":sid}}).to_string());
                private_sids.insert(channel.clone(), sid);
                if let Some(notice_channel) = startup_notice_channel {
                    if channel != notice_channel {
                        deferred_acks.push(ack);
                        continue;
                    }
                    ws_client.send(ack).await.unwrap();
                    let mut notice = pending.lock().unwrap().take().expect("startup notice");
                    let notice_type = if notice_channel == "market_positions" {
                        "market_position"
                    } else {
                        notice_channel
                    };
                    assert_eq!(notice["type"], notice_type);
                    notice["sid"] = sid.into();
                    // Deliver the notice before the remaining acknowledgments can signal Ready
                    ws_client.send(Message::text(notice.to_string())).await.unwrap();
                    for ack in deferred_acks.drain(..) {
                        ws_client.send(ack).await.unwrap();
                    }
                    heartbeat.reset();
                    startup_notice_channel = None;
                    scoped_positions.notice_sent.notify_one();
                    continue;
                }
                ws_client.send(ack).await.unwrap();
                heartbeat.reset();

                if sid == 3 {
                    pending.lock().unwrap().take()
                } else {
                    None
                }
                    }
                    () = notification_ready.notified() => pending.lock().unwrap().take(),
                    _ = heartbeat.tick(), if heartbeat_enabled => {
                        ws_client.send(Message::Ping(b"heartbeat".to_vec().into())).await.unwrap();
                        continue;
                    }
                };

                if let Some(mut notice) = notice {
                    if notice["type"] == "disconnect" {
                        ws_client.close(None).await.unwrap();
                        break;
                    }

                    let channel = match notice["type"].as_str().unwrap() {
                        "market_position" => "market_positions",
                        "user_order" => "user_orders",
                        _ => "fill",
                    };

                    notice["sid"] = private_sids[channel].into();
                    ws_client
                        .send(Message::text(notice.to_string()))
                        .await
                        .unwrap();
                    heartbeat.reset();
                    scoped_positions.notice_sent.notify_one();
                }
            }

            active.fetch_sub(1, Ordering::SeqCst);
        }
    }
}

fn peer_response(status: u16, body: Value) -> String {
    let body = body.to_string();
    format!(
        "HTTP/1.1 {status} Response\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )
}

fn query_value<'a>(target: &'a str, name: &str) -> Option<&'a str> {
    target.split_once('?')?.1.split('&').find_map(|entry| {
        let (key, value) = entry.split_once('=')?;
        (key == name).then_some(value)
    })
}

impl Drop for Peer {
    fn drop(&mut self) {
        self.http.abort();
        self.websocket.abort();
    }
}

fn client(
    peer: &Peer,
) -> (
    KalshiExecutionClient,
    Rc<RefCell<Cache>>,
    tokio::sync::mpsc::UnboundedReceiver<ExecutionEvent>,
) {
    let (sender, output) = tokio::sync::mpsc::unbounded_channel();
    set_exec_event_sender(sender);
    let cache = Rc::new(RefCell::new(Cache::default()));

    let core = ExecutionClientCore::new(
        "TEST-001".into(),
        "KALSHI".into(),
        *KALSHI_VENUE,
        OmsType::Netting,
        peer.config.account_id,
        AccountType::Cash,
        Some(Currency::USD()),
        Rc::clone(&cache),
    );

    let mut client =
        KalshiExecutionClient::new(core, peer.config.clone(), Rc::clone(&cache).into()).unwrap();
    client.start().unwrap();
    (client, cache, output)
}

fn account(event: ExecutionEvent, cache: &Rc<RefCell<Cache>>) -> AccountState {
    let ExecutionEvent::Account(state) = event else {
        panic!("expected account state");
    };

    cache
        .borrow_mut()
        .add_account(AccountAny::from(state.clone()))
        .unwrap();
    // `Portfolio::update_account` writes Cache, then publishes `events.account.<account_id>`.
    // The execution client's `msgbus::subscribe_account_state` handler latches that mark.
    nautilus_common::msgbus::publish_account_state(
        format!("events.account.{}", state.account_id).into(),
        &state,
    );
    state
}

fn account_or_recovered_order(
    event: ExecutionEvent,
    cache: &Rc<RefCell<Cache>>,
) -> Option<AccountState> {
    match event {
        ExecutionEvent::Account(_) => Some(account(event, cache)),
        ExecutionEvent::Report(ExecutionReport::OrderWithFills(_, _)) => None,
        event => panic!("unexpected recovery event {event:?}"),
    }
}

#[tokio::test]
async fn bootstrap_accepts_advancing_timestamps_and_marks_and_reconnect_uses_a_new_session() {
    tokio::time::timeout(Duration::from_secs(75), async {
        let peer = Peer::new(None).await;
        let (_harness, mut client, mut output, _data) =
            bootstrap_consumer(&peer, &bootstrap_instrument(), false);
        client.start().unwrap();
        let mut prior: Option<AccountState> = None;

        for generation in 0..2 {
            if generation == 1 {
                advance_balance_interval().await;
                peer.balance.lock().unwrap()["updated_ts"] = 1_792_800_001.into();
            }
            {
                let connect = client.connect();
                tokio::pin!(connect);
                let event = tokio::select! {
                    biased;
                    result = &mut connect => panic!("connect returned before account observation: {result:?}"),
                    event = output.recv() => event.unwrap(),
                };
                std::future::poll_fn(|cx| {
                    assert!(connect.as_mut().poll(cx).is_pending());
                    Poll::Ready(())
                }).await;

                let ExecutionEvent::Account(state) = event else {
                    panic!("expected opening Cash");
                };
                let session = state.info.as_ref().unwrap()["kalshi_session"].clone();
                if let Some(prior) = &prior {
                    assert_ne!(prior.event_id, state.event_id);
                    assert_ne!(prior.info.as_ref().unwrap()["kalshi_session"], session);
                    AsyncRunner::handle_exec_event(ExecutionEvent::Account(prior.clone()));
                    std::future::poll_fn(|cx| {
                        assert!(connect.as_mut().poll(cx).is_pending());
                        Poll::Ready(())
                    }).await;
                }
                AsyncRunner::handle_exec_event(ExecutionEvent::Account(state.clone()));
                prior = Some(state.clone());
                connect.await.unwrap();
                assert_eq!(state.balances.len(), 1);
                let balance = state.balances[0];
                assert_eq!(balance.total.as_decimal(), "1.0001".parse().unwrap());
                assert_eq!(balance.locked.as_decimal(), "0".parse().unwrap());
                assert_eq!(balance.free.as_decimal(), "1.0001".parse().unwrap());
                assert_eq!(balance.currency, Currency::USD());
                let timestamp = peer.balance.lock().unwrap()["updated_ts"].as_u64().unwrap();
                assert_eq!(state.ts_event, UnixNanos::from(timestamp * 1_000_000_000));
            }

            assert!(client.is_connected());
            client.disconnect().await.unwrap();
            assert!(!client.is_connected());
            let requests = peer.cutoff_reads.load(Ordering::SeqCst);
            AsyncRunner::handle_exec_event(ExecutionEvent::Account(prior.clone().unwrap()));
            assert!(!client.is_connected());
            assert_eq!(peer.cutoff_reads.load(Ordering::SeqCst), requests);
        }

        assert_eq!(*peer.subscriptions.lock().unwrap(), vec!["fill", "market_positions", "user_orders", "fill", "market_positions", "user_orders"]);
        wait_until_async(
            || async { peer.sessions.load(Ordering::SeqCst) == 0 },
            Duration::from_secs(10),
        )
        .await;

        client.dispose().unwrap();
        assert!(client.connect().await.unwrap_err().to_string().contains("disposed"));
    }).await.unwrap();
}

#[rstest]
#[case::valid_definition(false)]
#[case::invalid_shard(true)]
#[tokio::test]
async fn position_report_uses_definition_published_while_rest_lookup_is_pending(
    #[case] invalid_shard: bool,
) {
    tokio::time::timeout(Duration::from_secs(5), async {
        let peer = Peer::new(None).await;
        let (client, _, _) = client(&peer);
        let mut instrument = bootstrap_instrument();

        if invalid_shard {
            peer.market.lock().unwrap()["exchange_index"] = 4.into();
        }

        let fixtures: Value =
            serde_json::from_str(include_str!("../../test_data/rest_responses.json")).unwrap();
        let mut position = fixtures["positions"]["market_positions"][0].clone();
        position["ticker"] = instrument.id.symbol.as_str().into();
        position["position_fp"] = "1.25".into();
        position["exchange_index"] = 3.into();
        *peer.positions.lock().unwrap() =
            json!({"market_positions": [position], "event_positions": [], "cursor": ""});

        let command = GeneratePositionStatusReports::new(
            UUID4::new(),
            UnixNanos::from(1),
            Some(instrument.id),
            None,
            None,
            None,
            None,
        );

        let market = peer.market_gate.acquire().await.unwrap();
        let reports = client.generate_position_status_reports(&command);
        tokio::pin!(reports);
        tokio::select! {
            result = &mut reports => panic!("report completed before its market lookup: {result:?}"),
            () = peer.market_read.notified() => {},
        }

        instrument.ts_init = get_atomic_clock_realtime().get_time_ns();
        instrument.size_precision += 1;
        instrument.size_increment = Quantity::from("0.001");
        let id = instrument.id;
        let precision = instrument.size_precision;
        publish_instrument(
            get_instrument_topic(id),
            &InstrumentAny::BinaryOption(instrument),
        );
        drop(market);

        let reports = reports.await.unwrap();
        assert_eq!(reports.len(), 1);
        assert_eq!(reports[0].instrument_id, id);
        assert_eq!(reports[0].position_side, PositionSide::Long);
        assert_eq!(reports[0].quantity, Quantity::from("1.250"));
        assert_eq!(reports[0].quantity.precision, precision);
    })
    .await
    .unwrap();
}

#[rstest]
#[case::valid_definition(false)]
#[case::invalid_shard(true)]
#[tokio::test]
async fn private_recovery_uses_definition_published_while_rest_lookup_is_pending(
    #[case] invalid_shard: bool,
) {
    tokio::time::timeout(Duration::from_secs(5), async {
        let peer = Peer::new(None).await;
        let (mut client, cache, mut output) = client(&peer);
        let mut definition = bootstrap_instrument();

        if invalid_shard {
            peer.market.lock().unwrap()["exchange_index"] = 4.into();
        }

        let fixtures: Value =
            serde_json::from_str(include_str!("../../test_data/rest_responses.json")).unwrap();
        let mut position = fixtures["positions"]["market_positions"][0].clone();
        position["ticker"] = definition.id.symbol.as_str().into();
        position["position_fp"] = "0.00".into();
        position["exchange_index"] = 3.into();
        *peer.positions.lock().unwrap() =
            json!({"market_positions": [position], "event_positions": [], "cursor": ""});

        let market = peer.market_gate.acquire().await.unwrap();
        let connect = client.connect();
        tokio::pin!(connect);
        tokio::select! {
            result = &mut connect => panic!("connect completed before recovery's market lookup: {result:?}"),
            () = peer.market_read.notified() => {},
        }

        let id = definition.id;
        definition.ts_init = get_atomic_clock_realtime().get_time_ns();
        definition.size_precision = 3;
        definition.size_increment = Quantity::from("0.001");
        publish_instrument(get_instrument_topic(id), &definition.into());
        drop(market);

        let report = tokio::select! {
            result = &mut connect => panic!("connect completed before position recovery: {result:?}"),
            event = output.recv() => match event.unwrap() {
                ExecutionEvent::Report(ExecutionReport::Position(report)) => report,
                event => panic!("expected position report, was {event:?}"),
            },
        };
        let event = tokio::select! {
            result = &mut connect => panic!("connect completed before account observation: {result:?}"),
            event = output.recv() => event.unwrap(),
        };
        account(event, &cache);
        connect.await.unwrap();

        assert_eq!(report.instrument_id, id);
        assert_eq!(report.position_side, PositionSide::Flat);
        assert_eq!(report.quantity, Quantity::zero(3));
        assert_eq!(report.quantity.precision, 3);
    })
    .await
    .unwrap();
}

#[rstest]
#[case::aggregate("aggregate", false, "1.0001")]
#[case::cents("cents", false, "1.0001")]
#[case::dollars("dollars", false, "1.0002")]
#[case::stale_opening_position("stale_opening_position", false, "")]
#[case::warm_stale_opening_position("stale_opening_position", true, "")]
#[tokio::test]
async fn recovery_reports_scoped_cash_and_retries_stale_openings(
    #[case] changed: &str,
    #[case] warm: bool,
    #[case] reported: &str,
    #[values(0, 7)] subaccount: u32,
) {
    tokio::time::timeout(Duration::from_secs(8), async {
        let peer = Peer::with_scope(None, 2, subaccount).await;
        let (mut client, cache, mut output) = client(&peer);

        if warm {
            {
                let connect = client.connect();
                tokio::pin!(connect);
                let event = tokio::select! {
                    result = &mut connect => panic!("connect returned before account observation: {result:?}"),
                    event = output.recv() => event.unwrap(),
                };
                account(event, &cache);
                connect.await.unwrap();
            }

            client.disconnect().await.unwrap();

            while output.try_recv().is_ok() {}
        }

        let initial_reads = peer.balance_reads.load(Ordering::SeqCst);
        {
            let mut balance = peer.balance.lock().unwrap();
            balance["balance_breakdown"] = json!([{"exchange_index": 3, "balance": "987.6543"}]);
            match changed {
                "cents" => {
                    balance["balance"] = (balance["balance"].as_i64().unwrap() + 1).into();
                }
                "dollars" | "stale_opening_position" => balance["balance_dollars"] = "1.0002".into(),
                "aggregate" => {},
                _ => unreachable!(),
            }
        }
        if changed == "stale_opening_position" {
            let fixtures: Value = serde_json::from_str(
                include_str!("../../test_data/rest_responses.json"),
            ).unwrap();
            let mut position = fixtures["positions"]["market_positions"][0].clone();
            position["ticker"] = bootstrap_instrument().id.symbol.as_str().into();
            position["exchange_index"] = 3.into();
            position["position_fp"] = "0.75".into();
            *peer.positions.lock().unwrap() =
                json!({"market_positions":[position],"event_positions":[],"cursor":""});
            let error = client.connect().await.unwrap_err();
            assert_eq!(error.to_string(), STARTUP_POSITION_CONTEXT_REQUIRED);
            assert_eq!(peer.balance_reads.load(Ordering::SeqCst), initial_reads);
            assert!(output.try_recv().is_err());
        } else {
            let connect = client.connect();
            tokio::pin!(connect);
            let event = tokio::select! {
                result = &mut connect => panic!("connect returned before account observation: {result:?}"),
                event = output.recv() => event.unwrap(),
            };
            let state = account(event, &cache);
            connect.await.unwrap();
            let total = Money::from_decimal_exact(dec(reported), Currency::USD()).unwrap();
            assert_eq!(state.balances, vec![AccountBalance::new(total, Money::zero(Currency::USD()), total)]);
            assert_eq!(peer.balance_reads.load(Ordering::SeqCst), initial_reads + 1);
        }

        assert_eq!(client.is_connected(), changed != "stale_opening_position");
        client.disconnect().await.unwrap();
    })
    .await
    .unwrap();
}

#[rstest]
#[case::funded("3.0001", "2.1002", "0.8999", "1.7999", false)]
#[case::insufficient("2.0000", "2.0000", "0", "0.7998", false)]
#[case::inconsistent_prices("3.0001", "2.1002", "0.8999", "1.7999", true)]
#[tokio::test]
async fn external_resting_orders_reserve_both_sides_without_command_metadata(
    #[case] total: &str,
    #[case] locked: &str,
    #[case] free: &str,
    #[case] free_bid_only: &str,
    #[case] inconsistent_prices: bool,
) {
    tokio::time::timeout(Duration::from_secs(160), async {
        let peer = Peer::new(None).await;
        peer.balance.lock().unwrap()["balance_dollars"] = total.into();
        let fixtures: Value = serde_json::from_str(include_str!("../../test_data/rest_responses.json")).unwrap();
        let definitions: Value = serde_json::from_str(include_str!("../../test_data/instruments.json")).unwrap();
        let mut bid = fixtures["order"]["order"].clone();
        bid["ticker"] = definitions["definitions"]["live"]["market"]["ticker"].clone();
        bid["client_order_id"] = "".into();
        bid["exchange_index"] = 3.into();
        bid["book_side"] = "bid".into();
        bid["outcome_side"] = "yes".into();
        bid["fill_count_fp"] = "0.00".into();
        bid["remaining_count_fp"] = "2.00".into();
        bid["initial_count_fp"] = "2.00".into();
        bid["yes_price_dollars"] = "0.6001".into();
        bid["no_price_dollars"] = "0.3999".into();
        let mut ask = bid.clone();
        ask["order_id"] = "external-ask".into();
        ask["book_side"] = "ask".into();
        ask["outcome_side"] = "no".into();
        ask["remaining_count_fp"] = "3.00".into();
        ask["initial_count_fp"] = "3.00".into();
        ask["yes_price_dollars"] = "0.7000".into();
        ask["no_price_dollars"] = if inconsistent_prices { "0.9000" } else { "0.3000" }.into();
        *peer.orders.lock().unwrap() = json!({"orders": [bid.clone(), ask], "cursor": ""});
        let (mut client, cache, mut output) = client(&peer);

        if inconsistent_prices {
            assert!(client.connect().await.is_err());
            assert!(!client.is_connected());
            assert!(output.try_recv().is_err());
            peer.orders.lock().unwrap()["orders"][1]["no_price_dollars"] = "0.3000".into();
        }

        for generation in 0..2 {
            if generation == 1 {
                advance_balance_interval().await;
            }
            {
                let connect = client.connect();
                tokio::pin!(connect);

                loop {
                    tokio::select! {
                        biased;
                        result = &mut connect => { result.unwrap(); break; }
                        event = output.recv() => {
                            let Some(state) = account_or_recovered_order(event.unwrap(), &cache) else { continue; };
                            assert_eq!(state.account_id, peer.config.account_id);
                            assert_eq!(state.balances.len(), 1);
                            assert_eq!(state.balances[0].total.as_decimal(), total.parse().unwrap());
                            assert_eq!(state.balances[0].locked.as_decimal(), locked.parse().unwrap());
                            assert_eq!(state.balances[0].free.as_decimal(), free.parse().unwrap());
                            assert_eq!(state.balances[0].currency, Currency::USD());
                        }
                    }
                }
            }

            assert!(client.is_connected());
            let before = client.get_account().unwrap().last_event().unwrap();
            let mass = client.generate_mass_status(Some(60)).await.unwrap().unwrap();
            let reports = client.generate_order_status_reports(&GenerateOrderStatusReports::new(
                UUID4::new(), UnixNanos::from(1), true, None, None, None, None, None,
            )).await.unwrap();
            assert!(!mass.reports_complete());
            assert!(mass.order_reports().is_empty());
            assert!(mass.fill_reports().is_empty());
            assert!(mass.position_reports().is_empty());
            assert!(reports.is_empty());
            assert_eq!(client.get_account().unwrap().last_event().unwrap(), before);
            // A recovery tick can enqueue a replacement balance and revoke ready until
            // this harness applies it. Poll until that observation restores the grant.
            // The drain stays in the closure: `wait_until_async` cannot borrow `output`.
            wait_until_async(
                || {
                    while let Ok(event) = output.try_recv() {
                        let Some(state) = account_or_recovered_order(event, &cache) else {
                            continue;
                        };
                        assert_eq!(state.balances, before.balances);
                        assert_eq!(state.info, before.info);
                    }
                    let connected = client.is_connected();
                    async move { connected }
                },
                Duration::from_secs(5),
            )
            .await;
            assert!(cache.borrow().orders(None, None, None, None, None).is_empty());
            client.disconnect().await.unwrap();

            while let Ok(event) = output.try_recv() {
                let Some(state) = account_or_recovered_order(event, &cache) else { continue; };
                assert_eq!(state.balances, before.balances);
                assert_eq!(state.info, before.info);
            }
        }

        advance_balance_interval().await;
        let mut canceled = peer.orders.lock().unwrap()["orders"][1].clone();
        canceled["status"] = "canceled".into();
        canceled["remaining_count_fp"] = "0.00".into();
        *peer.order_lookup.lock().unwrap() = Some(canceled);
        *peer.orders.lock().unwrap() = json!({"orders": [bid], "cursor": ""});
        {
            let connect = client.connect();
            tokio::pin!(connect);

            loop {
                tokio::select! {
                    biased;
                    result = &mut connect => { result.unwrap(); break; }
                    event = output.recv() => {
                        let Some(state) = account_or_recovered_order(event.unwrap(), &cache) else { continue; };
                        assert_eq!(state.balances[0].total.as_decimal(), total.parse().unwrap());
                        assert_eq!(state.balances[0].locked.as_decimal(), "1.2002".parse().unwrap());
                        assert_eq!(state.balances[0].free.as_decimal(), free_bid_only.parse().unwrap());
                    }
                }
            }
        }

        client.disconnect().await.unwrap();
    }).await.unwrap();
}

#[rstest]
#[case::unknown_status("new-terminal-status", "0.00", "0.00")]
#[case::invalid_execution("executed", "0.00", "1.00")]
#[case::delayed_offsetting_fills("executed", "1.00", "0.00")]
#[tokio::test]
async fn external_order_uncertainty_cannot_release_existing_reservations(
    #[case] status: &str,
    #[case] filled: &str,
    #[case] remaining: &str,
) {
    tokio::time::timeout(Duration::from_secs(75), async {
        let peer = Peer::new(None).await;
        peer.balance.lock().unwrap()["balance_dollars"] = "3.0001".into();
        let fixtures: Value = serde_json::from_str(include_str!("../../test_data/rest_responses.json")).unwrap();
        let definitions: Value = serde_json::from_str(include_str!("../../test_data/instruments.json")).unwrap();
        let mut bid = fixtures["order"]["order"].clone();
        bid["ticker"] = definitions["definitions"]["live"]["market"]["ticker"].clone();
        bid["client_order_id"] = "".into();
        bid["exchange_index"] = 3.into();
        bid["book_side"] = "bid".into();
        bid["outcome_side"] = "yes".into();
        bid["fill_count_fp"] = "0.00".into();
        bid["remaining_count_fp"] = "1.00".into();
        bid["initial_count_fp"] = "1.00".into();
        bid["yes_price_dollars"] = "0.6001".into();
        bid["no_price_dollars"] = "0.3999".into();
        let mut ask = bid.clone();
        ask["order_id"] = "external-ask".into();
        ask["book_side"] = "ask".into();
        ask["outcome_side"] = "no".into();
        *peer.orders.lock().unwrap() = json!({"orders": [bid, ask], "cursor": ""});
        let (mut client, cache, mut output) = client(&peer);
        let mut published = false;
        {
            let connect = client.connect();
            tokio::pin!(connect);

            loop {
                tokio::select! {
                    biased;
                    result = &mut connect => { result.unwrap(); break; }
                    event = output.recv() => {
                        let Some(state) = account_or_recovered_order(event.unwrap(), &cache) else { continue; };
                        assert_eq!(state.balances[0].total.as_decimal(), "3.0001".parse().unwrap());
                        assert_eq!(state.balances[0].locked.as_decimal(), "1.0000".parse().unwrap());
                        assert_eq!(state.balances[0].free.as_decimal(), "2.0001".parse().unwrap());
                        published = true;
                    }
                }
            }
        }

        assert!(published);
        assert!(client.is_connected());
        client.disconnect().await.unwrap();

        while output.try_recv().is_ok() {}

        let resting = peer.orders.lock().unwrap().clone();
        for order in peer.orders.lock().unwrap()["orders"].as_array_mut().unwrap() {
            order["status"] = status.into();
            order["last_update_time"] = jiff::Timestamp::now().to_string().into();
            order["fill_count_fp"] = filled.into();
            order["remaining_count_fp"] = remaining.into();
        }

        assert!(peer.fills.lock().unwrap()["fills"].as_array().unwrap().is_empty());
        assert!(peer.positions.lock().unwrap()["market_positions"].as_array().unwrap().is_empty());

        let previous = cache.borrow().account(&peer.config.account_id).unwrap().last_event().unwrap();
        let collections = peer.cutoff_reads.load(Ordering::SeqCst);
        advance_balance_interval().await;
        let error = client.connect().await.unwrap_err();
        assert!(peer.cutoff_reads.load(Ordering::SeqCst) > collections);
        assert!(!format!("{error:#}").contains("opening account refresh was suppressed"));
        assert_eq!(peer.balance_reads.load(Ordering::SeqCst), 1);
        assert!(!client.is_connected());
        assert!(output.try_recv().is_err(), "uncertain external orders published account effects");
        let current = cache.borrow().account(&peer.config.account_id).unwrap().last_event().unwrap();
        assert_eq!(current.event_id, previous.event_id);
        assert_eq!(current.balances, previous.balances);
        client.disconnect().await.unwrap();

        *peer.orders.lock().unwrap() = resting;
        if filled == "1.00" {
            let collections = peer.cutoff_reads.load(Ordering::SeqCst);
            let e = client.connect().await.unwrap_err();
            assert!(peer.cutoff_reads.load(Ordering::SeqCst) > collections);
            assert!(!format!("{e:#}").contains("opening account refresh was suppressed"));
            assert_eq!(peer.balance_reads.load(Ordering::SeqCst), 1);
            assert!(output.try_recv().is_err(), "stale recovery published account effects");
            assert!(!client.is_connected());
            let current = cache.borrow().account(&peer.config.account_id).unwrap().last_event().unwrap();
            assert_eq!(current.event_id, previous.event_id);
            assert_eq!(current.balances, previous.balances);
            assert_eq!((current.ts_event, current.ts_init, current.info), (previous.ts_event, previous.ts_init, previous.info));
            client.disconnect().await.unwrap();
            return;
        }
        {
            let connect = client.connect();
            tokio::pin!(connect);
            loop {
                tokio::select! {
                    biased;
                    result = &mut connect => { result.unwrap(); break; }
                    event = output.recv() => {
                        let Some(state) = account_or_recovered_order(event.unwrap(), &cache) else { continue; };
                        assert_eq!(state.balances, previous.balances);
                    }
                }
            }
        }
        assert_eq!(peer.balance_reads.load(Ordering::SeqCst), 2);
        assert!(client.is_connected());
        client.disconnect().await.unwrap();
    }).await.unwrap();
}

#[tokio::test]
async fn canceling_an_old_external_order_does_not_replay_unrelated_fills() {
    tokio::time::timeout(Duration::from_secs(75), async {
        let peer = Peer::new(None).await;
        peer.balance.lock().unwrap()["balance_dollars"] = "3.0001".into();
        let fixtures: Value =
            serde_json::from_str(include_str!("../../test_data/rest_responses.json")).unwrap();
        let instrument = bootstrap_instrument();
        let mut resting = fixtures["order"]["order"].clone();
        resting["ticker"] = instrument.id.symbol.as_str().into();
        resting["order_id"] = "old-resting".into();
        resting["client_order_id"] = "".into();
        resting["created_time"] = "2026-01-01T00:00:00Z".into();
        resting["exchange_index"] = 3.into();
        resting["book_side"] = "bid".into();
        resting["outcome_side"] = "yes".into();
        resting["fill_count_fp"] = "0.00".into();
        resting["remaining_count_fp"] = "2.00".into();
        resting["initial_count_fp"] = "2.00".into();
        resting["yes_price_dollars"] = "0.6001".into();
        resting["no_price_dollars"] = "0.3999".into();
        let mut historical_orders = Vec::new();
        let mut historical_fills = Vec::new();

        for (index, side, outcome) in [(0, "bid", "yes"), (1, "ask", "no")] {
            let mut order = resting.clone();
            order["order_id"] = format!("historical-{index}").into();
            order["book_side"] = side.into();
            order["outcome_side"] = outcome.into();
            order["status"] = "executed".into();
            order["fill_count_fp"] = "1.00".into();
            order["remaining_count_fp"] = "0.00".into();
            order["initial_count_fp"] = "1.00".into();
            order["last_update_time"] = "2026-10-16T00:00:01Z".into();
            let mut fill = fixtures["fills"]["fills"][0].clone();
            fill["fill_id"] = format!("historical-fill-{index}").into();
            fill["trade_id"] = fill["fill_id"].clone();
            fill["order_id"] = order["order_id"].clone();
            fill["ticker"] = order["ticker"].clone();
            fill["market_ticker"] = order["ticker"].clone();
            fill["book_side"] = side.into();
            fill["outcome_side"] = outcome.into();
            fill["exchange_index"] = 3.into();
            fill["count_fp"] = "1.00".into();
            fill["created_time"] = "2026-10-16T00:00:01Z".into();
            historical_orders.push(order);
            historical_fills.push(fill);
        }

        let mut orders = historical_orders.clone();
        orders.push(resting.clone());
        *peer.orders.lock().unwrap() = json!({"orders": orders, "cursor": ""});
        *peer.fills.lock().unwrap() = json!({"fills": historical_fills, "cursor": ""});
        let (harness, mut client, mut output, _data) =
            bootstrap_consumer(&peer, &instrument, false);
        let cache = harness.cache();
        let queued = connect_consuming_accounts(&mut client, &mut output).await;
        replay_bootstrap(&queued);
        assert!(client.is_connected());
        let state = client.get_account().unwrap().last_event().unwrap();
        assert_eq!(
            state.balances[0].locked.as_decimal(),
            "1.2002".parse().unwrap()
        );
        resting["status"] = "canceled".into();
        resting["remaining_count_fp"] = "0.00".into();
        *peer.order_lookup.lock().unwrap() = Some(resting);
        *peer.orders.lock().unwrap() = json!({"orders": historical_orders, "cursor": ""});
        let notification =
            serde_json::from_str::<Value>(include_str!("../../test_data/websocket_messages.json"))
                .unwrap()["order_historical"]
                .clone();
        *peer.notification.lock().unwrap() = Some(notification);
        peer.notification_ready.notify_one();
        let mut queued = Vec::new();

        loop {
            match output.recv().await.unwrap() {
                ExecutionEvent::Account(state) => {
                    account(ExecutionEvent::Account(state.clone()), cache);
                    if state.balances[0].locked.as_decimal().is_zero() {
                        assert_eq!(
                            state.balances[0].total.as_decimal(),
                            "3.0001".parse().unwrap()
                        );
                        assert_eq!(
                            state.balances[0].free.as_decimal(),
                            "3.0001".parse().unwrap()
                        );
                        break;
                    }
                }
                event => queued.push(event),
            }
        }

        replay_bootstrap(&queued);

        while !client.is_connected() {
            tokio::task::yield_now().await;
        }

        client.disconnect().await.unwrap();
        advance_balance_interval().await;
        let queued = connect_consuming_accounts(&mut client, &mut output).await;
        replay_bootstrap(&queued);
        assert!(client.is_connected());
        let state = client.get_account().unwrap().last_event().unwrap();
        assert_eq!(state.balances[0].locked.as_decimal(), Decimal::ZERO);
        assert_eq!(
            state.balances[0].free.as_decimal(),
            "3.0001".parse().unwrap()
        );
        {
            let cache = cache.borrow();
            let orders = cache.orders(None, None, None, None, None);
            assert_eq!(orders.len(), 1);
            assert_eq!(
                orders[0].client_order_id(),
                ClientOrderId::from("old-resting")
            );
            assert_eq!(orders[0].status(), OrderStatus::Canceled);
            assert!(orders[0].trade_ids().is_empty());
        }

        client.disconnect().await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn late_fill_on_recovered_external_order_rewinds_fill_history() {
    late_fill_on_recovered_external_order(false).await;
}

#[tokio::test]
async fn late_fill_on_claimed_external_order_rewinds_fill_history() {
    late_fill_on_recovered_external_order(true).await;
}

#[allow(
    clippy::await_holding_refcell_ref,
    reason = "single-threaded test harness drives one client and cache consumer at a time"
)]
async fn late_fill_on_recovered_external_order(claimed: bool) {
    tokio::time::timeout(Duration::from_secs(25), async {
        let peer = Peer::new(None).await;
        let instrument = bootstrap_instrument();
        let (harness, mut client, mut output, _data) =
            bootstrap_consumer(&peer, &instrument, claimed);
        filled_bootstrap(&peer, &instrument, false, [Decimal::ZERO; 2]);
        let claimant = claimed.then(|| bootstrap_ownership(&harness, &instrument, false, true));
        peer.orders.lock().unwrap()["orders"][0]["status"] = "resting".into();
        peer.orders.lock().unwrap()["orders"][0]["initial_count_fp"] = "1.00".into();
        peer.orders.lock().unwrap()["orders"][0]["remaining_count_fp"] = "0.25".into();
        client.start().unwrap();
        harness.register_client(Box::new(client)).unwrap();

        let queued = {
            let mut engine = harness.exec_engine().borrow_mut();
            let client = engine.get_client_adapter_mut(&harness.client_id()).unwrap();
            connect_consuming_accounts(client.as_mut(), &mut output).await
        };

        harness
            .clock()
            .borrow_mut()
            .as_any_mut()
            .downcast_mut::<VirtualClock>()
            .unwrap()
            .set_time(nautilus_core::time::get_atomic_clock_realtime().get_time_ns());
        replay_bootstrap(&queued);
        assert!(
            harness
                .exec_engine()
                .borrow()
                .get_client(&harness.client_id())
                .unwrap()
                .is_connected()
        );
        let id = ClientOrderId::from("order-a");
        assert_eq!(
            harness.cache().borrow().order(&id).unwrap().filled_qty(),
            Quantity::from("0.75")
        );
        let mut canceled = peer.orders.lock().unwrap()["orders"][0].clone();
        canceled["status"] = "canceled".into();
        canceled["remaining_count_fp"] = "0.00".into();
        let canceled_ms = canceled["last_update_time"]
            .as_str()
            .unwrap()
            .parse::<jiff::Timestamp>()
            .unwrap()
            .as_millisecond();
        *peer.order_lookup.lock().unwrap() = Some(canceled.clone());
        *peer.orders.lock().unwrap() = json!({"orders": [canceled], "cursor": ""});

        if let Some(claimant) = claimant {
            let cached = harness.cache().borrow().order(&id).unwrap().clone();
            peer.changes.ack_gate.add_permits(1);

            let cancel = CancelOrder::new(
                cached.trader_id(),
                Some(harness.client_id()),
                claimant,
                instrument.id,
                id,
                cached.venue_order_id(),
                UUID4::new(),
                UnixNanos::default(),
                None,
                None,
            );

            harness
                .exec_engine()
                .borrow()
                .get_client(&harness.client_id())
                .unwrap()
                .cancel_order(cancel)
                .unwrap();
        } else {
            let mut notification = serde_json::from_str::<Value>(include_str!(
                "../../test_data/websocket_messages.json"
            ))
            .unwrap()["order_canceled_partial"]
                .clone();
            notification["msg"]["last_updated_ts_ms"] = serde_json::json!(canceled_ms);
            *peer.notification.lock().unwrap() = Some(notification);

            peer.notification_ready.notify_one();
        }

        native_wait(&mut output, || {
            native_status(&harness, id) == OrderStatus::Canceled && maker_ready(&harness)
        })
        .await;
        assert_eq!(
            harness.cache().borrow().order(&id).unwrap().status(),
            OrderStatus::Canceled
        );
        let late = peer.fills.lock().unwrap()["fills"][1]["created_time"]
            .as_str()
            .unwrap()
            .to_string();
        let late_ms = late.parse::<jiff::Timestamp>().unwrap().as_millisecond();
        let mut source = peer.orders.lock().unwrap()["orders"][0].clone();
        source["fill_count_fp"] = "1.00".into();
        source["initial_count_fp"] = "1.00".into();
        source["last_update_time"] = late.clone().into();
        *peer.order_lookup.lock().unwrap() = Some(source.clone());
        *peer.orders.lock().unwrap() = json!({"orders": [source], "cursor": ""});
        let mut fill = peer.fills.lock().unwrap()["fills"][1].clone();
        fill["fill_id"] = "fill-c".into();
        fill["trade_id"] = "fill-c".into();
        fill["count_fp"] = "0.25".into();
        fill["created_time"] = late.clone().into();
        peer.fills.lock().unwrap()["fills"]
            .as_array_mut()
            .unwrap()
            .push(fill);
        peer.positions.lock().unwrap()["market_positions"][0]["position_fp"] = "1.00".into();
        peer.positions.lock().unwrap()["market_positions"][0]["last_updated_ts"] = late.into();
        peer.balance.lock().unwrap()["balance_dollars"] = "0.8500".into();
        let mut notification =
            serde_json::from_str::<Value>(include_str!("../../test_data/websocket_messages.json"))
                .unwrap()["order_late_fill"]
                .clone();
        notification["msg"]["last_updated_ts_ms"] = serde_json::json!(late_ms);
        *peer.notification.lock().unwrap() = Some(notification);

        peer.notification_ready.notify_one();
        native_wait(&mut output, || {
            harness.cache().borrow().order(&id).unwrap().filled_qty() == Quantity::from("1.00")
                && maker_ready(&harness)
        })
        .await;
        let cache = harness.cache();
        let cached = cache.borrow().order(&id).unwrap().clone();
        assert_eq!(cached.filled_qty(), Quantity::from("1.00"));
        assert_eq!(
            cached.trade_ids().into_iter().copied().collect::<Vec<_>>(),
            vec![
                TradeId::from("fill-a"),
                TradeId::from("fill-b"),
                TradeId::from("fill-c")
            ]
        );
        let mut engine = harness.exec_engine().borrow_mut();
        let client = engine.get_client_adapter_mut(&harness.client_id()).unwrap();
        client.disconnect().await.unwrap();
    })
    .await
    .unwrap();
}

#[rstest]
#[case("/portfolio/balance")]
#[case("/portfolio/orders")]
#[case("/portfolio/positions")]
#[tokio::test]
async fn failed_bootstrap_closes_the_started_private_transport(#[case] path: &'static str) {
    tokio::time::timeout(Duration::from_secs(20), async {
        let peer = Peer::new(Some(path)).await;
        let (mut client, _, mut output) = client(&peer);
        assert!(client.connect().await.is_err());
        assert!(!client.is_connected());
        assert!(output.try_recv().is_err());
        assert_eq!(
            peer.balance_reads.load(Ordering::SeqCst),
            usize::from(path == "/portfolio/balance")
        );
        assert_eq!(peer.subscriptions.lock().unwrap().len(), 3);
        wait_until_async(
            || async { peer.sessions.load(Ordering::SeqCst) == 0 },
            Duration::from_secs(10),
        )
        .await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn query_account_accepts_authoritative_non_fill_cash_changes_and_rejects_wrong_identity() {
    tokio::time::timeout(Duration::from_secs(12), async {
        let peer = Peer::new(None).await;
        let (mut client, cache, mut output) = client(&peer);
        {
            let connect = client.connect();
            tokio::pin!(connect);

            loop {
                tokio::select! {
                    biased;
                    result = &mut connect => { result.unwrap(); break; }
                    event = output.recv() => { account(event.unwrap(), &cache); }
                }
            }
        }

        let command = QueryAccount::new(
            "TEST-001".into(),
            Some(client.client_id()),
            client.account_id(),
            UUID4::new(),
            UnixNanos::from(432),
            None,
            None,
        );

        let mut wrong = command.clone();
        wrong.account_id = AccountId::from("KALSHI-OTHER");
        assert!(
            client
                .query_account(wrong)
                .unwrap_err()
                .to_string()
                .contains("identity")
        );
        peer.balance.lock().unwrap()["balance_dollars"] = "2.0002".into();
        let original = cache
            .borrow()
            .account(&peer.config.account_id)
            .unwrap()
            .last_event()
            .unwrap();
        assert!(original.is_reported);
        peer.balance_read.notified().await; // Consume the opening response notification
        // The eligible-query unit fixture controls the shared runtime's deadline
        client.query_account(command).unwrap();
        assert!(
            tokio::time::timeout(Duration::from_millis(100), peer.balance_read.notified())
                .await
                .is_err()
        );
        assert_eq!(peer.balance_reads.load(Ordering::SeqCst), 1);
        let observed = cache
            .borrow()
            .account(&peer.config.account_id)
            .unwrap()
            .last_event()
            .unwrap();
        assert_eq!(observed.event_id, original.event_id);
        assert_eq!(observed.ts_event, original.ts_event);

        assert!(client.is_connected());
        assert_eq!(observed.balances, original.balances);
        client.disconnect().await.unwrap();
    })
    .await
    .unwrap();
}

#[rstest]
#[case(false, false)]
#[case(true, false)]
#[case(true, true)]
#[tokio::test]
async fn venue_binding_prevents_a_stale_cached_order_from_overwriting_snapshot_holds(
    #[case] stale: bool,
    #[case] terminal: bool,
) {
    use nautilus_kalshi::http::{
        models::{Event, Field, Market},
        parse::parse_instrument,
    };
    use nautilus_model::{
        enums::{OrderSide, OrderType},
        events::{OrderAccepted, OrderEventAny, OrderPendingCancel},
        identifiers::{ClientOrderId, VenueOrderId},
        instruments::InstrumentAny,
        orders::{Order, builder::OrderTestBuilder},
        types::{Price, Quantity},
    };
    tokio::time::timeout(Duration::from_secs(20), async {
        let peer = Peer::new(None).await;
        peer.balance.lock().unwrap()["balance_dollars"] = "3.0001".into();
        let fixtures: Value = serde_json::from_str(include_str!("../../test_data/instruments.json")).unwrap();
        let mut market: Market = serde_json::from_value(fixtures["definitions"]["live"]["market"].clone()).unwrap();
        let mut event: Event = serde_json::from_value(fixtures["definitions"]["live"]["event"].clone()).unwrap();
        event.exchange_index = Field::Value(3);
        market.exchange_index = Field::Value(3);
        let instrument = parse_instrument(&market, &event, UnixNanos::from(1)).unwrap();
        let (mut client, cache, mut output) = client(&peer);
        cache.borrow_mut().add_instrument(InstrumentAny::BinaryOption(instrument.clone())).unwrap();
        let mut order = OrderTestBuilder::new(OrderType::Limit).instrument_id(instrument.id).trader_id("TEST-001".into()).client_order_id(ClientOrderId::from("client-a")).side(OrderSide::Buy).quantity(if stale { Quantity::from("2.00") } else { Quantity::from("1.00") }).price(if stale { Price::from("0.600100") } else { Price::from("0.300000") }).build();
        order.apply(OrderEventAny::Accepted(OrderAccepted::new(order.trader_id(), order.strategy_id(), instrument.id, order.client_order_id(), VenueOrderId::from("order-a"), client.account_id(), UUID4::new(), if stale { nautilus_core::datetime::try_datetime_to_unix_nanos("2026-10-16T09:09:09Z".parse().unwrap()).unwrap() } else { UnixNanos::from(2) }, UnixNanos::from(3), false))).unwrap();
        if terminal {
            order.apply(OrderEventAny::PendingCancel(OrderPendingCancel::new(order.trader_id(), order.strategy_id(), instrument.id, order.client_order_id(), order.account_id(), UUID4::new(), UnixNanos::from(order.ts_last().as_u64()+1), UnixNanos::from(4), false, order.venue_order_id()))).unwrap();
        }

        cache.borrow_mut().add_order(order, None, Some(client.client_id()), false).unwrap();
        let sources: Value = serde_json::from_str(include_str!("../../test_data/rest_responses.json")).unwrap();
        let mut source = sources["order"]["order"].clone();
        source["ticker"] = instrument.id.symbol.as_str().into();
        source["client_order_id"] = "".into();
        source["exchange_index"] = 3.into();
        source["book_side"] = "bid".into();
        source["outcome_side"] = "yes".into();
        source["fill_count_fp"] = "0.00".into();
        source["remaining_count_fp"] = "2.00".into();
        source["yes_price_dollars"] = "0.6001".into();
        source["no_price_dollars"] = "0.3999".into();
        source["initial_count_fp"] = "2.00".into();
        if stale {
            source["remaining_count_fp"] = "1.00".into();
            source["yes_price_dollars"] = "0.3000".into();
            source["no_price_dollars"] = "0.7000".into();
        }

        if terminal {
            source["status"] = "canceled".into();
            source["remaining_count_fp"] = "0.00".into();
        }

        *peer.orders.lock().unwrap() = json!({"orders": [source], "cursor": ""});

        let mut updates = Vec::new();
        let mut balances = Vec::new();
        {
            let connect = client.connect();
            tokio::pin!(connect);

            loop {
                tokio::select! {
                    biased;
                    result = &mut connect => { result.unwrap(); break; }
                    event = output.recv() => match event.unwrap() {
                        ExecutionEvent::Account(state) => { balances.push(state.balances[0]); account(ExecutionEvent::Account(state), &cache); }
                        ExecutionEvent::Order(OrderEventAny::Updated(event)) => updates.push(event),
                        event => panic!("unexpected event {event:?}"),
                    }
                }
            }
        }

        assert_eq!(updates.len(), usize::from(!stale));

        if !stale {
            assert_eq!(updates[0].quantity, Quantity::from("2.00"));
            assert_eq!(updates[0].price, Some(Price::from("0.600100")));
        }

        let balance = balances.last().unwrap();
        assert_eq!(balance.total.as_decimal(), "3.0001".parse().unwrap());
        assert_eq!(balance.locked.as_decimal(), "1.2002".parse().unwrap());
        assert_eq!(balance.free.as_decimal(), "1.7999".parse().unwrap());
        client.disconnect().await.unwrap();
    }).await.unwrap();
}

#[rstest]
#[case(false, 0)]
#[case(true, 0)]
#[case(false, 1)]
#[case(false, 2)]
#[tokio::test]
async fn persisted_close_and_received_fill_evidence_fence_account_recovery(
    #[case] closed: bool,
    #[case] delay: u8,
) {
    use nautilus_kalshi::http::{
        models::{Event, Field, Market},
        parse::parse_instrument,
    };
    use nautilus_model::{
        data::InstrumentClose,
        enums::{InstrumentCloseType, OrderSide, OrderType},
        events::{OrderAccepted, OrderEventAny},
        instruments::InstrumentAny,
        orders::{Order, builder::OrderTestBuilder},
        types::{Price, Quantity},
    };
    tokio::time::timeout(Duration::from_secs(20), async {
        let mut peer = Peer::new(None).await;
        let delayed = delay != 0;
        let position_only = delay == 2;
        if delayed {
            peer.config.ws_timeout_secs = 8;
            peer.cutoff_gate.forget_permits(peer.cutoff_gate.available_permits());
        }
        let definitions: Value =
            serde_json::from_str(include_str!("../../test_data/instruments.json")).unwrap();
        let mut market: Market =
            serde_json::from_value(definitions["definitions"]["live"]["market"].clone()).unwrap();
        let mut event: Event =
            serde_json::from_value(definitions["definitions"]["live"]["event"].clone()).unwrap();
        market.exchange_index = Field::Value(3);
        event.exchange_index = Field::Value(3);
        let instrument = parse_instrument(&market, &event, UnixNanos::from(1)).unwrap();
        let (mut client, cache, mut output) = client(&peer);
        cache
            .borrow_mut()
            .add_instrument(InstrumentAny::BinaryOption(instrument.clone()))
            .unwrap();
        let mut order = OrderTestBuilder::new(OrderType::Limit)
            .instrument_id(instrument.id)
            .trader_id("TEST-001".into())
            .client_order_id("client-a".into())
            .side(OrderSide::Buy)
            .quantity(Quantity::from("2.00"))
            .price(Price::from("0.600100"))
            .build();
        order
            .apply(OrderEventAny::Accepted(OrderAccepted::new(
                order.trader_id(),
                order.strategy_id(),
                instrument.id,
                order.client_order_id(),
                "order-a".into(),
                client.account_id(),
                UUID4::new(),
                UnixNanos::from(2),
                UnixNanos::from(3),
                false,
            )))
            .unwrap();
        cache
            .borrow_mut()
            .add_order(order, None, Some(client.client_id()), false)
            .unwrap();

        if closed {
        cache
            .borrow_mut()
            .add_instrument_close(InstrumentClose::new(
                instrument.id,
                Price::from("1.000000"),
                InstrumentCloseType::ContractExpired,
                UnixNanos::from(100),
                UnixNanos::from(101),
            ))
            .unwrap();
        }

        let fixtures: Value =
            serde_json::from_str(include_str!("../../test_data/rest_responses.json")).unwrap();
        let mut source = fixtures["order"]["order"].clone();
        source["ticker"] = instrument.id.symbol.as_str().into();
        source["client_order_id"] = "client-a".into();
        source["order_id"] = "order-a".into();
        source["exchange_index"] = 3.into();
        source["book_side"] = "bid".into();
        source["outcome_side"] = "yes".into();
        source["status"] = "canceled".into();
        source["fill_count_fp"] = "0.75".into();
        source["remaining_count_fp"] = "0.00".into();
        source["yes_price_dollars"] = "0.6001".into();
        source["no_price_dollars"] = "0.3999".into();
        source["initial_count_fp"] = "2.00".into();
        let mut fill = fixtures["fills"]["fills"][0].clone();
        fill["ticker"] = instrument.id.symbol.as_str().into();
        fill["market_ticker"] = instrument.id.symbol.as_str().into();
        fill["order_id"] = "order-a".into();
        fill["exchange_index"] = 3.into();
        fill["book_side"] = "bid".into();
        fill["outcome_side"] = "yes".into();
        fill["count_fp"] = "0.75".into();
        fill["yes_price_dollars"] = "0.6001".into();
        fill["no_price_dollars"] = "0.3999".into();
        let mut position = fixtures["positions"]["market_positions"][0].clone();
        position["ticker"] = instrument.id.symbol.as_str().into();
        position["exchange_index"] = 3.into();
        position["position_fp"] = "0.75".into();
        *peer.orders.lock().unwrap() = json!({"orders": [source], "cursor": ""});
        *peer.fills.lock().unwrap() = json!({"fills": [fill], "cursor": ""});
        *peer.positions.lock().unwrap() = json!({"market_positions": [position], "event_positions": [], "cursor": ""});
        let eventual = if delayed {
            let orders = peer.orders.lock().unwrap().clone();
            let fills = peer.fills.lock().unwrap().clone();
            let positions = peer.positions.lock().unwrap().clone();
            let mut initial = orders.clone();
            initial["orders"][0]["fill_count_fp"] = "0.00".into();
            *peer.orders.lock().unwrap() = initial;
            *peer.fills.lock().unwrap() = fixtures["empty_fills"].clone();
            *peer.positions.lock().unwrap() = fixtures["empty_positions"].clone();
            let mut notice = fills["fills"][0].clone();
            notice["trade_id"] = notice["fill_id"].clone();
            notice["subaccount"] = 0.into();
            notice["fee_cost"] = "malformed".into();

            let notification = if position_only {
                let position = &positions["market_positions"][0];
                let mut notification = serde_json::from_str::<Value>(include_str!("../../test_data/websocket_messages.json")).unwrap()["position_notice"].clone();
                notification["msg"]["market_ticker"] = serde_json::json!(position["ticker"]);
                notification["msg"]["position_fp"] = serde_json::json!(position["position_fp"]);
                notification["msg"]["realized_pnl_dollars"] = serde_json::json!((position["realized_pnl_dollars"].as_str().unwrap().parse::<Decimal>().unwrap() - position["fees_paid_dollars"].as_str().unwrap().parse::<Decimal>().unwrap()).to_string());
                notification["msg"]["fees_paid_dollars"] = serde_json::json!(position["fees_paid_dollars"]);
                notification
            } else {json!({"type":"fill", "sid":0, "msg":notice})};

            *peer.notification.lock().unwrap() = Some(notification);
            let channel = if position_only { "market_positions" } else { "fill" };
            *peer.scoped_positions.startup_notice_channel.lock().unwrap() = Some(channel);

            Some((orders, fills, positions))
        } else { None };

        if !closed {
            let mut fills = Vec::new();
            let mut session_seen = false;
            let has_session = |state: &AccountState| {
                state
                    .info
                    .as_ref()
                    .is_some_and(|info| info.get("kalshi_session").is_some())
            };

            let held = |event: ExecutionEvent| match event {
                ExecutionEvent::Account(state) => {
                    assert!(
                        !state.is_reported && !has_session(&state),
                        "Cash recovered before fill coverage: {state:?}"
                    );
                }
                // A position-only notice does not identify the order, so its close is not held
                ExecutionEvent::Order(event @ OrderEventAny::Canceled(_)) if position_only => {
                    cache.borrow_mut().update_order(&event).unwrap();
                }
                event => panic!("execution escaped before notified fill became available: {event:?}"),
            };

            {
                let connect = client.connect();
                tokio::pin!(connect);

                if let Some((orders, source_fills, positions)) = eventual {
                    tokio::select! {
                        result = &mut connect => panic!("connect completed before the opening collection: {result:?}"),
                        () = wait_until_cutoff_after(&peer, 0) => {}
                    }
                    peer.cutoff_gate.add_permits(1);
                    let cutoff = wait_until_cutoff_after(&peer, 1);
                    tokio::pin!(cutoff);
                    loop {
                        tokio::select! {
                            biased;
                            result = &mut connect => panic!("connect covered an unavailable notified fill: {result:?}"),
                            event = output.recv() => held(event.unwrap()),
                            () = &mut cutoff => break,
                        }
                    }
                    while let Ok(event) = output.try_recv() {
                        held(event);
                    }
                    assert_eq!(peer.balance_reads.load(Ordering::SeqCst), 0);
                    if position_only {
                        let targets = peer.scoped_positions.targets.lock().unwrap();
                        assert_eq!(peer.history_position_reads.load(Ordering::SeqCst), 1);
                        assert!(
                            targets.iter().any(|target| {
                                target.starts_with("/historical/positions?")
                                    && query_value(target, "ticker")
                                        == Some(instrument.id.symbol.as_str())
                            }),
                            "empty current positions must trigger a history lookup for the notified market"
                        );
                    }

                    *peer.orders.lock().unwrap() = orders;
                    *peer.fills.lock().unwrap() = source_fills;
                    *peer.positions.lock().unwrap() = positions;
                    peer.cutoff_gate.add_permits(tokio::sync::Semaphore::MAX_PERMITS);
                }

                loop {
                    tokio::select! {
                        biased;
                        result = &mut connect => {result.unwrap(); break;}
                        event = output.recv() => match event.unwrap() {
                            ExecutionEvent::Account(state) => {
                                let session = has_session(&state);
                                if delayed && (state.is_reported || session) {
                                    assert_eq!(fills.len(), 1, "account recovery overtook notified fill");
                                }
                                session_seen |= session;
                                account(ExecutionEvent::Account(state), &cache);
                            }
                            ExecutionEvent::Order(event) => {
                                if let OrderEventAny::Filled(fill) = &event {fills.push(fill.clone());}
                                cache.borrow_mut().update_order(&event).unwrap();
                            }
                            ExecutionEvent::Report(_) => {},
                            event => panic!("unexpected event {event:?}"),
                        }
                    }
                }
            }

            assert!(session_seen);
            assert_eq!(
                peer.history_position_reads.load(Ordering::SeqCst),
                usize::from(position_only)
            );
            assert_eq!(fills.len(), 1);
            assert_eq!(fills[0].trade_id.as_str(), fixtures["fills"]["fills"][0]["fill_id"].as_str().unwrap());
            assert_eq!(fills[0].last_qty, Quantity::from("0.75"));
            // The fill is already on the cache order. Publish the same event on the
            // filtered positive topic so the owner callback records it. A public
            // admission read does not confirm receipts. Design:57, root 6.
            for fill in &fills {
                let topic = nautilus_common::msgbus::switchboard::get_order_filled_topic(
                    fill.instrument_id,
                );
                nautilus_common::msgbus::publish_order_event(
                    topic,
                    &OrderEventAny::Filled(fill.clone()),
                );
            }
            wait_until_async(|| async { client.is_connected() }, Duration::from_secs(5)).await;
            let cached = cache.borrow().order(&"client-a".into()).unwrap().clone();
            assert_eq!(cached.trade_ids(), vec![&fills[0].trade_id]);
            assert!(
                !std::iter::from_fn(|| output.try_recv().ok())
                    .any(|event| matches!(event, ExecutionEvent::Order(OrderEventAny::Filled(_))))
            );
            assert_eq!(peer.balance_reads.load(Ordering::SeqCst), 1);
            client.disconnect().await.unwrap();
            return;
        }

        let result = client.connect().await;
        assert!(output.try_recv().is_err(), "late fill escaped cached-close protection");
        assert!(result.unwrap_err().to_string().contains("bootstrap timed out"));
        assert!(!client.is_connected());
        assert_eq!(
            cache
                .borrow()
                .order_ref(&"client-a".into())
                .unwrap()
                .filled_qty(),
            Quantity::from("0.00")
        );
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn unknown_filled_order_recovers_from_flat_without_cached_command_metadata() {
    use nautilus_common::messages::ExecutionReport;
    use nautilus_kalshi::http::{
        models::{Event, Field, Market},
        parse::parse_instrument,
    };
    use nautilus_model::{
        enums::OrderStatus,
        types::{Price, Quantity},
    };

    tokio::time::timeout(Duration::from_secs(15), async {
        let peer = Peer::new(None).await;
        let definitions: Value = serde_json::from_str(include_str!("../../test_data/instruments.json")).unwrap();
        let mut market: Market = serde_json::from_value(definitions["definitions"]["live"]["market"].clone()).unwrap();
        let mut event: Event = serde_json::from_value(definitions["definitions"]["live"]["event"].clone()).unwrap();
        market.exchange_index = Field::Value(3);
        event.exchange_index = Field::Value(3);
        let instrument = parse_instrument(&market, &event, UnixNanos::from(1)).unwrap();
        let (mut client, cache, mut output) = client(&peer);
        cache.borrow_mut().add_instrument(instrument.clone().into()).unwrap();
        let fixtures: Value = serde_json::from_str(include_str!("../../test_data/rest_responses.json")).unwrap();
        let now = jiff::Timestamp::now().to_string();
        let mut source = fixtures["order"]["order"].clone();
        source["ticker"] = instrument.id.symbol.as_str().into();
        source["client_order_id"] = "".into();
        source["exchange_index"] = 3.into();
        source["book_side"] = "bid".into();
        source["outcome_side"] = "yes".into();
        source["status"] = "executed".into();
        source["fill_count_fp"] = "0.75".into();
        source["remaining_count_fp"] = "0.00".into();
        source["yes_price_dollars"] = "0.6001".into();
        source["no_price_dollars"] = "0.3999".into();
        source["last_update_time"] = now.clone().into();
        let mut fill = fixtures["fills"]["fills"][0].clone();
        fill["ticker"] = instrument.id.symbol.as_str().into();
        fill["market_ticker"] = instrument.id.symbol.as_str().into();
        fill["exchange_index"] = 3.into();
        fill["book_side"] = "bid".into();
        fill["outcome_side"] = "yes".into();
        fill["count_fp"] = "0.75".into();
        fill["yes_price_dollars"] = "0.6001".into();
        fill["no_price_dollars"] = "0.3999".into();
        fill["created_time"] = now.clone().into();
        let mut position = fixtures["positions"]["market_positions"][0].clone();
        position["ticker"] = instrument.id.symbol.as_str().into();
        position["exchange_index"] = 3.into();
        position["position_fp"] = "0.75".into();
        position["last_updated_ts"] = now.into();
        *peer.orders.lock().unwrap() = json!({"orders": [source], "cursor": ""});
        *peer.fills.lock().unwrap() = json!({"fills": [fill], "cursor": ""});
        *peer.positions.lock().unwrap() = json!({"market_positions": [position], "event_positions": [], "cursor": ""});

        let mut fills = Vec::new();
        let mut statuses = Vec::new();
        {
            let connect = client.connect();
            tokio::pin!(connect);

            loop {
                tokio::select! {
                    biased;
                    result = &mut connect => { result.unwrap(); break; }
                    event = output.recv() => match event.unwrap() {
                        ExecutionEvent::Account(state) => { account(ExecutionEvent::Account(state), &cache); }
                        ExecutionEvent::Report(ExecutionReport::Fill(fill)) => fills.push(fill),
                        ExecutionEvent::Report(ExecutionReport::OrderWithFills(report, fills)) => {
                            assert!(fills.is_empty()); statuses.push(report);
                        }
                        ExecutionEvent::Report(ExecutionReport::Position(report)) => assert_eq!(report.signed_decimal_qty, Decimal::new(75, 2)),
                        event => panic!("unexpected event {event:?}"),
                    }
                }
            }
        }

        assert_eq!(fills.len(), 1);
        assert_eq!(fills[0].trade_id.as_str(), "fill-a");
        assert_eq!(fills[0].client_order_id.unwrap().as_str(), "order-a");
        assert_eq!(fills[0].last_qty, Quantity::from("0.75"));
        assert_eq!(fills[0].last_px, Price::from("0.600100"));
        assert_eq!(fills[0].commission.as_decimal(), Decimal::new(1, 6));
        assert_eq!(statuses.len(), 2);
        assert_eq!(statuses[0].order_status, OrderStatus::Accepted);
        assert_eq!(statuses[0].filled_qty, Quantity::from("0.00"));
        assert_eq!(statuses[1].order_status, OrderStatus::Filled);
        assert_eq!(statuses[1].filled_qty, Quantity::from("0.75"));
        assert!(client.is_connected());
        client.disconnect().await.unwrap();
    }).await.unwrap();
}

#[rstest]
#[case(false, false, false, false)]
#[case(true, false, true, false)]
#[case(false, false, true, true)]
#[case(false, true, false, false)]
#[tokio::test]
async fn startup_reconciliation_preserves_exact_execution(
    #[case] short: bool,
    #[case] owned: bool,
    #[case] claimed: bool,
    #[case] retained: bool,
    #[values("0", "0.01", "0.000001")] fee: &str,
) {
    let fee = fee.parse::<Decimal>().unwrap();
    reconcile_bootstrap(short, owned, claimed, retained, [fee, fee * Decimal::TWO]).await;
}

#[rstest]
#[case("partial-detail")]
#[case("opening")]
#[case::missing_parent("parent")]
#[case::zero_detail("zero-detail")]
#[tokio::test]
async fn startup_rejects_missing_fills_or_opening_exposure(#[case] gap: &str) {
    tokio::time::timeout(Duration::from_secs(15), async {
        let peer = Peer::new(None).await;
        let instrument = bootstrap_instrument();
        let (harness, mut client, mut output, _data) =
            bootstrap_consumer(&peer, &instrument, false);
        filled_bootstrap(&peer, &instrument, false, [Decimal::ZERO; 2]);
        match gap {
            "parent" => {
                let mut orders = peer.orders.lock().unwrap();
                *peer.order_lookup.lock().unwrap() = Some(orders["orders"][0]["order_id"].clone());
                orders["orders"] = json!([]);
            }
            "partial-detail" => {
                peer.fills.lock().unwrap()["fills"].as_array_mut().unwrap().pop();
            }
            "zero-detail" => peer.fills.lock().unwrap()["fills"] = json!([]),
            "opening" => peer.positions.lock().unwrap()["market_positions"][0]["position_fp"] = "1.75".into(),
            _ => unreachable!(),
        }

        let error = client.connect().await.unwrap_err();
        assert_eq!(peer.balance_reads.load(Ordering::SeqCst), 0);

        if gap != "opening" {
            assert!(error.to_string().contains("bootstrap timed out"), "{error}");
        } else {
            assert_eq!(
                error.to_string(),
                "KALSHI_OPENING_CONTEXT_REQUIRED: position cycle lacks cached opening authority; restore complete cached orders and positions"
            );
        }

        assert!(!client.is_connected());
        assert!(output.try_recv().is_err());
        assert!(
            harness
                .cache()
                .borrow()
                .account(&harness.account_id())
                .is_none()
        );
        assert!(
            harness
                .cache()
                .borrow()
                .orders(None, None, None, None, None)
                .is_empty()
        );
        assert!(
            harness
                .cache()
                .borrow()
                .positions(None, None, None, None, None)
                .is_empty()
        );
    })
    .await
    .unwrap();
}

#[allow(
    clippy::await_holding_refcell_ref,
    reason = "single-threaded test harness drives one client and cache consumer at a time"
)]
#[tokio::test]
async fn startup_recovers_resting_external_order_for_mass_status() {
    tokio::time::timeout(Duration::from_secs(15), async {
        let peer = Peer::new(None).await;
        peer.balance.lock().unwrap()["balance_dollars"] = "3.0001".into();
        let instrument = bootstrap_instrument();
        resting_bootstrap(&peer, &instrument);
        let (harness, mut client, mut output, _data) =
            bootstrap_consumer(&peer, &instrument, false);
        client.start().unwrap();
        harness.register_client(Box::new(client)).unwrap();

        let queued = {
            let mut engine = harness.exec_engine().borrow_mut();
            let client = engine.get_client_adapter_mut(&harness.client_id()).unwrap();
            connect_consuming_accounts(client.as_mut(), &mut output).await
        };

        replay_bootstrap(&queued);
        assert!(
            harness
                .exec_engine()
                .borrow()
                .get_client(&harness.client_id())
                .unwrap()
                .is_connected()
        );
        let id = ClientOrderId::from("order-a");
        let cache = harness.cache();
        let cached = cache.borrow().order(&id).unwrap().clone();
        assert_eq!(cached.venue_order_id(), Some(VenueOrderId::from("order-a")));
        assert_eq!(cached.strategy_id(), StrategyId::external());
        assert_eq!(cached.status(), OrderStatus::Accepted);
        assert_eq!(cached.quantity(), Quantity::from("2.00"));
        assert_eq!(cached.filled_qty(), Quantity::from("0.00"));
        assert_eq!(cached.price(), Some(Price::from("0.600100")));
        assert_eq!(cached.time_in_force(), TimeInForce::Gtc);
        assert!(!cached.is_post_only());
        assert!(!cached.is_reduce_only());
        let mass = harness
            .exec_engine()
            .borrow()
            .get_client(&harness.client_id())
            .unwrap()
            .generate_mass_status(Some(60))
            .await
            .unwrap()
            .unwrap();
        assert!(mass.reports_complete());
        assert_eq!(mass.order_reports().len(), 1);
        assert!(mass.fill_reports().is_empty());
        assert!(mass.position_reports().is_empty());
        let report = &mass.order_reports()[&VenueOrderId::from("order-a")];
        assert_eq!(report.client_order_id, Some(id));
        assert_eq!(report.order_status, OrderStatus::Accepted);
        assert_eq!(report.quantity, Quantity::from("2.00"));
        assert_eq!(report.filled_qty, Quantity::from("0.00"));
        assert_eq!(report.price, Some(Price::from("0.600100")));
        assert_eq!(cache.borrow().client_id(&id), Some(&harness.client_id()));
        peer.changes.ack_gate.add_permits(1);

        let cancel = CancelOrder::new(
            cached.trader_id(),
            Some(harness.client_id()),
            cached.strategy_id(),
            cached.instrument_id(),
            id,
            cached.venue_order_id(),
            UUID4::new(),
            UnixNanos::default(),
            None,
            None,
        );

        harness
            .exec_engine()
            .borrow()
            .get_client(&harness.client_id())
            .unwrap()
            .cancel_order(cancel)
            .unwrap();

        native_wait(&mut output, || {
            native_status(&harness, id) == OrderStatus::Canceled && maker_ready(&harness)
        })
        .await;

        assert_eq!(peer.changes.writes.lock().unwrap().len(), 1);
        assert!(peer.orders.lock().unwrap()["orders"][0]["status"] == "canceled");
        let mut engine = harness.exec_engine().borrow_mut();
        let client = engine.get_client_adapter_mut(&harness.client_id()).unwrap();
        client.disconnect().await.unwrap();
    })
    .await
    .unwrap();
}

#[allow(
    clippy::await_holding_refcell_ref,
    reason = "single-threaded test harness drives one client and cache consumer at a time"
)]
#[tokio::test]
async fn startup_filtering_omits_unclaimed_resting_order() {
    tokio::time::timeout(Duration::from_secs(15), async {
        let peer = Peer::new(None).await;
        peer.balance.lock().unwrap()["balance_dollars"] = "3.0001".into();
        let instrument = bootstrap_instrument();
        resting_bootstrap(&peer, &instrument);
        let (harness, mut client, mut output, _data) = bootstrap_consumer(&peer, &instrument, true);
        client.start().unwrap();
        harness.register_client(Box::new(client)).unwrap();

        let queued = {
            let mut engine = harness.exec_engine().borrow_mut();
            let client = engine.get_client_adapter_mut(&harness.client_id()).unwrap();
            connect_consuming_accounts(client.as_mut(), &mut output).await
        };

        let cache = harness.cache();
        let empty_cache = || {
            cache
                .borrow()
                .orders(None, None, None, None, None)
                .is_empty()
        };
        replay_bootstrap(&queued);
        assert!(empty_cache());

        assert!(maker_ready(&harness));
        let mass = harness
            .exec_engine()
            .borrow()
            .get_client(&harness.client_id())
            .unwrap()
            .generate_mass_status(Some(60))
            .await
            .unwrap()
            .unwrap();
        assert!(!mass.reports_complete());
        assert!(mass.order_reports().is_empty());
        assert!(mass.fill_reports().is_empty());
        assert!(mass.position_reports().is_empty());
        assert!(
            harness
                .exec_engine()
                .borrow()
                .get_client(&harness.client_id())
                .unwrap()
                .is_connected()
        );

        // A venue order notification triggers recovery after the independent report.
        let (position_requested, release_position) = peer.park_next_position_response();
        let mut row = peer.orders.lock().unwrap()["orders"][0].clone();
        row["subaccount"] = 0.into();
        *peer.notification.lock().unwrap() = Some(json!({"type": "user_order", "msg": row}));
        peer.notification_ready.notify_one();
        position_requested.await.unwrap();
        release_position.send(()).unwrap();
        let external = output.recv().await.unwrap();
        let ExecutionEvent::Report(ExecutionReport::OrderWithFills(report, fills)) = &external
        else {
            panic!("expected the external resting order, received {external:?}");
        };
        assert_eq!(report.account_id, harness.account_id());
        assert_eq!(report.instrument_id, instrument.id);
        assert_eq!(report.venue_order_id, VenueOrderId::from("order-a"));
        assert_eq!(report.client_order_id, Some(ClientOrderId::from("order-a")));
        assert_eq!(report.order_status, OrderStatus::Accepted);
        assert_eq!(report.order_side, Some(OrderSide::Buy));
        assert_eq!(report.order_type, OrderType::Limit);
        assert_eq!(report.quantity, Quantity::from("2.00"));
        assert_eq!(report.price, Some(Price::from("0.600100")));
        assert_eq!(report.filled_qty, Quantity::from("0.00"));
        assert!(fills.is_empty());
        AsyncRunner::handle_exec_event(external);
        assert!(empty_cache());

        let ExecutionEvent::Account(replacement) = output.recv().await.unwrap() else {
            panic!("expected the order notice to publish replacement Cash");
        };
        assert!(!replacement.is_reported);
        assert!(!maker_ready(&harness));
        AsyncRunner::handle_exec_event(ExecutionEvent::Account(replacement));

        let mut canceled = peer.orders.lock().unwrap()["orders"][0].clone();
        canceled["status"] = "canceled".into();
        canceled["remaining_count_fp"] = "0.00".into();
        canceled["last_update_time"] = jiff::Timestamp::now().to_string().into();
        let canceled_ms = canceled["last_update_time"]
            .as_str()
            .unwrap()
            .parse::<jiff::Timestamp>()
            .unwrap()
            .as_millisecond();
        *peer.order_lookup.lock().unwrap() = Some(canceled.clone());
        *peer.orders.lock().unwrap() = json!({"orders": [canceled], "cursor": ""});
        let mut notification =
            serde_json::from_str::<Value>(include_str!("../../test_data/websocket_messages.json"))
                .unwrap()["order_canceled_unfilled"]
                .clone();
        notification["msg"]["ticker"] = instrument.id.symbol.as_str().into();
        notification["msg"]["last_updated_ts_ms"] = serde_json::json!(canceled_ms);
        let seen = peer.cutoff_reads.load(Ordering::SeqCst);
        *peer.notification.lock().unwrap() = Some(notification);
        peer.notification_ready.notify_one();
        wait_until_cutoff_after(&peer, seen).await;
        native_wait(&mut output, || {
            native_balance(&harness).locked.as_decimal().is_zero() && maker_ready(&harness)
        })
        .await;
        let mass = harness
            .exec_engine()
            .borrow()
            .get_client(&harness.client_id())
            .unwrap()
            .generate_mass_status(Some(60))
            .await
            .unwrap()
            .unwrap();
        assert!(!mass.reports_complete());
        assert!(mass.order_reports().is_empty());
        assert!(mass.fill_reports().is_empty());
        assert!(empty_cache());
        let mut engine = harness.exec_engine().borrow_mut();
        let client = engine.get_client_adapter_mut(&harness.client_id()).unwrap();
        client.disconnect().await.unwrap();
    })
    .await
    .unwrap();
}

#[allow(
    clippy::await_holding_refcell_ref,
    reason = "single-threaded test harness connects one client while applying cached accounts"
)]
#[tokio::test]
async fn startup_claimed_amend_rejects_newer_private_terms() {
    tokio::time::timeout(Duration::from_secs(18), async {
        let peer = Peer::with_timeout(None, 10).await;
        peer.market.lock().unwrap()["open_time"] = "2020-01-01T00:00:00Z".into();
        peer.market.lock().unwrap()["close_time"] = "2100-01-01T00:00:00Z".into();
        peer.balance.lock().unwrap()["balance_dollars"] = "3.0001".into();
        let instrument = bootstrap_instrument();
        resting_bootstrap(&peer, &instrument);
        let (harness, mut client, mut output, _data) = bootstrap_consumer(&peer, &instrument, true);
        let claimant = bootstrap_ownership(&harness, &instrument, false, true);
        client.start().unwrap();
        harness.register_client(Box::new(client)).unwrap();

        let queued = {
            let mut engine = harness.exec_engine().borrow_mut();
            let client = engine.get_client_adapter_mut(&harness.client_id()).unwrap();
            connect_consuming_accounts(client.as_mut(), &mut output).await
        };

        replay_bootstrap(&queued);
        let id = ClientOrderId::from("order-a");
        let cached = harness.cache().borrow().order(&id).unwrap().clone();
        let session = harness
            .cache()
            .borrow()
            .account(&harness.account_id())
            .unwrap()
            .last_event()
            .unwrap()
            .info;
        {
            let mut rows = peer.orders.lock().unwrap();
            rows["orders"][0]["yes_price_dollars"] = "0.5500".into();
            rows["orders"][0]["no_price_dollars"] = "0.4500".into();
            rows["orders"][0]["last_update_time"] = jiff::Timestamp::now().to_string().into();
        }

        let mut notice =
            serde_json::from_str::<Value>(include_str!("../../test_data/websocket_messages.json"))
                .unwrap()["order_native"]
                .clone();
        notice["msg"]["ticker"] = bootstrap_instrument().id.symbol.as_str().into();
        notice["msg"]["order_id"] = "order-a".into();
        *peer.notification.lock().unwrap() = Some(notice);
        peer.notification_ready.notify_one();
        let mut recovered = Vec::new();

        loop {
            let event = output.recv().await.unwrap();
            let observed = matches!(&event, ExecutionEvent::Account(account) if account.info != session);
            recovered.push(event);

            if observed {
                break;
            }
        }

        assert_eq!(harness.cache().borrow().order(&id).unwrap().price(), cached.price());
        let command_id = native_modify(&harness, &cached, None, Some(Price::from("0.500000")));
        native_dispatch(recovered);

        let rejected = loop {
            let _ = harness.exec_engine().borrow().get_client(&harness.client_id()).unwrap().is_connected();
            let event = tokio::select! {
                () = peer.changes.written.notified() => panic!("claimed stale terms reached the venue"),
                event = output.recv() => event.unwrap(),
            };

            if let ExecutionEvent::Order(OrderEventAny::ModifyDenied(rejected)) = &event {
                let rejected = *rejected;
                AsyncRunner::handle_exec_event(event);
                break rejected;
            }

            AsyncRunner::handle_exec_event(event);
        };

        assert_eq!(rejected.strategy_id, claimant);
        assert_eq!(rejected.causation_id, Some(command_id));
        assert_eq!(rejected.client_order_id, id);
        assert_eq!(rejected.reason.as_str(), "VALIDATION_FAILED: Kalshi order changed before admission");
        assert_eq!(peer.changes.writes.lock().unwrap().len(), 0);
        let current = harness.cache().borrow().order(&id).unwrap().clone();
        assert_eq!(current.strategy_id(), claimant);
        assert_eq!(current.price(), Some(Price::from("0.550000")));
        assert_eq!(current.quantity(), cached.quantity());
        assert_eq!(current.filled_qty(), cached.filled_qty());
        native_disconnect(&harness).await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn startup_claimed_resting_order_cancels_with_claimant() {
    claimed_resting_order_cancels_with_claimant(false).await;
}

#[tokio::test]
async fn startup_claimed_resting_order_cancel_all_with_claimant() {
    claimed_resting_order_cancels_with_claimant(true).await;
}

#[allow(
    clippy::await_holding_refcell_ref,
    reason = "single-threaded test harness drives one client and cache consumer at a time"
)]
#[tokio::test]
async fn startup_claimed_resting_order_cancel_rejection_preserves_claimant() {
    tokio::time::timeout(Duration::from_secs(15), async {
        let peer = Peer::with_timeout(None, 10).await;
        peer.balance.lock().unwrap()["balance_dollars"] = "3.0001".into();
        let instrument = bootstrap_instrument();
        resting_bootstrap(&peer, &instrument);
        let (harness, mut client, mut output, _data) = bootstrap_consumer(&peer, &instrument, true);
        let claimant = bootstrap_ownership(&harness, &instrument, false, true);
        client.start().unwrap();
        harness.register_client(Box::new(client)).unwrap();

        let queued = {
            let mut engine = harness.exec_engine().borrow_mut();
            let client = engine.get_client_adapter_mut(&harness.client_id()).unwrap();
            connect_consuming_accounts(client.as_mut(), &mut output).await
        };

        replay_bootstrap(&queued);
        let id = ClientOrderId::from("order-a");
        let cached = harness.cache().borrow().order(&id).unwrap().clone();
        assert_eq!(cached.strategy_id(), claimant);
        let now = nautilus_core::time::get_atomic_clock_realtime().get_time_ns();
        let command_id = UUID4::new();

        let mut pending = OrderPendingCancel::new(
            cached.trader_id(),
            claimant,
            instrument.id,
            id,
            Some(harness.account_id()),
            UUID4::new(),
            now,
            now,
            false,
            cached.venue_order_id(),
        );

        pending.causation_id = Some(command_id);
        AsyncRunner::handle_exec_event(ExecutionEvent::Order(OrderEventAny::PendingCancel(
            pending,
        )));
        *peer.changes.mode.lock().unwrap() = "reject".into();

        let cancel = CancelOrder::new(
            cached.trader_id(),
            Some(harness.client_id()),
            claimant,
            instrument.id,
            id,
            cached.venue_order_id(),
            command_id,
            UnixNanos::default(),
            None,
            None,
        );

        harness
            .exec_engine()
            .borrow()
            .get_client(&harness.client_id())
            .unwrap()
            .cancel_order(cancel)
            .unwrap();
        peer.changes.written.notified().await;
        let newer = jiff::Timestamp::now();
        let newer_ms = newer.as_millisecond();
        let newer_ns = nautilus_core::datetime::try_datetime_to_unix_nanos(newer).unwrap();
        peer.orders.lock().unwrap()["orders"][0]["fill_count_fp"] = "0.25".into();
        peer.orders.lock().unwrap()["orders"][0]["remaining_count_fp"] = "1.75".into();
        peer.orders.lock().unwrap()["orders"][0]["last_update_time"] = newer.to_string().into();
        let fixtures: Value =
            serde_json::from_str(include_str!("../../test_data/rest_responses.json")).unwrap();
        let mut fill = fixtures["fills"]["fills"][0].clone();
        fill["fill_id"] = "fill-c".into();
        fill["trade_id"] = "fill-c".into();
        fill["order_id"] = "order-a".into();
        fill["ticker"] = instrument.id.symbol.as_str().into();
        fill["market_ticker"] = instrument.id.symbol.as_str().into();
        fill["book_side"] = "bid".into();
        fill["outcome_side"] = "yes".into();
        fill["count_fp"] = "0.25".into();
        fill["yes_price_dollars"] = "0.6001".into();
        fill["no_price_dollars"] = "0.3999".into();
        fill["created_time"] = newer.to_string().into();
        fill["fee_cost"] = "0.000075".into();
        *peer.fills.lock().unwrap() = json!({"fills": [fill], "cursor": ""});
        let mut position = fixtures["positions"]["market_positions"][0].clone();
        position["ticker"] = instrument.id.symbol.as_str().into();
        position["position_fp"] = "0.25".into();
        position["last_updated_ts"] = newer.to_string().into();
        *peer.positions.lock().unwrap() =
            json!({"market_positions": [position], "event_positions": [], "cursor": ""});
        peer.balance.lock().unwrap()["balance_dollars"] = "2.8500".into();
        let mut notification =
            serde_json::from_str::<Value>(include_str!("../../test_data/websocket_messages.json"))
                .unwrap()["order_newer_fill"]
                .clone();
        notification["msg"]["last_updated_ts_ms"] = serde_json::json!(newer_ms);
        *peer.notification.lock().unwrap() = Some(notification);

        peer.notification_ready.notify_one();
        let mut queued = Vec::new();

        loop {
            match output.recv().await.unwrap() {
                ExecutionEvent::Account(state) => {
                    AsyncRunner::handle_exec_event(ExecutionEvent::Account(state));
                    let events = std::mem::take(&mut queued);
                    replay_bootstrap(&events);

                    if harness.cache().borrow().order(&id).unwrap().ts_last() == newer_ns {
                        break;
                    }
                }
                event => queued.push(event),
            }
        }

        peer.changes.ack_gate.add_permits(1);

        let rejected = loop {
            let event = output.recv().await.unwrap();
            if let ExecutionEvent::Order(OrderEventAny::CancelRejected(rejected)) = event {
                AsyncRunner::handle_exec_event(ExecutionEvent::Order(
                    OrderEventAny::CancelRejected(rejected),
                ));
                break rejected;
            }

            AsyncRunner::handle_exec_event(event);
        };

        assert_eq!(rejected.client_order_id, id);
        assert_eq!(rejected.strategy_id, claimant);
        assert_eq!(rejected.causation_id, Some(command_id));
        assert_eq!(rejected.venue_order_id, cached.venue_order_id());
        assert_eq!(
            rejected.ts_event,
            nautilus_core::datetime::try_datetime_to_unix_nanos(newer).unwrap()
        );
        assert_eq!(
            harness.cache().borrow().order(&id).unwrap().ts_last(),
            rejected.ts_event
        );
        assert_eq!(
            harness.cache().borrow().order(&id).unwrap().status(),
            OrderStatus::PartiallyFilled
        );
        let mut engine = harness.exec_engine().borrow_mut();
        let client = engine.get_client_adapter_mut(&harness.client_id()).unwrap();
        client.disconnect().await.unwrap();
    })
    .await
    .unwrap();
}

#[allow(
    clippy::await_holding_refcell_ref,
    reason = "single-threaded test harness drives one client and cache consumer at a time"
)]
async fn claimed_resting_order_cancels_with_claimant(cancel_all: bool) {
    tokio::time::timeout(Duration::from_secs(15), async {
        let peer = Peer::new(None).await;
        peer.balance.lock().unwrap()["balance_dollars"] = "3.0001".into();
        let instrument = bootstrap_instrument();
        resting_bootstrap(&peer, &instrument);
        let (harness, mut client, mut output, _data) = bootstrap_consumer(&peer, &instrument, true);
        let claimant = bootstrap_ownership(&harness, &instrument, false, true);
        client.start().unwrap();
        harness.register_client(Box::new(client)).unwrap();

        let queued = {
            let mut engine = harness.exec_engine().borrow_mut();
            let client = engine.get_client_adapter_mut(&harness.client_id()).unwrap();
            connect_consuming_accounts(client.as_mut(), &mut output).await
        };

        replay_bootstrap(&queued);
        let id = ClientOrderId::from("order-a");
        let cached = harness.cache().borrow().order(&id).unwrap().clone();
        assert_eq!(cached.strategy_id(), claimant);
        assert_eq!(cached.status(), OrderStatus::Accepted);
        assert_eq!(cached.venue_order_id(), Some(VenueOrderId::from("order-a")));

        if cancel_all {
            peer.batches.ack_gate.add_permits(1);

            let cancel = CancelAllOrders::new(
                cached.trader_id(),
                Some(harness.client_id()),
                claimant,
                instrument.id,
                None,
                UUID4::new(),
                UnixNanos::default(),
                None,
                None,
            );

            harness
                .exec_engine()
                .borrow()
                .get_client(&harness.client_id())
                .unwrap()
                .cancel_all_orders(cancel)
                .unwrap();
        } else {
            peer.changes.ack_gate.add_permits(1);

            let cancel = CancelOrder::new(
                cached.trader_id(),
                Some(harness.client_id()),
                claimant,
                instrument.id,
                id,
                cached.venue_order_id(),
                UUID4::new(),
                UnixNanos::default(),
                None,
                None,
            );

            harness
                .exec_engine()
                .borrow()
                .get_client(&harness.client_id())
                .unwrap()
                .cancel_order(cancel)
                .unwrap();
        }

        native_wait(&mut output, || {
            native_status(&harness, id) == OrderStatus::Canceled && maker_ready(&harness)
        })
        .await;

        if cancel_all {
            assert_eq!(peer.batches.writes.lock().unwrap().len(), 1);
        } else {
            assert_eq!(peer.changes.writes.lock().unwrap().len(), 1);
        }

        assert!(peer.orders.lock().unwrap()["orders"][0]["status"] == "canceled");
        let mut engine = harness.exec_engine().borrow_mut();
        let client = engine.get_client_adapter_mut(&harness.client_id()).unwrap();
        client.disconnect().await.unwrap();
    })
    .await
    .unwrap();
}

#[allow(
    clippy::await_holding_refcell_ref,
    reason = "single-threaded test harness drives one client and cache consumer at a time"
)]
#[tokio::test]
async fn startup_retries_cached_position_mismatch() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let mut peer = Peer::with_timeout(None, 10).await;
        peer.config.ws_timeout_secs = 10;
        let instrument = bootstrap_instrument();
        let (harness, mut client, mut output, _data) =
            bootstrap_consumer(&peer, &instrument, false);
        bootstrap_opening_position(&harness, &instrument, OrderSide::Buy, "OPEN-001".into());
        filled_bootstrap(&peer, &instrument, false, [Decimal::ZERO; 2]);
        peer.positions.lock().unwrap()["market_positions"][0]["position_fp"] = "0.25".into();
        let positions = Arc::clone(&peer.positions);
        let position_read = Arc::clone(&peer.position_read);
        let update = tokio::spawn(async move {
            position_read.notified().await;
            positions.lock().unwrap()["market_positions"][0]["position_fp"] = "1.00".into();
        });

        client.start().unwrap();
        harness.register_client(Box::new(client)).unwrap();

        let queued = {
            let mut engine = harness.exec_engine().borrow_mut();
            let client = engine.get_client_adapter_mut(&harness.client_id()).unwrap();
            connect_consuming_accounts(client.as_mut(), &mut output).await
        };

        replay_bootstrap(&queued);
        assert!(
            harness
                .exec_engine()
                .borrow()
                .get_client(&harness.client_id())
                .unwrap()
                .is_connected()
        );
        update.await.unwrap();
        let mut engine = harness.exec_engine().borrow_mut();
        let client = engine.get_client_adapter_mut(&harness.client_id()).unwrap();
        client.disconnect().await.unwrap();
    })
    .await
    .unwrap();
}

#[rstest]
#[case::older_balance(true)]
#[case::same_second(false)]
#[tokio::test]
async fn cold_recovery_applies_fills_that_land_during_collection(#[case] stale: bool) {
    tokio::time::timeout(Duration::from_secs(15), async {
        let mut peer = Peer::with_timeout(None, 10).await;
        peer.config.ws_timeout_secs = 10;
        peer.market.lock().unwrap()["close_time"] = "2100-01-01T00:00:00Z".into();
        peer.limits.lock().unwrap()["usage_tier"] = "expert".into();
        let instrument = bootstrap_instrument();
        let (harness, mut client, mut output, _data) =
            bootstrap_consumer(&peer, &instrument, false);
        peer.cutoff_gate
            .forget_permits(peer.cutoff_gate.available_permits());

        let mut fills = Vec::new();
        let total = Money::from_decimal_exact(dec("0.5501"), Currency::USD()).unwrap();
        let balances = vec![AccountBalance::new(
            total,
            Money::from_decimal_exact(dec("0.4500"), Currency::USD()).unwrap(),
            Money::from_decimal_exact(dec("0.1001"), Currency::USD()).unwrap(),
        )];

        {
            let connect = client.connect();
            tokio::pin!(connect);
            tokio::select! {
                result = &mut connect => panic!("connect returned before collection: {result:?}"),
                () = peer.cutoff_read.notified() => {},
            }

            let fill_second = filled_cash_bootstrap(&peer, &instrument);
            let balance_second = fill_second - i64::from(stale);
            {
                let mut balance = peer.balance.lock().unwrap();
                balance["balance_dollars"] = "0.5501".into();
                balance["updated_ts"] = balance_second.into();
            }

            peer.cutoff_gate.add_permits(1);

            loop {
                tokio::select! {
                    biased;
                    result = &mut connect => {
                        assert_eq!(peer.balance_reads.load(Ordering::SeqCst), 1);
                        if stale {
                            assert!(result.unwrap_err().to_string().contains("predates a recovered fill"));
                            assert!(harness.cache().borrow().account(&peer.config.account_id).is_none());
                            assert!(peer.submissions.writes.lock().unwrap().is_empty());
                            return;
                        }
                        result.unwrap();
                        break;
                    }
                    event = output.recv() => match event.unwrap() {
                        ExecutionEvent::Report(ExecutionReport::Fill(fill)) => fills.push(fill.trade_id),
                        event @ ExecutionEvent::Account(_) => {
                            std::future::poll_fn(|cx| {
                                assert!(connect.as_mut().poll(cx).is_pending());
                                Poll::Ready(())
                            }).await;
                            let state = account(event, harness.cache());
                            assert!(!stale);
                            assert!(state.is_reported);
                            assert_eq!(state.balances, balances);
                            assert_eq!(dec(state.info.as_ref().unwrap().get("kalshi_unsettled_reservations").unwrap().as_str().unwrap()), dec("0.4500"));
                            assert_eq!(state.ts_event.as_seconds(), u64::try_from(balance_second).unwrap());
                        }
                        _ => {}
                    }
                }
            }
        }

        assert_eq!(fills, vec![TradeId::from("fill-a"), TradeId::from("fill-b")]);
        assert!(client.is_connected());

        let order = native_order(&harness, "cold-recovery-order", OrderSide::Buy, false);
        harness
            .cache()
            .borrow_mut()
            .add_order(order.clone(), None, Some(harness.client_id()), false)
            .unwrap();
        let cmd = SubmitOrder::from_order(
            &order,
            harness.trader_id(),
            Some(harness.client_id()),
            None,
            UUID4::new(),
            UnixNanos::default(),
        );
        client.submit_order(cmd).unwrap();
        peer.submissions.written.notified().await;

        {
            let writes = peer.submissions.writes.lock().unwrap();
            assert_eq!(writes.len(), 1);
            assert_eq!(writes[0]["client_order_id"], "cold-recovery-order");
        }

        client.disconnect().await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn cold_recovery_checks_cash_until_the_account_is_cached() {
    tokio::time::timeout(Duration::from_secs(15), async {
        let peer = Peer::with_timeout(None, 10).await;
        peer.limits.lock().unwrap()["usage_tier"] = "expert".into();
        peer.balance.lock().unwrap()["updated_ts"] = (jiff::Timestamp::now().as_second() - 1).into();
        let instrument = bootstrap_instrument();
        let (harness, mut client, mut output, _data) =
            bootstrap_consumer(&peer, &instrument, false);
        peer.cutoff_gate
            .forget_permits(peer.cutoff_gate.available_permits());

        {
            let connect = client.connect();
            tokio::pin!(connect);
            tokio::select! {
                result = &mut connect => panic!("connect completed before recovery collection: {result:?}"),
                () = peer.cutoff_read.notified() => {},
            }
            let next_pass = peer.cutoff_read.notified();
            tokio::pin!(next_pass);
            next_pass.as_mut().enable();
            peer.cutoff_gate.add_permits(1);

            let initial = tokio::select! {
                result = &mut connect => panic!("connect completed before account observation: {result:?}"),
                event = output.recv() => event.unwrap(),
            };
            assert!(matches!(&initial, ExecutionEvent::Account(state) if state.info.is_some()));

            let fill_second = filled_cash_bootstrap(&peer, &instrument);
            let fill = peer.fills.lock().unwrap()["fills"][1].clone();
            let timestamp: jiff::Timestamp = fill["created_time"].as_str().unwrap().parse().unwrap();
            *peer.notification.lock().unwrap() = Some(json!({"type": "fill", "msg": {
                "trade_id": fill["trade_id"],
                "order_id": fill["order_id"],
                "market_ticker": instrument.id.symbol.as_str(),
                "subaccount_number": 0,
                "exchange_index": 3,
                "ts_ms": timestamp.as_millisecond(),
            }}));
            peer.notification_ready.notify_one();
            tokio::select! {
                result = &mut connect => panic!("connect completed before account observation: {result:?}"),
                () = &mut next_pass => {},
            }

            peer.cutoff_gate.add_permits(1);
            // Withhold the original event until the worker has recorded the later fill.
            loop {
                tokio::select! {
                    result = &mut connect => {
                        let error = result.unwrap_err();
                        assert!(error.to_string().contains("predates a recovered fill"), "{error:#}");
                        break;
                    }
                    event = output.recv() => assert!(!matches!(event.unwrap(), ExecutionEvent::Account(state) if state.is_reported)),
                }
            }
            assert!(matches!(initial, ExecutionEvent::Account(state) if state.ts_event.as_seconds() < u64::try_from(fill_second).unwrap()));
            assert_eq!(peer.balance_reads.load(Ordering::SeqCst), 1);
        }

        assert!(!client.is_connected());
        assert!(harness.cache().borrow().account(&peer.config.account_id).is_none());
        client.disconnect().await.unwrap();
    })
    .await
    .unwrap();
}

#[rstest]
#[tokio::test]
async fn startup_rejects_cold_open_position_without_readiness_timeout(
    #[values("0.75", "-0.75")] net: &str,
    #[values(false, true)] cached_order: bool,
) {
    tokio::time::timeout(Duration::from_secs(15), async {
        let mut peer = Peer::new(None).await;
        peer.config.ws_timeout_secs = 10;
        let instrument = bootstrap_instrument();
        let fixtures: Value =
            serde_json::from_str(include_str!("../../test_data/rest_responses.json")).unwrap();
        let mut position = fixtures["positions"]["market_positions"][0].clone();
        position["ticker"] = instrument.id.symbol.as_str().into();
        position["position_fp"] = net.into();
        *peer.positions.lock().unwrap() =
            json!({"market_positions": [position], "event_positions": [], "cursor": ""});
        let (harness, mut client, _output, _data) = bootstrap_consumer(&peer, &instrument, false);
        if cached_order {
            bootstrap_ownership(&harness, &instrument, true, false);
            let mut source = fixtures["order"]["order"].clone();
            source["ticker"] = instrument.id.symbol.as_str().into();
            source["client_order_id"] = "order-a".into();
            source["book_side"] = "bid".into();
            source["outcome_side"] = "yes".into();
            source["status"] = "resting".into();
            source["fill_count_fp"] = "0.00".into();
            source["remaining_count_fp"] = "0.75".into();
            source["initial_count_fp"] = "0.75".into();
            source["yes_price_dollars"] = "0.6004".into();
            source["no_price_dollars"] = "0.3996".into();
            *peer.order_lookup.lock().unwrap() = Some(source.clone());
            *peer.orders.lock().unwrap() = json!({"orders": [source], "cursor": ""});
        }

        let error = tokio::time::timeout(Duration::from_secs(8), client.connect())
            .await
            .expect("cold position recovery waited for the connection timeout")
            .unwrap_err();
        assert_eq!(
            error.to_string(),
            "KALSHI_OPENING_CONTEXT_REQUIRED: position cycle lacks cached opening authority; restore complete cached orders and positions"
        );
        assert!(!client.is_connected());
    })
    .await
    .unwrap();
}

#[rstest]
#[case::long(false)]
#[case::short(true)]
#[tokio::test]
async fn startup_rejects_unrecoverable_filled_order_without_readiness_timeout(#[case] short: bool) {
    tokio::time::timeout(Duration::from_secs(15), async {
        let mut peer = Peer::new(None).await;
        peer.config.ws_timeout_secs = 10;
        let instrument = bootstrap_instrument();
        let (_harness, mut client, _output, _data) = bootstrap_consumer(&peer, &instrument, false);
        filled_bootstrap(&peer, &instrument, short, [Decimal::ZERO; 2]);
        peer.orders.lock().unwrap()["orders"][0]["status"] = "canceled".into();

        let error = tokio::time::timeout(Duration::from_secs(8), client.connect())
            .await
            .expect("missing order authority waited for the connection timeout")
            .unwrap_err();
        assert_eq!(error.to_string(), "KALSHI_ORDER_CONTEXT_REQUIRED: filled quantity lacks command metadata; restore persisted orders");
        assert!(!client.is_connected());
    }).await.unwrap();
}

const STARTUP_POSITION_CONTEXT_REQUIRED: &str = "KALSHI_OPENING_CONTEXT_REQUIRED: position cycle lacks cached opening authority; restore complete cached orders and positions";
const STARTUP_ORDER_CONTEXT_REQUIRED: &str = "KALSHI_ORDER_CONTEXT_REQUIRED: filled quantity lacks command metadata; restore persisted orders";

fn assert_startup_trace(trace: &StartupWireTrace, passes: usize, balances: usize) {
    let ordinary = [
        "/historical/cutoff",
        "/portfolio/orders",
        "/historical/orders",
        "/portfolio/orders",
        "/portfolio/fills",
        "/historical/fills",
        "/portfolio/positions",
    ];
    let requests: Vec<_> = trace
        .requests
        .iter()
        .filter_map(|line| {
            let mut parts = line.split_whitespace();
            let method = parts.next().unwrap();
            let target = parts.next().unwrap();
            assert_eq!(method, "GET", "unexpected venue write: {line}");
            let path = target.split('?').next().unwrap();
            match path {
                "/account/limits" | "/account/endpoint_costs" => None,
                _ => Some((method, target, path)),
            }
        })
        .collect();
    assert_eq!(
        (requests.len(), trace.balances),
        (passes * 7 + balances, balances),
        "recovery GETs and balance GETs: {requests:?}"
    );
    let (execution, opening) = requests.split_at(passes * ordinary.len());
    for &(_, target, path) in opening {
        assert_eq!(path, "/portfolio/balance");
        assert_eq!(query_value(target, "exchange_index"), Some("3"));
        assert_eq!(query_value(target, "subaccount"), Some("0"));
    }
    for pass in execution.chunks_exact(ordinary.len()) {
        for (index, (&(method, target, path), expected)) in pass.iter().zip(ordinary).enumerate() {
            assert_eq!((method, path), ("GET", expected), "{target}");
            assert_eq!(query_value(target, "ticker"), None, "{target}");
            assert_eq!(query_value(target, "order_id"), None, "{target}");
            assert_eq!(
                query_value(target, "status"),
                (index == 3).then_some("resting"),
                "{target}"
            );
            if path.starts_with("/portfolio/") {
                assert_eq!(query_value(target, "exchange_index"), Some("3"), "{target}");
            }
            if path != "/historical/cutoff" {
                assert_eq!(query_value(target, "subaccount"), Some("0"), "{target}");
            }
        }
    }
}

fn startup_trace(peer: &Peer) -> StartupWireTrace {
    StartupWireTrace {
        requests: peer.scoped_positions.request_lines.lock().unwrap().clone(),
        balances: peer.balance_reads.load(Ordering::SeqCst),
    }
}

fn capture_startup_trace(peer: &Peer) -> tokio::sync::oneshot::Receiver<StartupWireTrace> {
    let (capture, captured) = tokio::sync::oneshot::channel();
    assert!(
        peer.scoped_positions
            .balance_trace
            .lock()
            .unwrap()
            .replace(capture)
            .is_none()
    );
    captured
}

async fn startup_recovery_peer() -> Peer {
    let mut peer = Peer::with_timeout(None, 10).await;
    peer.config.ws_timeout_secs = 10;
    peer.balance.lock().unwrap()["updated_ts"] = jiff::Timestamp::now().as_second().into();
    let mut limits = peer.limits.lock().unwrap();
    limits["usage_tier"] = "expert".into();
    limits["read"] = json!({"refill_rate": 1000, "bucket_capacity": 3000});
    drop(limits);
    peer
}

fn startup_position(peer: &Peer, instrument: InstrumentId, net: &str, ts: jiff::Timestamp) {
    let mut row = scoped_position(instrument.symbol.as_str(), net);
    row["last_updated_ts"] = ts.to_string().into();
    let cost = (dec(net).abs() * dec("0.6000")).to_string();
    row["total_traded_dollars"] = cost.clone().into();
    row["market_exposure_dollars"] = cost.into();
    *peer.positions.lock().unwrap() = position_page(vec![row], "");
}

fn startup_maker(
    peer: &Peer,
    instrument: InstrumentId,
    created: jiff::Timestamp,
    fills: &[(&str, &str, jiff::Timestamp)],
) {
    let fixture: Value =
        serde_json::from_str(include_str!("../../test_data/rest_responses.json")).unwrap();
    let filled: Decimal = fills.iter().map(|(_, qty, _)| dec(qty)).sum();
    let leaves = dec("0.75") - filled;
    let updated = fills.last().map_or(created, |(_, _, ts)| *ts);
    let ticker = instrument.symbol.as_str();
    let mut order = fixture["order"]["order"].clone();
    order["ticker"] = ticker.into();
    order["client_order_id"] = "".into();
    order["book_side"] = "bid".into();
    order["outcome_side"] = "yes".into();
    order["status"] = if leaves.is_zero() {
        "executed"
    } else {
        "resting"
    }
    .into();
    order["initial_count_fp"] = "0.75".into();
    order["fill_count_fp"] = filled.to_string().into();
    order["remaining_count_fp"] = leaves.to_string().into();
    order["yes_price_dollars"] = "0.6000".into();
    order["no_price_dollars"] = "0.4000".into();
    order["created_time"] = created.to_string().into();
    order["last_update_time"] = updated.to_string().into();
    *peer.orders.lock().unwrap() = json!({"orders": [order], "cursor": ""});

    let fills: Vec<_> = fills
        .iter()
        .map(|(id, qty, ts)| {
            let mut fill = fixture["fills"]["fills"][0].clone();
            fill["fill_id"] = (*id).into();
            fill["trade_id"] = (*id).into();
            fill["ticker"] = ticker.into();
            fill["market_ticker"] = ticker.into();
            fill["book_side"] = "bid".into();
            fill["outcome_side"] = "yes".into();
            fill["count_fp"] = (*qty).into();
            fill["yes_price_dollars"] = "0.6000".into();
            fill["no_price_dollars"] = "0.4000".into();
            fill["fee_cost"] = "0.00".into();
            fill["is_taker"] = false.into();
            fill["created_time"] = ts.to_string().into();
            fill["ts"] = ts.as_second().into();
            fill
        })
        .collect();
    *peer.fills.lock().unwrap() = json!({"fills": fills, "cursor": ""});
}

#[allow(
    clippy::await_holding_refcell_ref,
    reason = "the startup harness applies account events while execution reports wait for replay"
)]
async fn recover_startup_maker(initial_partial: bool, notify: bool, account_queries: bool) {
    let peer = startup_recovery_peer().await;
    let instrument = bootstrap_instrument();
    let (harness, mut client, mut output, _data) = bootstrap_consumer(&peer, &instrument, false);
    client.on_instrument(instrument.clone().into());
    let (position_requested, send_position) = peer.park_next_position_response();

    let early = jiff::Timestamp::now();
    let created = early
        .checked_sub(jiff::SignedDuration::from_secs(1))
        .unwrap();
    let mut fills = Vec::new();
    if initial_partial {
        fills.push(("fill-a", "0.25", early));
    }
    startup_maker(&peer, instrument.id, created, &fills);
    if notify {
        peer.cutoff_gate
            .forget_permits(peer.cutoff_gate.available_permits());
        peer.cutoff_gate.add_permits(1);
    }
    let expected_filled = if initial_partial { "0.75" } else { "0.50" };
    let expected_leaves = if initial_partial { "0.00" } else { "0.25" };

    client.start().unwrap();
    harness.register_client(Box::new(client)).unwrap();
    let queued = {
        let mut engine = harness.exec_engine().borrow_mut();
        let client = engine.get_client_adapter_mut(&harness.client_id()).unwrap();
        let change_at_position_read = async {
            position_requested.await.unwrap();
            // Distinct trade IDs share a timestamp in the two-partial fixture
            let fill_ts = if initial_partial {
                early
            } else {
                jiff::Timestamp::now()
            };
            fills.push(("fill-b", "0.50", fill_ts));
            if notify {
                let mut update = peer.orders.lock().unwrap()["orders"][0].clone();
                update["fill_count_fp"] = "0.50".into();
                update["remaining_count_fp"] = "0.25".into();
                update["last_updated_ts_ms"] = fill_ts.as_millisecond().into();
                *peer.notification.lock().unwrap() =
                    Some(json!({"type": "user_order", "msg": update}));
                peer.notification_ready.notify_one();
                peer.scoped_positions.notice_sent.notified().await;
            } else {
                startup_maker(&peer, instrument.id, created, &fills);
            }
            startup_position(
                &peer,
                instrument.id,
                expected_filled,
                jiff::Timestamp::now(),
            );
            peer.balance.lock().unwrap()["updated_ts"] = fill_ts.as_second().into();

            assert_startup_trace(&startup_trace(&peer), 1, 0);
            let (recollection_requested, send_recollection) = peer.park_next_position_response();
            send_position.send(()).unwrap();
            if notify {
                wait_until_cutoff_after(&peer, 1).await;
                assert_eq!(peer.balance_reads.load(Ordering::SeqCst), 0);
                startup_maker(&peer, instrument.id, created, &fills);
                peer.cutoff_gate.add_permits(1);
            }
            recollection_requested.await.unwrap();
            // An independently due periodic tick can run as soon as the worker finishes startup
            let captured = capture_startup_trace(&peer);
            send_recollection.send(()).unwrap();
            captured.await.unwrap()
        };
        let (trace, queued) = tokio::time::timeout(Duration::from_secs(9), async {
            tokio::join!(
                change_at_position_read,
                connect_consuming_accounts(client.as_mut(), &mut output)
            )
        })
        .await
        .expect("startup maker fill recovery timed out");
        assert_startup_trace(&trace, 2, 1);
        queued
    };

    let expected_fills: Vec<_> = fills
        .iter()
        .map(|(id, qty, _)| (TradeId::from(*id), Quantity::from(*qty)))
        .collect();
    let reported: Vec<_> = queued
        .iter()
        .filter_map(|event| match event {
            ExecutionEvent::Report(ExecutionReport::Fill(fill)) => {
                Some((fill.trade_id, fill.last_qty))
            }
            ExecutionEvent::Order(OrderEventAny::Filled(fill)) => {
                Some((fill.trade_id, fill.last_qty))
            }
            _ => None,
        })
        .collect();
    assert_eq!(reported, expected_fills);
    replay_bootstrap(&queued);
    let connected = || {
        harness
            .exec_engine()
            .borrow()
            .get_client(&harness.client_id())
            .unwrap()
            .is_connected()
    };
    wait_until_async(|| async { connected() }, Duration::from_secs(3)).await;
    assert!(connected());
    {
        let cache = harness.cache().borrow();
        let account = cache.account(&peer.config.account_id).unwrap();
        assert_eq!(
            account.last_event().unwrap().balances[0].total.as_decimal(),
            dec("1.0001"),
        );
        let order = cache.order_ref(&ClientOrderId::from("order-a")).unwrap();
        assert_eq!(order.order_side(), OrderSide::Buy);
        assert_eq!(order.filled_qty(), Quantity::from(expected_filled));
        assert_eq!(order.leaves_qty(), Quantity::from(expected_leaves));
        let applied: Vec<_> = order
            .events()
            .into_iter()
            .filter_map(|event| match event {
                OrderEventAny::Filled(fill) => Some((fill.trade_id, fill.last_qty)),
                _ => None,
            })
            .collect();
        assert_eq!(applied, expected_fills);
        let positions = cache.positions_open(
            None,
            Some(&instrument.id),
            None,
            Some(&peer.config.account_id),
            None,
        );
        assert_eq!(positions.len(), 1);
        assert_eq!(positions[0].signed_decimal_qty(), dec(expected_filled));
    }

    if account_queries {
        for _ in 0..8 {
            query_native_account(&harness);
        }
        let mut notice = peer.orders.lock().unwrap()["orders"][0].clone();
        notice["last_updated_ts_ms"] = fills.last().unwrap().2.as_millisecond().into();
        *peer.notification.lock().unwrap() = Some(json!({"type": "user_order", "msg": notice}));
        peer.notification_ready.notify_one();
        let cutoff = peer.cutoff_reads.load(Ordering::SeqCst);
        peer.cutoff_gate.add_permits(1);
        let events = native_wait(&mut output, || {
            peer.cutoff_reads.load(Ordering::SeqCst) > cutoff && connected()
        })
        .await;
        assert!(
            events
                .iter()
                .all(|event| !matches!(event, OrderEventAny::Filled(_)))
        );
        assert_eq!(peer.balance_reads.load(Ordering::SeqCst), 1);
    }
    native_disconnect(&harness).await;
}

#[tokio::test]
async fn startup_recovers_maker_fill_after_fill_selection_without_ws() {
    recover_startup_maker(false, false, false).await;
}

#[tokio::test]
async fn startup_recovers_second_partial_after_fill_selection_without_ws() {
    recover_startup_maker(true, false, false).await;
}

#[tokio::test]
async fn startup_recovers_queued_notice_with_delayed_maker_detail() {
    recover_startup_maker(false, true, false).await;
}

#[rstest]
#[case::later(1, 0, "0.50")]
#[case::equal(0, 0, "0.50")]
#[case::regressing(-2, -1, "0.50")]
#[case::changed_quantity(-2, 1, "0.75")]
#[tokio::test]
async fn startup_later_fill_cannot_explain_observed_opening(
    #[case] fill_offset: i64,
    #[case] position_offset: i64,
    #[case] net: &str,
) {
    let peer = startup_recovery_peer().await;
    let instrument = bootstrap_instrument();
    let (harness, mut client, mut output, _data) = bootstrap_consumer(&peer, &instrument, false);
    client.on_instrument(instrument.clone().into());
    let created = jiff::Timestamp::now();
    startup_maker(&peer, instrument.id, created, &[]);
    peer.cutoff_gate
        .forget_permits(peer.cutoff_gate.available_permits());
    peer.cutoff_gate.add_permits(1);
    let (requested, respond) = peer.park_next_position_response();

    let recollect = async {
        requested.await.unwrap();
        let observed = jiff::Timestamp::now();
        let at = |millis| {
            observed
                .checked_add(jiff::SignedDuration::from_millis(millis))
                .unwrap()
        };
        startup_position(&peer, instrument.id, "0.50", observed);
        respond.send(()).unwrap();
        wait_until_cutoff_after(&peer, 1).await;
        let fill_time = if fill_offset > 0 {
            jiff::Timestamp::now()
        } else {
            at(fill_offset)
        };
        startup_maker(
            &peer,
            instrument.id,
            created,
            &[("new-fill", net, fill_time)],
        );
        startup_position(&peer, instrument.id, net, at(position_offset));
        peer.cutoff_gate.add_permits(1);
    };
    let connect = async {
        tokio::select! {
            result = client.connect() => result,
            event = output.recv() => panic!("unresolved opening published {event:?}"),
        }
    };
    let (result, ()) = tokio::time::timeout(Duration::from_secs(9), async {
        tokio::join!(connect, recollect)
    })
    .await
    .expect("startup exceeded the fixture deadline");
    assert_eq!(
        result.unwrap_err().to_string(),
        STARTUP_POSITION_CONTEXT_REQUIRED
    );
    assert_startup_trace(&startup_trace(&peer), 2, 0);
    assert!(!client.is_connected());
    assert!(output.try_recv().is_err());
    let cache = harness.cache().borrow();
    assert!(cache.account(&peer.config.account_id).is_none());
    assert!(cache.orders(None, None, None, None, None).is_empty());
    assert!(cache.positions(None, None, None, None, None).is_empty());
}

#[tokio::test]
async fn startup_requires_a_proof_for_every_observed_opening() {
    let peer = startup_recovery_peer().await;
    let instrument = bootstrap_instrument();
    let mut omitted = instrument.clone();
    omitted.id = parse_instrument_id(SECOND_SCOPE_TICKER).unwrap();
    omitted.raw_symbol = omitted.id.symbol;
    let (harness, mut client, mut output, _data) = bootstrap_consumer(&peer, &instrument, false);
    harness
        .cache()
        .borrow_mut()
        .add_instrument(omitted.clone().into())
        .unwrap();
    client.on_instrument(omitted.clone().into());
    let created = jiff::Timestamp::now();
    startup_maker(&peer, instrument.id, created, &[]);
    peer.cutoff_gate
        .forget_permits(peer.cutoff_gate.available_permits());
    peer.cutoff_gate.add_permits(1);
    let (first, respond) = peer.park_next_position_response();

    let schedule = async {
        first.await.unwrap();
        let observed = jiff::Timestamp::now();
        let fill_time = observed
            .checked_sub(jiff::SignedDuration::from_millis(1))
            .unwrap();
        startup_position(&peer, instrument.id, "0.50", observed);
        let mut other = scoped_position(omitted.id.symbol.as_str(), "-0.75");
        other["last_updated_ts"] = observed.to_string().into();
        peer.positions.lock().unwrap()["market_positions"]
            .as_array_mut()
            .unwrap()
            .push(other);
        respond.send(()).unwrap();
        wait_until_cutoff_after(&peer, 1).await;
        startup_maker(
            &peer,
            instrument.id,
            created,
            &[("earlier-fill", "0.50", fill_time)],
        );
        startup_position(&peer, instrument.id, "0.50", observed);
        peer.cutoff_gate.add_permits(1);
    };
    let trace = reject_startup_context(
        &peer,
        &harness,
        &mut client,
        &mut output,
        STARTUP_POSITION_CONTEXT_REQUIRED,
        schedule,
    )
    .await;
    assert_omitted_opening_trace(trace, omitted.id, 1);
}

#[tokio::test]
async fn startup_retains_first_opening_through_an_independent_cash_error() {
    let peer = startup_recovery_peer().await;
    let instrument = bootstrap_instrument();
    let (harness, mut client, mut output, _data) = bootstrap_consumer(&peer, &instrument, false);
    let created = jiff::Timestamp::now();
    startup_maker(&peer, instrument.id, created, &[]);
    peer.cutoff_gate
        .forget_permits(peer.cutoff_gate.available_permits());
    peer.cutoff_gate.add_permits(2);
    let (first, respond) = peer.park_next_position_response();

    let schedule = async {
        first.await.unwrap();
        let observed = jiff::Timestamp::now();
        startup_position(&peer, instrument.id, "0.50", observed);
        let (second, respond_second) = peer.park_next_position_response();
        respond.send(()).unwrap();
        second.await.unwrap();
        let later_fill = jiff::Timestamp::now();
        let new_position = later_fill
            .checked_add(jiff::SignedDuration::from_millis(1))
            .unwrap();
        startup_position(&peer, instrument.id, "0.75", new_position);
        assert_startup_trace(&startup_trace(&peer), 2, 0);
        peer.balance.lock().unwrap()["balance_dollars"] = "-1.0000".into();
        startup_maker(
            &peer,
            instrument.id,
            created,
            &[("later-fill", "0.75", later_fill)],
        );
        respond_second.send(()).unwrap();
    };
    let trace = reject_startup_context(
        &peer,
        &harness,
        &mut client,
        &mut output,
        STARTUP_POSITION_CONTEXT_REQUIRED,
        schedule,
    )
    .await;
    assert_startup_trace(&trace, 2, 0);
}

#[tokio::test]
async fn startup_reconnect_preserves_unresolved_opening_with_order_only_seed() {
    let peer = startup_recovery_peer().await;
    let instrument = bootstrap_instrument();
    let (harness, mut client, mut output, _data) = bootstrap_consumer(&peer, &instrument, false);
    let strategy = bootstrap_ownership(&harness, &instrument, true, false);
    let canceled = nautilus_model::events::OrderCanceled::new(
        harness.trader_id(),
        strategy,
        instrument.id,
        ClientOrderId::from("order-a"),
        UUID4::new(),
        UnixNanos::from(2),
        UnixNanos::from(2),
        false,
        Some(VenueOrderId::from("order-a")),
        Some(harness.account_id()),
        None,
    );
    harness
        .cache()
        .borrow_mut()
        .update_order(&OrderEventAny::Canceled(canceled))
        .unwrap();
    startup_position(&peer, instrument.id, "0.75", jiff::Timestamp::now());
    let trace = reject_startup_context(
        &peer,
        &harness,
        &mut client,
        &mut output,
        STARTUP_POSITION_CONTEXT_REQUIRED,
        async {},
    )
    .await;
    assert_startup_trace(&trace, 2, 0);

    peer.scoped_positions.request_lines.lock().unwrap().clear();
    peer.balance_reads.store(0, Ordering::SeqCst);
    *peer.positions.lock().unwrap() = position_page(Vec::new(), "");
    let trace = reject_startup_context(
        &peer,
        &harness,
        &mut client,
        &mut output,
        STARTUP_POSITION_CONTEXT_REQUIRED,
        async {},
    )
    .await;
    assert_omitted_opening_trace(trace, instrument.id, 2);
}

fn assert_omitted_opening_trace(trace: StartupWireTrace, id: InstrumentId, missing_passes: usize) {
    let reads: Vec<_> = trace
        .requests
        .iter()
        .map(|line| {
            let mut parts = line.split_whitespace();
            assert_eq!(parts.next(), Some("GET"), "{line}");
            parts.next().unwrap()
        })
        .filter(|target| !target.starts_with("/account/"))
        .collect();
    assert_eq!(
        (reads.len(), trace.balances),
        (14 + 2 * missing_passes, 0),
        "{reads:?}"
    );
    for (path, shard) in [
        ("/portfolio/positions", Some("3")),
        ("/historical/positions", None),
    ] {
        let targets: Vec<_> = reads
            .iter()
            .filter(|target| {
                target.split('?').next() == Some(path)
                    && (shard.is_none()
                        || query_value(target, "settlement_status") == Some("settled"))
            })
            .collect();
        assert_eq!(targets.len(), missing_passes, "{reads:?}");
        for target in targets {
            assert_eq!(query_value(target, "ticker"), Some(id.symbol.as_str()));
            assert_eq!(query_value(target, "subaccount"), Some("0"));
            assert_eq!(query_value(target, "exchange_index"), shard);
        }
    }
}

#[rstest]
#[tokio::test]
async fn startup_opening_gap_exhausts_one_recollection(
    #[values("0.75", "-0.75")] net: &str,
    #[values(false, true)] restore_order: bool,
) {
    let peer = startup_recovery_peer().await;
    let instrument = bootstrap_instrument();
    let (harness, mut client, mut output, _data) = bootstrap_consumer(&peer, &instrument, false);
    let now = jiff::Timestamp::now();
    startup_position(&peer, instrument.id, net, now);
    if restore_order {
        bootstrap_ownership(&harness, &instrument, true, false);
        startup_maker(&peer, instrument.id, now, &[]);
        let mut orders = peer.orders.lock().unwrap();
        let order = &mut orders["orders"][0];
        order["client_order_id"] = "order-a".into();
        order["yes_price_dollars"] = "0.6004".into();
        order["no_price_dollars"] = "0.3996".into();
        *peer.order_lookup.lock().unwrap() = Some(order.clone());
    }
    let trace = reject_startup_context(
        &peer,
        &harness,
        &mut client,
        &mut output,
        STARTUP_POSITION_CONTEXT_REQUIRED,
        async {},
    )
    .await;
    assert_startup_trace(&trace, 2, 0);
}

#[tokio::test]
async fn startup_transfer_cannot_extend_opening_retry() {
    assert_startup_transfer_failure(false).await;
}

#[tokio::test]
async fn startup_transfer_does_not_retry_missing_order_context() {
    assert_startup_transfer_failure(true).await;
}

async fn assert_startup_transfer_failure(order_error: bool) {
    let peer = startup_recovery_peer().await;
    let instrument = bootstrap_instrument();
    let (harness, mut client, mut output, _data) = bootstrap_consumer(&peer, &instrument, false);
    let now = jiff::Timestamp::now();
    let first = peer.park_next_position_response();
    let (diagnostic, passes) = if order_error {
        startup_canceled_maker(&peer, instrument.id, now);
        (STARTUP_ORDER_CONTEXT_REQUIRED, 1)
    } else {
        startup_position(&peer, instrument.id, "0.75", now);
        (STARTUP_POSITION_CONTEXT_REQUIRED, 2)
    };
    let transfers = async {
        let (requested, respond) = first;
        requested.await.unwrap();
        peer.balance.lock().unwrap()["balance_dollars"] = "2.0001".into();
        let second = (!order_error).then(|| peer.park_next_position_response());
        respond.send(()).unwrap();
        if let Some((requested, respond)) = second {
            requested.await.unwrap();
            peer.balance.lock().unwrap()["balance_dollars"] = "3.0001".into();
            respond.send(()).unwrap();
        }
    };
    let trace = reject_startup_context(
        &peer,
        &harness,
        &mut client,
        &mut output,
        diagnostic,
        transfers,
    )
    .await;
    assert_startup_trace(&trace, passes, 0);
}

fn startup_canceled_maker(peer: &Peer, instrument: InstrumentId, now: jiff::Timestamp) {
    startup_maker(peer, instrument, now, &[("fill-a", "0.25", now)]);
    peer.orders.lock().unwrap()["orders"][0]["status"] = "canceled".into();
    startup_position(peer, instrument, "0.25", now);
    peer.balance.lock().unwrap()["updated_ts"] = now.as_second().into();
}

#[tokio::test]
async fn startup_continuous_partials_exhaust_opening_retry() {
    let peer = startup_recovery_peer().await;
    let instrument = bootstrap_instrument();
    let (harness, mut client, mut output, _data) = bootstrap_consumer(&peer, &instrument, false);
    let now = jiff::Timestamp::now();
    startup_maker(&peer, instrument.id, now, &[]);
    let (first_requested, first_release) = peer.park_next_position_response();
    let partials = async {
        first_requested.await.unwrap();
        let first = jiff::Timestamp::now();
        let mut fills = vec![("fill-a", "0.25", first)];
        startup_maker(&peer, instrument.id, now, &fills);
        startup_position(&peer, instrument.id, "0.25", first);
        peer.balance.lock().unwrap()["updated_ts"] = first.as_second().into();
        let (second_requested, second_release) = peer.park_next_position_response();
        first_release.send(()).unwrap();

        second_requested.await.unwrap();
        let second = jiff::Timestamp::now();
        fills.push(("fill-b", "0.50", second));
        startup_maker(&peer, instrument.id, now, &fills);
        startup_position(&peer, instrument.id, "0.75", second);
        peer.balance.lock().unwrap()["updated_ts"] = second.as_second().into();
        second_release.send(()).unwrap();
    };
    let trace = reject_startup_context(
        &peer,
        &harness,
        &mut client,
        &mut output,
        STARTUP_POSITION_CONTEXT_REQUIRED,
        partials,
    )
    .await;
    assert_startup_trace(&trace, 2, 0);
}

#[tokio::test]
async fn startup_opening_retry_does_not_reset() {
    let peer = startup_recovery_peer().await;
    let instrument = bootstrap_instrument();
    let (harness, mut client, mut output, _data) = bootstrap_consumer(&peer, &instrument, false);
    startup_position(&peer, instrument.id, "0.75", jiff::Timestamp::now());
    let (first_requested, first_release) = peer.park_next_position_response();
    let interpose_cash_error = async {
        first_requested.await.unwrap();
        let (second_requested, second_release) = peer.park_next_position_response();
        first_release.send(()).unwrap();

        second_requested.await.unwrap();
        assert_startup_trace(&startup_trace(&peer), 2, 0);
        peer.balance.lock().unwrap()["balance_dollars"] = "-1.0000".into();
        second_release.send(()).unwrap();
    };
    let trace = reject_startup_context(
        &peer,
        &harness,
        &mut client,
        &mut output,
        STARTUP_POSITION_CONTEXT_REQUIRED,
        interpose_cash_error,
    )
    .await;
    assert_startup_trace(&trace, 2, 0);
}

#[tokio::test]
async fn startup_opening_retry_preserves_new_order_error() {
    let peer = startup_recovery_peer().await;
    let instrument = bootstrap_instrument();
    let (harness, mut client, mut output, _data) = bootstrap_consumer(&peer, &instrument, false);
    startup_position(&peer, instrument.id, "0.75", jiff::Timestamp::now());
    let (requested, respond) = peer.park_next_position_response();
    let replace_opening_with_order_error = async {
        requested.await.unwrap();
        startup_canceled_maker(&peer, instrument.id, jiff::Timestamp::now());
        respond.send(()).unwrap();
    };
    let trace = reject_startup_context(
        &peer,
        &harness,
        &mut client,
        &mut output,
        STARTUP_ORDER_CONTEXT_REQUIRED,
        replace_opening_with_order_error,
    )
    .await;
    assert_startup_trace(&trace, 2, 0);
}

async fn capture_and_release_position(
    peer: &Peer,
    respond: tokio::sync::oneshot::Sender<()>,
    cash: &str,
) -> StartupWireTrace {
    peer.balance.lock().unwrap()["balance_dollars"] = cash.into();
    let trace = capture_startup_trace(peer);
    respond.send(()).unwrap();
    trace.await.unwrap()
}

#[rstest]
#[tokio::test]
async fn startup_consistent_cash_uses_one_collection(#[values("1.0001", "2.0001")] cash: &str) {
    let peer = startup_recovery_peer().await;
    let (harness, mut client, mut output, _data) =
        bootstrap_consumer(&peer, &bootstrap_instrument(), false);
    let (requested, respond) = peer.park_next_position_response();
    let finish_collection = async {
        requested.await.unwrap();
        capture_and_release_position(&peer, respond, cash).await
    };
    let (trace, queued) = tokio::time::timeout(Duration::from_secs(9), async {
        tokio::join!(
            finish_collection,
            connect_consuming_accounts(&mut client, &mut output)
        )
    })
    .await
    .unwrap();
    assert_startup_trace(&trace, 1, 1);
    assert!(queued.is_empty());
    assert!(client.is_connected());
    assert_eq!(
        harness
            .cache()
            .borrow()
            .account(&peer.config.account_id)
            .unwrap()
            .last_event()
            .unwrap()
            .balances[0]
            .total
            .as_decimal(),
        dec(cash),
    );
    client.disconnect().await.unwrap();
}

async fn reject_startup_context(
    peer: &Peer,
    harness: &ExecutionHarness,
    client: &mut KalshiExecutionClient,
    output: &mut tokio::sync::mpsc::UnboundedReceiver<ExecutionEvent>,
    expected: &str,
    schedule: impl Future<Output = ()>,
) -> StartupWireTrace {
    client.on_instrument(bootstrap_instrument().into());
    let order_id = ClientOrderId::from("order-a");
    let before = harness
        .cache()
        .borrow()
        .order_ref(&order_id)
        .map(|order| (*order).clone());
    let (error, ()) = tokio::time::timeout(Duration::from_secs(9), async {
        tokio::join!(client.connect(), schedule)
    })
    .await
    .expect("startup contradiction did not return before the bootstrap timeout");
    assert_eq!(error.unwrap_err().to_string(), expected);
    assert!(!client.is_connected());
    assert!(output.try_recv().is_err());
    let cache = harness.cache().borrow();
    assert!(cache.account(&peer.config.account_id).is_none());
    assert_eq!(
        cache.orders(None, None, None, None, None).len(),
        usize::from(before.is_some())
    );
    if let Some(before) = before {
        assert_eq!(
            cache.order_ref(&order_id).unwrap().events(),
            before.events()
        );
    }
    assert!(cache.positions(None, None, None, None, None).is_empty());
    startup_trace(peer)
}

#[rstest]
#[case(false)]
#[case(true)]
#[tokio::test]
async fn startup_filtering_rejects_unclaimed_exposure(#[case] retained: bool) {
    tokio::time::timeout(Duration::from_secs(15), async {
        let peer = Peer::new(None).await;
        let instrument = bootstrap_instrument();
        let (harness, mut client, mut output, _data) = bootstrap_consumer(&peer, &instrument, true);
        let opening = retained.then(|| {
            bootstrap_opening_position(&harness, &instrument, OrderSide::Buy, "OPEN-001".into())
        });

        filled_bootstrap(&peer, &instrument, false, [Decimal::ZERO; 2]);
        if retained {
            peer.positions.lock().unwrap()["market_positions"][0]["position_fp"] = "1.00".into();
        }

        let queued = connect_consuming_accounts(&mut client, &mut output).await;
        assert_eq!(
            queued
                .iter()
                .filter(|event| matches!(
                    event,
                    ExecutionEvent::Report(ExecutionReport::OrderWithFills(_, _))
                ))
                .count(),
            2
        );
        replay_bootstrap(&queued);
        assert!(client.is_connected());
        let result = client.generate_mass_status(Some(60)).await;
        client.disconnect().await.unwrap();
        assert_eq!(
            result.unwrap_err().to_string(),
            "KALSHI_ORDER_CONTEXT_REQUIRED: filled quantity lacks command metadata; restore persisted orders"
        );
        let cache = harness.cache().borrow();
        assert!(cache.orders(None, None, None, None, None).is_empty());
        assert_eq!(
            cache.positions(None, None, None, None, None).len(),
            usize::from(retained)
        );

        if let Some(opening) = opening {
            let current = cache.position_owned(&opening.id).unwrap();
            assert_eq!(
                serde_json::to_value(current).unwrap(),
                serde_json::to_value(opening).unwrap()
            );
        }
    })
    .await
    .unwrap();
}

#[rstest]
#[case::flat("executed", "flat", None)]
#[case::canceled_after_flat("canceled", "canceled_after_flat", None)]
#[case::settled("canceled", "settled", None)]
#[case::cached_close(
    "canceled",
    "cached_close",
    Some("unapplied fill report after settlement")
)]
#[case::settled_cached_open(
    "canceled",
    "settled_cached_open",
    Some(
        "KALSHI_ORDER_CONTEXT_REQUIRED: filled quantity lacks command metadata; restore persisted orders"
    )
)]
#[case::open(
    "executed",
    "open",
    Some(
        "KALSHI_ORDER_CONTEXT_REQUIRED: filled quantity lacks command metadata; restore persisted orders"
    )
)]
#[case::stale_flat(
    "executed",
    "stale_flat",
    Some(
        "KALSHI_ORDER_CONTEXT_REQUIRED: filled quantity lacks command metadata; restore persisted orders"
    )
)]
#[case::missing_fills(
    "executed",
    "missing_fills",
    Some("order fills are not yet completely visible")
)]
#[case::clipped_fills(
    "executed",
    "clipped_fills",
    Some(
        "KALSHI_ORDER_CONTEXT_REQUIRED: filled quantity lacks command metadata; restore persisted orders"
    )
)]
#[case::retained("executed", "retained", None)]
#[case::retained_unbounded("executed", "retained_unbounded", None)]
#[case::retained_covered("executed", "retained_covered", None)]
#[case::retained_stale_position(
    "executed",
    "retained_stale_position",
    Some("retained fill is newer than its position report")
)]
#[case::retained_rewinds(
    "canceled",
    "retained_rewinds",
    Some(
        "KALSHI_ORDER_CONTEXT_REQUIRED: filled quantity lacks command metadata; restore persisted orders"
    )
)]
#[case::retained_same_market(
    "executed",
    "retained_same_market",
    Some("cannot omit Kalshi history for a market with other filled order reports")
)]
#[case::retained_closing_fill(
    "executed",
    "retained_closing_fill",
    Some("cannot omit Kalshi history while fills may close a cached position")
)]
#[tokio::test]
async fn startup_mass_reports_prior_session_filled_order(
    #[case] status: &str,
    #[case] evidence: &str,
    #[case] expected_error: Option<&str>,
) {
    tokio::time::timeout(Duration::from_secs(10), async {
        let peer = Peer::new(None).await;
        let instrument = bootstrap_instrument();
        filled_bootstrap(&peer, &instrument, false, [Decimal::ZERO; 2]);
        let updated = jiff::Timestamp::now()
            .checked_sub(jiff::SignedDuration::from_mins(2))
            .unwrap();
        let created = updated
            .checked_sub(jiff::SignedDuration::from_secs(1))
            .unwrap();

        {
            let mut orders = peer.orders.lock().unwrap();
            orders["orders"][0]["status"] = status.into();
            if status == "canceled" {
                orders["orders"][0]["initial_count_fp"] = "1.50".into();
            }

            orders["orders"][0]["order_id"] = "prior-order".into();
            orders["orders"][0]["created_time"] = created.to_string().into();
            orders["orders"][0]["last_update_time"] = updated.to_string().into();
        }

        {
            let mut fills = peer.fills.lock().unwrap();
            fills["fills"][0]["order_id"] = "prior-order".into();
            fills["fills"][1]["order_id"] = "prior-order".into();
            fills["fills"][0]["created_time"] = created.to_string().into();
            fills["fills"][1]["created_time"] = updated.to_string().into();
        }

        {
            let mut positions = peer.positions.lock().unwrap();
            positions["market_positions"][0]["position_fp"] = "0.00".into();
            positions["market_positions"][0]["market_exposure_dollars"] = "0.0000".into();
            positions["market_positions"][0]["last_updated_ts"] = updated.to_string().into();
        }

        let (harness, mut client, mut output, _data) =
            bootstrap_consumer(&peer, &instrument, false);
        let has_retained_order = matches!(
            evidence,
            "retained"
                | "retained_unbounded"
                | "retained_covered"
                | "retained_stale_position"
                | "retained_rewinds"
                | "retained_same_market"
                | "retained_closing_fill"
        );
        let mut retained = instrument.clone();
        if has_retained_order && evidence != "retained_same_market" {
            retained.id = "OTHER-MARKET.KALSHI".into();
            let mut market = peer.market.lock().unwrap().clone();
            market["ticker"] = retained.id.symbol.as_str().into();
            peer.market_overrides
                .lock()
                .unwrap()
                .insert(retained.id.symbol.to_string(), market);
            harness
                .cache()
                .borrow_mut()
                .add_instrument(retained.clone().into())
                .unwrap();
        }

        let queued = connect_consuming_accounts(&mut client, &mut output).await;
        replay_bootstrap(&queued);

        // Let mass status collect while follow-up recovery waits for its own cutoff response
        if has_retained_order {
            peer.cutoff_gate
                .forget_permits(peer.cutoff_gate.available_permits());
            peer.cutoff_gate.add_permits(1);
        }

        match evidence {
            "settled" | "settled_cached_open" => {
                let mut current = peer.positions.lock().unwrap();
                *peer.positions_settled.lock().unwrap() = current.clone();
                current["market_positions"] = json!([]);

                if evidence == "settled_cached_open" {
                    bootstrap_opening_position(
                        &harness,
                        &instrument,
                        OrderSide::Sell,
                        "RETAINED-001".into(),
                    );
                }
            }
            "open" => {
                peer.positions.lock().unwrap()["market_positions"][0]["position_fp"] =
                    "0.75".into();
            }
            "cached_close" => {
                let now = get_atomic_clock_realtime().get_time_ns();
                harness
                    .cache()
                    .borrow_mut()
                    .add_instrument_close(InstrumentClose::new(
                        instrument.id,
                        Price::from("1.000000"),
                        InstrumentCloseType::ContractExpired,
                        now,
                        now,
                    ))
                    .unwrap();
            }
            "stale_flat" => {
                peer.positions.lock().unwrap()["market_positions"][0]["last_updated_ts"] =
                    created.to_string().into();
            }
            "missing_fills" => {
                peer.fills.lock().unwrap()["fills"]
                    .as_array_mut()
                    .unwrap()
                    .pop();
            }
            "clipped_fills" => {
                let clipped = updated
                    .checked_sub(jiff::SignedDuration::from_mins(180))
                    .unwrap()
                    .to_string();
                peer.orders.lock().unwrap()["orders"][0]["created_time"] = clipped.clone().into();
                peer.fills.lock().unwrap()["fills"][0]["created_time"] = clipped.into();
            }
            "canceled_after_flat" => {
                let canceled = updated
                    .checked_add(jiff::SignedDuration::from_secs(1))
                    .unwrap();
                peer.orders.lock().unwrap()["orders"][0]["last_update_time"] =
                    canceled.to_string().into();
            }
            _ if has_retained_order => {
                append_retained_filled_order(&peer, &harness, &retained, evidence);
            }
            "flat" => {}
            _ => unreachable!(),
        }

        let lookback = (evidence != "retained_unbounded").then_some(180);
        let result = client.generate_mass_status(lookback).await;
        if has_retained_order {
            peer.cutoff_gate
                .add_permits(tokio::sync::Semaphore::MAX_PERMITS - 1);
        }

        if let Some(expected) = expected_error {
            assert_eq!(result.unwrap_err().to_string(), expected);
        } else {
            let mass = result.unwrap().unwrap();
            assert!(!mass.reports_complete());

            if matches!(
                evidence,
                "retained" | "retained_unbounded" | "retained_covered"
            ) {
                let id = VenueOrderId::from("order-a");
                let orders = mass.order_reports();
                assert_eq!(orders.len(), 1);
                assert_eq!(orders[&id].client_order_id, Some("order-a".into()));
                assert_eq!(orders[&id].filled_qty, Quantity::from("0.75"));
                let fills = mass.fill_reports();
                assert_eq!(fills.len(), 1);
                let trade_ids: Vec<_> = fills[&id].iter().map(|fill| fill.trade_id).collect();
                assert_eq!(
                    trade_ids,
                    vec![TradeId::from("retained-a"), TradeId::from("retained-b")]
                );
            } else {
                assert!(mass.order_reports().is_empty());
                assert!(mass.fill_reports().is_empty());
                assert!(client.is_connected());
            }

            let positions = mass.position_reports();

            if evidence == "settled" {
                assert!(positions.is_empty());
            } else {
                assert_eq!(
                    positions.len(),
                    if evidence == "retained_covered" { 2 } else { 1 }
                );
                assert_eq!(positions[&instrument.id].len(), 1);
                assert_eq!(
                    positions[&instrument.id][0].signed_decimal_qty,
                    Decimal::ZERO
                );

                if evidence == "retained_covered" {
                    let retained = &positions[&parse_instrument_id("OTHER-MARKET").unwrap()];
                    assert_eq!(retained.len(), 1);
                    assert_eq!(retained[0].signed_decimal_qty, Decimal::ZERO);
                }
            }
        }

        client.disconnect().await.unwrap();
    })
    .await
    .unwrap();
}

fn append_retained_filled_order(
    peer: &Peer,
    harness: &ExecutionHarness,
    retained: &BinaryOption,
    evidence: &str,
) {
    bootstrap_ownership(harness, retained, true, false);
    if matches!(
        evidence,
        "retained_closing_fill" | "retained_covered" | "retained_unbounded"
    ) {
        bootstrap_opening_position(harness, retained, OrderSide::Sell, "RETAINED-001".into());
    }

    let mut orders = peer.orders.lock().unwrap();
    let mut order = orders["orders"][0].clone();
    let prior_update: jiff::Timestamp =
        order["last_update_time"].as_str().unwrap().parse().unwrap();

    let retained_at = if evidence == "retained_rewinds" {
        prior_update
    } else {
        prior_update
            .checked_add(jiff::SignedDuration::from_secs(1))
            .unwrap()
    }
    .to_string();

    if matches!(evidence, "retained_covered" | "retained_stale_position") {
        let mut positions = peer.positions.lock().unwrap();
        let mut position = positions["market_positions"][0].clone();
        position["ticker"] = retained.id.symbol.as_str().into();
        if evidence == "retained_covered" {
            position["last_updated_ts"] = retained_at.clone().into();
        }

        positions["market_positions"]
            .as_array_mut()
            .unwrap()
            .push(position);
    }

    order["order_id"] = "order-a".into();
    order["client_order_id"] = "order-a".into();
    order["ticker"] = retained.id.symbol.as_str().into();
    order["status"] = "executed".into();
    order["initial_count_fp"] = "0.75".into();
    order["created_time"] = retained_at.clone().into();
    order["last_update_time"] = retained_at.clone().into();
    orders["orders"].as_array_mut().unwrap().push(order);

    let mut fills = peer.fills.lock().unwrap();
    let records = fills["fills"].as_array_mut().unwrap();
    for (i, trade_id) in ["retained-a", "retained-b"].into_iter().enumerate() {
        let mut fill = records[i].clone();
        fill["order_id"] = "order-a".into();
        fill["fill_id"] = trade_id.into();
        fill["trade_id"] = trade_id.into();
        fill["ticker"] = retained.id.symbol.as_str().into();
        fill["market_ticker"] = retained.id.symbol.as_str().into();
        fill["created_time"] = retained_at.clone().into();
        records.push(fill);
    }
}

#[tokio::test]
async fn startup_mass_before_recovery_replay_fails_closed() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let peer = Peer::new(None).await;
        let instrument = bootstrap_instrument();
        let (harness, mut client, mut output, _data) =
            bootstrap_consumer(&peer, &instrument, false);
        filled_bootstrap(&peer, &instrument, false, [Decimal::ZERO; 2]);
        let _queued = connect_consuming_accounts(&mut client, &mut output).await;
        assert!(client.is_connected());
        let error = client.generate_mass_status(Some(60)).await.unwrap_err();
        assert_eq!(
            error.to_string(),
            "KALSHI_ORDER_CONTEXT_REQUIRED: filled quantity lacks command metadata; restore persisted orders"
        );
        assert!(
            harness
                .cache()
                .borrow()
                .orders(None, None, None, None, None)
                .is_empty()
        );
        assert!(
            harness
                .cache()
                .borrow()
                .positions(None, None, None, None, None)
                .is_empty()
        );
        client.disconnect().await.unwrap();
    })
    .await
    .unwrap();
}

#[allow(
    clippy::await_holding_refcell_ref,
    reason = "single-threaded harness queues order reports while client awaits route only account events"
)]
async fn reconcile_bootstrap(
    short: bool,
    owned: bool,
    claimed: bool,
    retained: bool,
    fees: [Decimal; 2],
) {
    tokio::time::timeout(Duration::from_secs(80), async {
        let peer = Peer::new(None).await;
        let instrument = bootstrap_instrument();
        let (harness, mut client, mut output, _data) =
            bootstrap_consumer(&peer, &instrument, claimed || owned);
        let opening = retained.then(|| {
            bootstrap_opening_position(&harness, &instrument, OrderSide::Buy, "OPEN-001".into())
        });

        filled_bootstrap(&peer, &instrument, short, fees);
        let last_fill: jiff::Timestamp = peer.fills.lock().unwrap()["fills"][1]["created_time"]
            .as_str()
            .unwrap()
            .parse()
            .unwrap();
        peer.balance.lock().unwrap()["updated_ts"] = last_fill.as_second().into();
        if retained {
            peer.positions.lock().unwrap()["market_positions"][0]["position_fp"] = "1.00".into();
        }

        let strategy = bootstrap_ownership(&harness, &instrument, owned, claimed);
        let mut queued = Vec::new();
        let mut previous_session = None;

        let config = ExecutionManagerConfig {
            trader_id: harness.trader_id(),
            filter_unclaimed_external: claimed || owned,
            ..Default::default()
        };

        let mut manager =
            ExecutionManager::new(harness.clock().clone(), harness.cache().clone(), config)
                .unwrap();

        client.start().unwrap();
        harness.register_client(Box::new(client)).unwrap();

        for generation in 0..2 {
            if generation == 1 {
                advance_balance_interval().await;
                peer.balance.lock().unwrap()["updated_ts"] = (last_fill.as_second() + 1).into();
            }
            {
                let mut engine = harness.exec_engine().borrow_mut();
                let client = engine.get_client_adapter_mut(&harness.client_id()).unwrap();
                queued.extend(connect_consuming_accounts(client.as_mut(), &mut output).await);
            }

            let engine = harness.exec_engine().borrow();
            let client = engine.get_client(&harness.client_id()).unwrap();
            // An owned fill stays pending until the queued event is applied, so admission
            // is still closed here. External recovery has no such delivery.
            if !owned || generation == 0 {
                assert_eq!(client.is_connected(), !owned);
            }
            let state = client.get_account().unwrap().last_event().unwrap();
            let session = state.info.as_ref().unwrap()["kalshi_session"].clone();
            assert_ne!(previous_session.as_ref(), Some(&session));
            previous_session = Some(session);

            if generation == 0 {
                let cache = harness.cache().borrow();
                let orders = cache.orders(None, None, None, None, None);
                assert_eq!(orders.len(), usize::from(owned));
                if owned {
                    assert!(orders[0].trade_ids().is_empty());
                    assert!(orders[0].filled_qty().is_zero());
                    assert_eq!(
                        queued
                            .iter()
                            .filter(|event| matches!(
                                event,
                                ExecutionEvent::Order(OrderEventAny::Filled(_))
                            ))
                            .count(),
                        2
                    );
                }
                assert_eq!(
                    cache.positions(None, None, None, None, None).len(),
                    usize::from(retained)
                );
            }

            drop(engine);

            replay_bootstrap(&queued);

            let engine = harness.exec_engine().borrow();
            let client = engine.get_client(&harness.client_id()).unwrap();
            let mass = client
                .generate_mass_status(Some(60))
                .await
                .unwrap()
                .unwrap();
            assert!(mass.reports_complete());
            assert_eq!(mass.order_reports().len(), 1);
            assert_eq!(mass.fill_reports()[&VenueOrderId::from("order-a")].len(), 2);
            assert_eq!(mass.position_reports()[&instrument.id].len(), 1);

            drop(engine);
            let result = manager.reconcile_execution_mass_status(&mass, harness.exec_engine());
            assert!(
                result.unresolved_positions.is_empty(),
                "{:?}",
                result.unresolved_positions
            );
            assert!(result.events.is_empty());
            assert!(result.external_orders.is_empty());

            queued.retain(|event| {
                matches!(
                    event,
                    ExecutionEvent::Report(ExecutionReport::Fill(_))
                        | ExecutionEvent::Order(OrderEventAny::Filled(_))
                )
            });

            assert_eq!(queued.len(), if generation == 0 { 2 } else { 0 });
            replay_bootstrap(&queued);
            queued.clear();

            let replay = manager.reconcile_execution_mass_status(&mass, harness.exec_engine());
            assert!(replay.events.is_empty());
            assert!(replay.external_orders.is_empty());
            assert!(replay.unresolved_positions.is_empty());
            wait_until_async(
                || async {
                    harness
                        .exec_engine()
                        .borrow()
                        .get_client(&harness.client_id())
                        .unwrap()
                        .is_connected()
                },
                Duration::from_secs(5),
            )
            .await;
            assert_bootstrap_economics(
                &harness,
                strategy,
                short,
                owned,
                retained,
                fees,
                generation == 0,
            );
            if let Some(opening) = &opening {
                let current = harness
                    .cache()
                    .borrow()
                    .position_owned(&opening.id)
                    .unwrap();
                assert_eq!(
                    serde_json::to_value(current).unwrap(),
                    serde_json::to_value(opening).unwrap()
                );
            }

            let mut engine = harness.exec_engine().borrow_mut();
            let client = engine.get_client_adapter_mut(&harness.client_id()).unwrap();
            client.disconnect().await.unwrap();
            assert!(!client.is_connected());
        }

        let core = ExecutionClientCore::new(
            harness.trader_id(),
            harness.client_id(),
            *KALSHI_VENUE,
            OmsType::Netting,
            harness.account_id(),
            AccountType::Cash,
            Some(Currency::USD()),
            harness.cache().clone(),
        );

        let mut restarted =
            KalshiExecutionClient::new(core, peer.config.clone(), harness.cache().clone().into())
                .unwrap();
        let queued = connect_consuming_accounts(&mut restarted, &mut output).await;
        assert!(
            queued
                .iter()
                .all(|event| !matches!(event, ExecutionEvent::Order(OrderEventAny::Filled(_))))
        );
        replay_bootstrap(&queued);
        assert_bootstrap_economics(&harness, strategy, short, owned, retained, fees, false);
        assert!(restarted.is_connected());
        restarted.disconnect().await.unwrap();
    })
    .await
    .unwrap();
}

fn bootstrap_ownership(
    harness: &ExecutionHarness,
    instrument: &BinaryOption,
    owned: bool,
    claimed: bool,
) -> StrategyId {
    let owner = StrategyId::from("OWNER-001");
    let claimant = StrategyId::from("CLAIM-002");
    let id = ClientOrderId::from("order-a");

    if claimed || owned {
        harness
            .cache()
            .borrow_mut()
            .register_external_order_claims(claimant, &[instrument.id])
            .unwrap();
    }

    if owned {
        let order = OrderTestBuilder::new(OrderType::Limit)
            .trader_id(harness.trader_id())
            .strategy_id(owner)
            .instrument_id(instrument.id)
            .client_order_id(id)
            .side(OrderSide::Buy)
            .quantity(Quantity::from("0.75"))
            .price(Price::from("0.600400"))
            .time_in_force(TimeInForce::Gtc)
            .post_only(true)
            .build();
        harness
            .cache()
            .borrow_mut()
            .add_order(order, None, Some(harness.client_id()), false)
            .unwrap();
        let accepted = OrderEventAny::Accepted(OrderAccepted::new(
            harness.trader_id(),
            owner,
            instrument.id,
            id,
            VenueOrderId::from("order-a"),
            harness.account_id(),
            UUID4::new(),
            UnixNanos::from(1),
            UnixNanos::from(1),
            false,
        ));
        harness
            .cache()
            .borrow_mut()
            .update_order(&accepted)
            .unwrap();
    }

    if owned {
        owner
    } else if claimed {
        claimant
    } else {
        StrategyId::external()
    }
}

async fn advance_balance_interval() {
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(60)).await;
    tokio::time::resume();
}

async fn connect_consuming_accounts(
    client: &mut dyn ExecutionClient,
    output: &mut tokio::sync::mpsc::UnboundedReceiver<ExecutionEvent>,
) -> Vec<ExecutionEvent> {
    let mut queued = Vec::new();
    let connect = client.connect();
    tokio::pin!(connect);

    loop {
        tokio::select! {
            biased;
            result = &mut connect => { result.unwrap(); break; }
            event = output.recv() => match event.unwrap() {
                ExecutionEvent::Account(state) => {
                    std::future::poll_fn(|cx| {
                        assert!(connect.as_mut().poll(cx).is_pending());
                        Poll::Ready(())
                    }).await;
                    AsyncRunner::handle_exec_event(ExecutionEvent::Account(state));
                },
                event => queued.push(event),
            }
        }
    }

    queued
}

fn replay_bootstrap(events: &[ExecutionEvent]) {
    let (reports, orders): (Vec<_>, Vec<_>) = events
        .iter()
        .partition(|event| matches!(event, ExecutionEvent::Report(_)));

    for event in reports.into_iter().chain(orders) {
        let event = match event {
            ExecutionEvent::Report(report) => ExecutionEvent::Report(report.clone()),
            ExecutionEvent::Order(order) => ExecutionEvent::Order(order.clone()),
            event => panic!("unexpected bootstrap event {event:?}"),
        };

        AsyncRunner::handle_exec_event(event);
    }
}

fn bootstrap_opening_position(
    harness: &ExecutionHarness,
    instrument: &BinaryOption,
    side: OrderSide,
    position_id: PositionId,
) -> Position {
    bootstrap_strategy_position(harness, instrument, side, position_id, "OWNER-001".into())
}

fn bootstrap_strategy_position(
    harness: &ExecutionHarness,
    instrument: &BinaryOption,
    side: OrderSide,
    position_id: PositionId,
    strategy_id: StrategyId,
) -> Position {
    let fill = OrderFilled::new(
        harness.trader_id(),
        strategy_id,
        instrument.id,
        ClientOrderId::from("opening-order"),
        VenueOrderId::from("opening-venue"),
        harness.account_id(),
        TradeId::from("opening-fill"),
        side,
        OrderType::Limit,
        Quantity::from("0.25"),
        Price::from("0.420000"),
        Currency::USD(),
        LiquiditySide::Maker,
        UUID4::new(),
        UnixNanos::from(1),
        UnixNanos::from(1),
        false,
        Some(position_id),
        Some(Money::from_decimal_exact(Decimal::new(7, 6), Currency::USD()).unwrap()),
        None,
    );

    let instrument = InstrumentAny::BinaryOption(instrument.clone());
    let position = Position::new(&instrument, fill);
    harness
        .cache()
        .borrow_mut()
        .add_position_without_order(&position, OmsType::Netting)
        .unwrap();
    position
}

fn bootstrap_instrument() -> BinaryOption {
    let definitions: Value =
        serde_json::from_str(include_str!("../../test_data/instruments.json")).unwrap();
    let mut market: Market =
        serde_json::from_value(definitions["definitions"]["live"]["market"].clone()).unwrap();
    let mut event: Event =
        serde_json::from_value(definitions["definitions"]["live"]["event"].clone()).unwrap();
    market.exchange_index = Field::Value(3);
    event.exchange_index = Field::Value(3);
    parse_instrument(&market, &event, UnixNanos::from(1)).unwrap()
}

fn resting_bootstrap(peer: &Peer, instrument: &BinaryOption) {
    let fixtures: Value =
        serde_json::from_str(include_str!("../../test_data/rest_responses.json")).unwrap();
    let mut source = fixtures["order"]["order"].clone();
    source["ticker"] = instrument.id.symbol.as_str().into();
    source["client_order_id"] = "".into();
    source["exchange_index"] = 3.into();
    source["book_side"] = "bid".into();
    source["outcome_side"] = "yes".into();
    source["status"] = "resting".into();
    source["fill_count_fp"] = "0.00".into();
    source["remaining_count_fp"] = "2.00".into();
    source["initial_count_fp"] = "2.00".into();
    source["yes_price_dollars"] = "0.6001".into();
    source["no_price_dollars"] = "0.3999".into();
    *peer.orders.lock().unwrap() = json!({"orders": [source], "cursor": ""});
}

fn filled_bootstrap(peer: &Peer, instrument: &BinaryOption, short: bool, fees: [Decimal; 2]) {
    let fixtures: Value =
        serde_json::from_str(include_str!("../../test_data/rest_responses.json")).unwrap();
    let now = jiff::Timestamp::now();
    let earlier = now.to_string();
    let later = now
        .checked_add(jiff::SignedDuration::from_nanos(1))
        .unwrap()
        .to_string();
    let mut source = fixtures["order"]["order"].clone();
    source["ticker"] = instrument.id.symbol.as_str().into();
    source["client_order_id"] = "".into();
    source["book_side"] = if short { "ask" } else { "bid" }.into();
    source["outcome_side"] = if short { "no" } else { "yes" }.into();
    source["status"] = "executed".into();
    source["fill_count_fp"] = "0.75".into();
    source["remaining_count_fp"] = "0.00".into();
    source["initial_count_fp"] = "0.75".into();
    source["yes_price_dollars"] = "0.6004".into();
    source["no_price_dollars"] = "0.3996".into();
    source["created_time"] = earlier.clone().into();
    source["last_update_time"] = later.clone().into();
    let mut fills = Vec::new();

    for (id, qty, yes, no, fee, time) in [
        ("fill-a", "0.25", "0.6001", "0.3999", fees[0], earlier),
        ("fill-b", "0.50", "0.6004", "0.3996", fees[1], later.clone()),
    ] {
        let mut fill = fixtures["fills"]["fills"][0].clone();
        fill["fill_id"] = id.into();
        fill["trade_id"] = id.into();
        fill["ticker"] = instrument.id.symbol.as_str().into();
        fill["market_ticker"] = instrument.id.symbol.as_str().into();
        fill["book_side"] = source["book_side"].clone();
        fill["outcome_side"] = source["outcome_side"].clone();
        fill["count_fp"] = qty.into();
        fill["yes_price_dollars"] = yes.into();
        fill["no_price_dollars"] = no.into();
        fill["fee_cost"] = fee.to_string().into();
        fill["created_time"] = time.into();
        fills.push(fill);
    }

    let mut position = fixtures["positions"]["market_positions"][0].clone();
    position["ticker"] = instrument.id.symbol.as_str().into();
    position["position_fp"] = if short { "-0.75" } else { "0.75" }.into();
    position["last_updated_ts"] = later.into();
    *peer.orders.lock().unwrap() = json!({"orders": [source], "cursor": ""});
    *peer.fills.lock().unwrap() = json!({"fills": fills, "cursor": ""});
    *peer.positions.lock().unwrap() =
        json!({"market_positions": [position], "event_positions": [], "cursor": ""});
}

fn filled_cash_bootstrap(peer: &Peer, instrument: &BinaryOption) -> i64 {
    filled_bootstrap(peer, instrument, false, [Decimal::ZERO; 2]);
    let mut fills = peer.fills.lock().unwrap();
    let fills = fills["fills"].as_array_mut().unwrap();
    for fill in &mut *fills {
        fill["yes_price_dollars"] = "0.6000".into();
        fill["no_price_dollars"] = "0.4000".into();
    }

    let ts: jiff::Timestamp = fills[1]["created_time"].as_str().unwrap().parse().unwrap();
    ts.as_second()
}

fn bootstrap_consumer(
    peer: &Peer,
    instrument: &BinaryOption,
    filter_unclaimed: bool,
) -> (
    ExecutionHarness,
    KalshiExecutionClient,
    tokio::sync::mpsc::UnboundedReceiver<ExecutionEvent>,
    tokio::sync::mpsc::UnboundedReceiver<DataEvent>,
) {
    let harness = ExecutionHarness::new(
        "TEST-001".into(),
        "KALSHI".into(),
        peer.config.account_id,
        instrument.clone().into(),
    );

    let mut config = harness.exec_engine().borrow().config().clone();
    config.filter_unclaimed_external_orders = filter_unclaimed;

    *harness.exec_engine().borrow_mut() = ExecutionEngine::new(
        harness.clock().clone(),
        harness.cache().clone(),
        Some(config),
    );

    let (sender, output) = tokio::sync::mpsc::unbounded_channel();
    replace_exec_event_sender(sender);
    let (sender, data) = tokio::sync::mpsc::unbounded_channel();
    replace_data_event_sender(sender);

    let core = ExecutionClientCore::new(
        harness.trader_id(),
        harness.client_id(),
        *KALSHI_VENUE,
        OmsType::Netting,
        peer.config.account_id,
        AccountType::Cash,
        Some(Currency::USD()),
        harness.cache().clone(),
    );

    let client =
        KalshiExecutionClient::new(core, peer.config.clone(), harness.cache().clone().into())
            .unwrap();
    (harness, client, output, data)
}

fn assert_bootstrap_economics(
    harness: &ExecutionHarness,
    strategy: StrategyId,
    short: bool,
    owned: bool,
    retained: bool,
    fees: [Decimal; 2],
    equal_source_second: bool,
) {
    let cache = harness.cache().borrow();
    let orders = cache.orders(None, None, None, None, None);
    assert_eq!(orders.len(), 1);
    let order = &orders[0];
    assert_eq!(order.client_order_id(), ClientOrderId::from("order-a"));
    assert_eq!(order.venue_order_id(), Some(VenueOrderId::from("order-a")));
    assert_eq!(order.strategy_id(), strategy);
    assert_eq!(
        cache.client_id(&order.client_order_id()),
        Some(&harness.client_id())
    );
    assert_eq!(order.status(), OrderStatus::Filled);
    assert_eq!(
        order.order_side(),
        if short {
            OrderSide::Sell
        } else {
            OrderSide::Buy
        }
    );
    assert_eq!(order.quantity(), Quantity::from("0.75"));
    assert_eq!(order.filled_qty(), Quantity::from("0.75"));
    assert_eq!(order.avg_px(), Some(Decimal::new(6003, 4)));
    assert_eq!(order.is_post_only(), owned);
    assert!(!order.is_reduce_only());
    assert_eq!(order.time_in_force(), TimeInForce::Gtc);
    assert_eq!(
        order.trade_ids().into_iter().copied().collect::<Vec<_>>(),
        vec![TradeId::from("fill-a"), TradeId::from("fill-b")]
    );
    let events = order.events();

    let fills: Vec<_> = events
        .into_iter()
        .filter_map(|event| match event {
            OrderEventAny::Filled(fill) => Some(fill),
            _ => None,
        })
        .collect();

    assert_eq!(fills.len(), 2);
    assert_eq!(fills[1].ts_event.as_u64(), fills[0].ts_event.as_u64() + 1);

    for (fill, id, qty, price, fee) in [
        (fills[0], "fill-a", "0.25", "0.600100", fees[0]),
        (fills[1], "fill-b", "0.50", "0.600400", fees[1]),
    ] {
        assert_eq!(fill.trade_id, TradeId::from(id));
        assert_eq!(fill.client_order_id, order.client_order_id());
        assert_eq!(fill.venue_order_id, VenueOrderId::from("order-a"));
        assert_eq!(fill.account_id, harness.account_id());
        assert_eq!(fill.instrument_id, harness.instrument_id());
        assert_eq!(fill.strategy_id, strategy);
        assert_eq!(fill.order_side, order.order_side());
        assert_eq!(fill.last_qty, Quantity::from(qty));
        assert_eq!(fill.last_px, Price::from(price));
        assert_eq!(
            fill.commission,
            Some(Money::from_decimal_exact(fee, Currency::USD()).unwrap())
        );
    }

    let positions = cache.positions(None, None, None, None, None);
    assert_eq!(positions.len(), 1 + usize::from(retained));
    let position = positions
        .iter()
        .find(|position| position.strategy_id == strategy)
        .unwrap();
    assert_eq!(position.strategy_id, strategy);
    assert_eq!(
        position.side,
        if short {
            PositionSide::Short
        } else {
            PositionSide::Long
        }
    );
    assert_eq!(
        position.signed_decimal_qty(),
        Decimal::new(if short { -75 } else { 75 }, 2)
    );
    assert_eq!(position.quantity, Quantity::from("0.75"));
    assert_eq!(position.avg_px_open, Decimal::new(6003, 4));
    assert_eq!(position.cost_open, Decimal::new(450_225, 6));
    assert_eq!(
        position.commissions(),
        vec![Money::from_decimal_exact(fees[0] + fees[1], Currency::USD()).unwrap()]
    );
    assert_eq!(position.trade_ids.len(), 2);
    assert!(position.trade_ids.contains(&TradeId::from("fill-a")));
    assert!(position.trade_ids.contains(&TradeId::from("fill-b")));
    let account = cache.account(&harness.account_id()).unwrap();
    let state = account.last_event().unwrap();
    let balance = state.balances[0];
    let unsettled = if equal_source_second {
        use rust_decimal::RoundingStrategy::ToPositiveInfinity;

        let principal = if short {
            [dec("0.099975"), dec("0.1998")]
        } else {
            [dec("0.150025"), dec("0.3002")]
        };
        (principal[0] + fees[0]).round_dp_with_strategy(4, ToPositiveInfinity)
            + (principal[1] + fees[1]).round_dp_with_strategy(4, ToPositiveInfinity)
    } else {
        Decimal::ZERO
    };
    let total = dec("1.0001");
    assert_eq!(balance.total.as_decimal(), total);
    assert_eq!(balance.locked.as_decimal(), unsettled);
    assert_eq!(balance.free.as_decimal(), total - unsettled);
    assert_eq!(balance.currency, Currency::USD());
    let info = state.info.unwrap();
    assert_eq!(
        dec(info["kalshi_working_reservations"].as_str().unwrap()),
        Decimal::ZERO
    );
    assert_eq!(
        dec(info["kalshi_unsettled_reservations"].as_str().unwrap()),
        unsettled
    );
}

struct SubmissionPeer {
    writes: Mutex<Vec<Value>>,
    written: tokio::sync::Notify,
    outcome: Mutex<String>,
    ack_gate: Arc<tokio::sync::Semaphore>,
    body_gate: Arc<tokio::sync::Semaphore>,
}

impl SubmissionPeer {
    async fn respond(
        &self,
        mut stream: tokio::net::TcpStream,
        headers: &str,
        fixtures: &Value,
        orders: &Mutex<Value>,
    ) {
        assert!(headers.starts_with("POST "));

        let length: usize = headers
            .lines()
            .find_map(|line| {
                line.to_ascii_lowercase()
                    .strip_prefix("content-length:")
                    .map(|value| value.trim().parse().unwrap())
            })
            .unwrap();

        let mut body = vec![0; length];
        stream.read_exact(&mut body).await.unwrap();
        let request: Value = serde_json::from_slice(&body).unwrap();
        let mode = self.outcome.lock().unwrap().clone();

        let count = {
            let mut writes = self.writes.lock().unwrap();
            writes.push(request.clone());
            writes.len()
        };

        let id = format!("native-{count}");
        let ack = Self::create(&request, fixtures, orders, &mode, &id);

        self.written.notify_one();

        let (status, body) = match mode.as_str() {
            "unknown" => (503, fixtures["error"].to_string()),
            "rate-limited-json" => (
                429,
                json!({"error": {"code": "too_many_requests"}}).to_string(),
            ),
            "rate-limited-empty" => (429, String::new()),
            "rate-limited-truncated" | "rate-limited-bad-gzip" => (429, "x".to_owned()),
            "rate-limited-delayed" => (429, "{}".to_owned()),
            "post_only" => (400, fixtures["reject_post_only"].to_string()),
            "reject" => (400, fixtures["reject_balance"].to_string()),
            "duplicate" => (409, fixtures["reject_duplicate"].to_string()),
            _ => (201, ack.to_string()),
        };

        let gate = Arc::clone(&self.ack_gate);
        let body_gate = Arc::clone(&self.body_gate);

        tokio::spawn(async move {
            let permit = gate.acquire().await.unwrap();
            permit.forget();

            if mode == "disconnect" {
                return;
            }

            let (length, encoding) = match mode.as_str() {
                "rate-limited-truncated" => (5, ""),
                "rate-limited-bad-gzip" => (body.len(), "Content-Encoding: gzip\r\n"),
                _ => (body.len(), ""),
            };
            let headers = format!(
                "HTTP/1.1 {status} Response\r\nContent-Length: {length}\r\n{encoding}Connection: close\r\n\r\n"
            );

            if mode == "rate-limited-delayed" {
                stream.write_all(headers.as_bytes()).await.unwrap();
                // Keep the body withheld until the test releases it: the
                // rejection must come from the 429 headers alone.
                let _body_permit = body_gate.acquire().await.unwrap();
                let _ = stream.write_all(body.as_bytes()).await;
                return;
            }

            let response = headers + &body;
            let _ = stream.write_all(response.as_bytes()).await;
        });
    }

    fn create(
        request: &Value,
        fixtures: &Value,
        orders: &Mutex<Value>,
        mode: &str,
        id: &str,
    ) -> Value {
        let now = jiff::Timestamp::now();
        let mut ack = fixtures["create"].clone();
        ack["order_id"] = id.into();
        ack["client_order_id"] = request["client_order_id"].clone();
        ack["fill_count"] = "0.00".into();
        ack["remaining_count"] = request["count"].clone();
        ack["ts_ms"] = now.as_millisecond().into();
        if mode == "delayed-partial" {
            ack["fill_count"] = "0.10".into();
            ack["remaining_count"] = "0.10".into();
        }

        if mode == "identity" {
            ack["client_order_id"] = "some-other-order".into();
        }

        if matches!(
            mode,
            "resting" | "fill-first" | "immediate" | "post_only" | "delayed-partial"
        ) {
            let mut order = fixtures["order"]["order"].clone();
            order["order_id"] = id.into();
            order["client_order_id"] = request["client_order_id"].clone();
            order["ticker"] = request["ticker"].clone();
            order["book_side"] = request["side"].clone();
            order["outcome_side"] = if request["side"] == "bid" {
                "yes"
            } else {
                "no"
            }
            .into();

            order["fill_count_fp"] = "0.00".into();
            order["remaining_count_fp"] = request["count"].clone();
            order["initial_count_fp"] = request["count"].clone();
            order["time_in_force"] = request["time_in_force"].clone();
            order["expiration_time"] =
                request
                    .get("expiration_time")
                    .map_or(Value::Null, |seconds| {
                        jiff::Timestamp::from_second(seconds.as_i64().unwrap())
                            .unwrap()
                            .to_string()
                            .into()
                    });

            if matches!(mode, "immediate" | "post_only") {
                order["status"] = "canceled".into();
                order["remaining_count_fp"] = "0.00".into();
                ack["remaining_count"] = "0.00".into();
            }

            order["yes_price_dollars"] = request["price"].clone();
            let price: Decimal = request["price"].as_str().unwrap().parse().unwrap();
            order["no_price_dollars"] = (Decimal::ONE - price).to_string().into();
            order["created_time"] = now.to_string().into();
            order["last_update_time"] = now.to_string().into();
            for key in [
                "taker_fees_dollars",
                "maker_fees_dollars",
                "taker_fill_cost_dollars",
                "maker_fill_cost_dollars",
            ] {
                order[key] = "0.000000".into();
            }

            orders.lock().unwrap()["orders"]
                .as_array_mut()
                .unwrap()
                .push(order);
        }

        ack
    }
}

async fn native_consumer(
    peer: &Peer,
) -> (
    ExecutionHarness,
    tokio::sync::mpsc::UnboundedReceiver<ExecutionEvent>,
    tokio::sync::mpsc::UnboundedReceiver<DataEvent>,
) {
    peer.market.lock().unwrap()["open_time"] = "2020-01-01T00:00:00Z".into();
    peer.market.lock().unwrap()["close_time"] = "2100-01-01T00:00:00Z".into();
    let instrument = bootstrap_instrument();
    let (harness, mut client, mut output, _data) = bootstrap_consumer(peer, &instrument, false);
    client.start().unwrap();
    let queued = connect_consuming_accounts(&mut client, &mut output).await;
    replay_bootstrap(&queued);
    harness.register_client(Box::new(client)).unwrap();
    (harness, output, _data)
}

fn native_order(
    harness: &ExecutionHarness,
    id: &str,
    side: OrderSide,
    post_only: bool,
) -> OrderAny {
    native_order_builder(harness, id, side)
        .post_only(post_only)
        .time_in_force(TimeInForce::Gtc)
        .build()
}

fn native_order_builder(harness: &ExecutionHarness, id: &str, side: OrderSide) -> OrderTestBuilder {
    let mut builder = OrderTestBuilder::new(OrderType::Limit);
    builder
        .trader_id(harness.trader_id())
        .strategy_id(StrategyId::from("NATIVE-001"))
        .instrument_id(bootstrap_instrument().id)
        .client_order_id(ClientOrderId::from(id))
        .side(side)
        .quantity(Quantity::from("1.25"))
        .price(Price::from("0.600000"));
    builder
}

fn native_submit(
    harness: &ExecutionHarness,
    order: &OrderAny,
    params: Option<nautilus_core::Params>,
) {
    native_try_submit(harness, order, params).unwrap();
}

fn native_try_submit(
    harness: &ExecutionHarness,
    order: &OrderAny,
    params: Option<nautilus_core::Params>,
) -> anyhow::Result<()> {
    harness
        .cache()
        .borrow_mut()
        .add_order(order.clone(), None, Some(harness.client_id()), false)
        .unwrap();
    let mut cmd = SubmitOrder::from_order(
        order,
        harness.trader_id(),
        Some(harness.client_id()),
        None,
        UUID4::new(),
        UnixNanos::default(),
    );
    cmd.params = params;
    harness
        .exec_engine()
        .borrow()
        .get_client(&harness.client_id())
        .unwrap()
        .submit_order(cmd)
}

/// Apply execution events until `signal`.
///
/// Route Cash through `Portfolio::update_account` while waiting for the signal.
async fn apply_until(
    output: &mut tokio::sync::mpsc::UnboundedReceiver<ExecutionEvent>,
    signal: impl std::future::Future<Output = ()>,
) -> Vec<OrderEventAny> {
    apply_until_observing(output, signal, |_| {}).await
}

async fn apply_until_observing(
    output: &mut tokio::sync::mpsc::UnboundedReceiver<ExecutionEvent>,
    signal: impl std::future::Future<Output = ()>,
    observe: impl Fn(&ExecutionEvent),
) -> Vec<OrderEventAny> {
    let mut orders = Vec::new();
    tokio::pin!(signal);

    loop {
        tokio::select! {
            biased;
            event = output.recv() => {
                let event = event.expect("execution output open");
                observe(&event);
                if let ExecutionEvent::Order(order) = &event {
                    orders.push(order.clone());
                }
                AsyncRunner::handle_exec_event(event);
            }
            () = &mut signal => break,
        }
    }

    orders
}

async fn native_wait(
    output: &mut tokio::sync::mpsc::UnboundedReceiver<ExecutionEvent>,
    done: impl Fn() -> bool,
) -> Vec<OrderEventAny> {
    native_wait_observing(output, |_| {}, done).await
}

async fn native_wait_observing(
    output: &mut tokio::sync::mpsc::UnboundedReceiver<ExecutionEvent>,
    observe: impl Fn(&ExecutionEvent),
    done: impl Fn() -> bool,
) -> Vec<OrderEventAny> {
    let mut events = Vec::new();

    loop {
        if done() {
            break;
        }

        tokio::select! {
            biased;
            event = output.recv() => {
                let event = event.unwrap();
                observe(&event);
                if let ExecutionEvent::Order(order) = &event {
                    events.push(order.clone());
                }
                AsyncRunner::handle_exec_event(event);
            }
            // Admission opens on the worker after the fill is applied, without another event.
            () = tokio::time::sleep(Duration::from_millis(2)) => {}
        }
    }

    events
}

fn native_dispatch(events: impl IntoIterator<Item = ExecutionEvent>) -> Vec<OrderEventAny> {
    let mut orders = Vec::new();

    for event in events {
        if let ExecutionEvent::Order(order) = &event {
            orders.push(order.clone());
        }

        AsyncRunner::handle_exec_event(event);
    }

    orders
}

fn assert_no_maker_order_reports(event: &ExecutionEvent) {
    // These peers contain only the submitted orders, which must use typed order events.
    if let ExecutionEvent::Report(report) = event {
        match report {
            ExecutionReport::Order(_)
            | ExecutionReport::Fill(_)
            | ExecutionReport::OrderWithFills(..) => {
                panic!("unexpected maker order reconciliation report: {report:?}");
            }
            ExecutionReport::MassStatus(mass) => {
                assert!(
                    mass.order_reports().is_empty() && mass.fill_reports().is_empty(),
                    "unexpected maker orders or fills in mass status: {mass:?}"
                );
            }
            ExecutionReport::Position(_) => {}
        }
    }
}

fn drain_maker_events(
    output: &mut tokio::sync::mpsc::UnboundedReceiver<ExecutionEvent>,
) -> Vec<OrderEventAny> {
    native_dispatch(
        std::iter::from_fn(|| output.try_recv().ok()).inspect(assert_no_maker_order_reports),
    )
}

fn native_status(harness: &ExecutionHarness, id: ClientOrderId) -> OrderStatus {
    harness.cache().borrow().order(&id).unwrap().status()
}

fn native_balance(harness: &ExecutionHarness) -> AccountBalance {
    let cache = harness.cache().borrow();
    let account = cache.account(&harness.account_id()).unwrap();
    account.last_event().unwrap().balances[0]
}

async fn maker_consumer(
    peer: &Peer,
) -> (
    ExecutionHarness,
    tokio::sync::mpsc::UnboundedReceiver<ExecutionEvent>,
    tokio::sync::mpsc::UnboundedReceiver<DataEvent>,
) {
    peer.market.lock().unwrap()["open_time"] = "2020-01-01T00:00:00Z".into();
    peer.market.lock().unwrap()["close_time"] = "2100-01-01T00:00:00Z".into();
    let config = peer
        .config
        .clone()
        .with_instrument_ids(vec![bootstrap_instrument().id]);
    let (harness, mut client, mut output, data) = scoped_client(peer, &config);
    let queued = connect_consuming_accounts(client.as_mut(), &mut output).await;
    assert!(queued.is_empty(), "unexpected bootstrap events: {queued:?}");
    harness.register_client(client).unwrap();
    (harness, output, data)
}

fn maker_ready(harness: &ExecutionHarness) -> bool {
    harness
        .exec_engine()
        .borrow()
        .get_client(&harness.client_id())
        .unwrap()
        .is_connected()
}

fn maker_reservations(harness: &ExecutionHarness) -> (Decimal, Decimal) {
    let state = harness
        .cache()
        .borrow()
        .account(&harness.account_id())
        .unwrap()
        .last_event()
        .unwrap();
    let info = state.info.unwrap();
    (
        dec(info
            .get("kalshi_working_reservations")
            .unwrap()
            .as_str()
            .unwrap()),
        dec(info
            .get("kalshi_unsettled_reservations")
            .unwrap()
            .as_str()
            .unwrap()),
    )
}

fn assert_maker_cash(
    harness: &ExecutionHarness,
    reported: bool,
    expected: [&str; 3],
    working: &str,
    unsettled: &str,
) {
    let cache = harness.cache().borrow();
    let account = cache.account(&harness.account_id()).unwrap();
    let AccountAny::Cash(cash) = &*account else {
        panic!("expected Cash account");
    };
    assert!(!cash.base.calculate_account_state);
    assert!(!cash.allow_borrowing);
    let state = account.last_event().unwrap();
    assert_eq!(state.is_reported, reported);
    let authoritative = account
        .events_ref()
        .iter()
        .rev()
        .find(|event| event.is_reported)
        .unwrap();
    let info = state.info.as_ref().unwrap();
    assert_eq!(state.ts_event, authoritative.ts_event);
    assert_eq!(
        info.get("kalshi_balance_observed_at"),
        authoritative
            .info
            .as_ref()
            .unwrap()
            .get("kalshi_balance_observed_at"),
    );
    assert_eq!(
        dec(info
            .get("kalshi_working_reservations")
            .unwrap()
            .as_str()
            .unwrap()),
        dec(working)
    );
    assert_eq!(
        dec(info
            .get("kalshi_unsettled_reservations")
            .unwrap()
            .as_str()
            .unwrap()),
        dec(unsettled)
    );
    assert_eq!(state.account_id, harness.account_id());
    assert_eq!(state.account_type, AccountType::Cash);
    let usd = Currency::USD();
    assert_eq!(state.base_currency, Some(usd));
    let [balance] = state.balances.as_slice() else {
        panic!("expected one USD balance");
    };
    assert_eq!(balance.currency, usd);
    assert_eq!(
        [balance.total, balance.locked, balance.free],
        expected.map(|value| { Money::from_decimal_exact(dec(value), usd).unwrap() })
    );
}

fn assert_maker_position(harness: &ExecutionHarness, order: &OrderAny, net: &str) {
    let cache = harness.cache().borrow();
    let positions = cache.positions_open(
        None,
        Some(&order.instrument_id()),
        None,
        Some(&harness.account_id()),
        None,
    );
    let expected = dec(net);
    assert_eq!(positions.len(), usize::from(!expected.is_zero()));
    if let [position] = positions.as_slice() {
        assert_eq!(position.trader_id, order.trader_id());
        assert_eq!(position.strategy_id, order.strategy_id());
        assert_eq!(position.instrument_id, order.instrument_id());
        assert_eq!(position.account_id, harness.account_id());
        assert_eq!(position.signed_decimal_qty(), expected);
    }
}

fn assert_maker_creates(peer: &Peer, orders: &[&OrderAny]) {
    let expected: Vec<_> = orders
        .iter()
        .map(|order| {
            let mut body = json!({
                "ticker": order.instrument_id().symbol.as_str(),
                "side": if order.order_side() == OrderSide::Buy { "bid" } else { "ask" },
                "count": order.quantity().as_decimal().normalize().to_string(),
                "price": format!("{:.4}", order.price().unwrap().as_decimal()),
                "client_order_id": order.client_order_id().as_str(),
                "time_in_force": "good_till_canceled", "post_only": true, "subaccount": 0,
                "exchange_index": 3, "self_trade_prevention_type": "taker_at_cross",
                "reduce_only": false, "cancel_order_on_pause": false,
            });
            if order.time_in_force() == TimeInForce::Gtd {
                body["expiration_time"] = 4_102_444_800_i64.into();
            }
            body
        })
        .collect();
    assert_eq!(*peer.submissions.writes.lock().unwrap(), expected);
    let lines = peer.scoped_positions.request_lines.lock().unwrap();
    assert_eq!(
        lines
            .iter()
            .filter(|line| *line == "POST /portfolio/events/orders HTTP/1.1")
            .count(),
        orders.len()
    );
    assert!(peer.batches.writes.lock().unwrap().is_empty());
}

fn assert_maker_events(
    harness: &ExecutionHarness,
    order: &OrderAny,
    venue: &str,
    events: &[OrderEventAny],
    expected: &[nautilus_model::events::OrderEventType],
) {
    use nautilus_model::events::OrderEventType::Submitted;

    assert_eq!(
        events
            .iter()
            .map(OrderEventAny::event_type)
            .collect::<Vec<_>>(),
        expected,
        "{events:?}"
    );
    for event in events {
        assert_eq!(event.trader_id(), order.trader_id());
        assert_eq!(event.strategy_id(), order.strategy_id());
        assert_eq!(event.instrument_id(), order.instrument_id());
        assert_eq!(event.client_order_id(), order.client_order_id());
        assert_eq!(event.account_id(), Some(harness.account_id()));
        assert_eq!(
            event.venue_order_id(),
            (event.event_type() != Submitted).then(|| VenueOrderId::from(venue))
        );
    }
}

fn assert_maker_fill(
    event: &OrderEventAny,
    side: OrderSide,
    trade: &str,
    terms: [&str; 2],
    time: jiff::Timestamp,
) {
    let OrderEventAny::Filled(fill) = event else {
        panic!("expected maker fill, received {event:?}");
    };
    assert_eq!(fill.trade_id, TradeId::from(trade));
    assert_eq!(fill.order_type, OrderType::Limit);
    assert_eq!(fill.order_side, side);
    assert_eq!(fill.last_qty, Quantity::from(terms[0]));
    assert_eq!(fill.last_px, Price::from(terms[1]));
    assert_eq!(
        fill.ts_event,
        UnixNanos::from(u64::try_from(time.as_nanosecond()).unwrap())
    );
    assert_eq!(fill.liquidity_side, LiquiditySide::Maker);
    assert_eq!(fill.currency, Currency::USD());
    assert_eq!(fill.commission, Some(Money::zero(Currency::USD())));
}

fn assert_maker_order(
    harness: &ExecutionHarness,
    initial: &OrderAny,
    venue: &str,
    status: OrderStatus,
    terms: [&str; 3],
    trade: Option<&str>,
) {
    let cache = harness.cache().borrow();
    let order = cache.order_ref(&initial.client_order_id()).unwrap();
    assert_eq!(order.status(), status);
    assert_eq!(order.client_order_id(), initial.client_order_id());
    assert_eq!(order.trader_id(), initial.trader_id());
    assert_eq!(order.strategy_id(), initial.strategy_id());
    assert_eq!(order.instrument_id(), initial.instrument_id());
    assert_eq!(order.venue_order_id(), Some(VenueOrderId::from(venue)));
    assert_eq!(order.account_id(), Some(harness.account_id()));
    assert_eq!(order.order_side(), initial.order_side());
    assert!(order.is_post_only());
    assert_eq!(order.time_in_force(), initial.time_in_force());
    assert_eq!(order.expire_time(), initial.expire_time());
    assert_eq!(order.quantity(), initial.quantity());
    assert_eq!(order.price(), Some(Price::from(terms[0])));
    assert_eq!(order.filled_qty(), Quantity::from(terms[1]));
    assert_eq!(order.leaves_qty(), Quantity::from(terms[2]));
    assert_eq!(
        order.trade_ids().into_iter().copied().collect::<Vec<_>>(),
        trade.map(TradeId::from).as_slice()
    );
}

#[rstest]
#[case(OrderSide::Buy, "bid", "0.750000", "0.250100")]
#[case(OrderSide::Sell, "ask", "0.500000", "0.500100")]
#[tokio::test]
async fn native_gtc_reserves_exact_funds_and_reconnects_without_replay(
    #[case] side: OrderSide,
    #[case] wire_side: &str,
    #[case] locked: &str,
    #[case] free: &str,
) {
    tokio::time::timeout(Duration::from_secs(78), async {
        let peer = Peer::with_timeout(None, 10).await;
        let (harness, mut output, _data) = native_consumer(&peer).await;
        let order = native_order(&harness, "native-gtc", side, false);

        let params = nautilus_core::Params::new(
            [
                ("self_trade_prevention_type".into(), "maker".into()),
                ("cancel_order_on_pause".into(), true.into()),
            ]
            .into(),
        );

        native_submit(&harness, &order, Some(params));
        let id = order.client_order_id();
        let mut events = native_wait(&mut output, || {
            native_status(&harness, id) == OrderStatus::Submitted
        })
        .await;

        let held = native_balance(&harness);
        assert_eq!(held.total.as_decimal(), dec("1.0001"));
        assert_eq!(held.locked.as_decimal(), dec(locked));
        assert_eq!(held.free.as_decimal(), dec(free));
        let duplicate = SubmitOrder::from_order(
            &order,
            harness.trader_id(),
            Some(harness.client_id()),
            None,
            UUID4::new(),
            UnixNanos::default(),
        );
        assert!(
            harness
                .exec_engine()
                .borrow()
                .get_client(&harness.client_id())
                .unwrap()
                .submit_order(duplicate)
                .is_err()
        );
        peer.submissions.ack_gate.add_permits(1);
        events.extend(
            native_wait(&mut output, || {
                native_status(&harness, id) == OrderStatus::Accepted
                    && harness
                        .exec_engine()
                        .borrow()
                        .get_client(&harness.client_id())
                        .unwrap()
                        .is_connected()
            })
            .await,
        );

        assert_eq!(
            events
                .iter()
                .filter(|e| matches!(e, OrderEventAny::Submitted(_)))
                .count(),
            1
        );
        assert_eq!(
            events
                .iter()
                .filter(|e| matches!(e, OrderEventAny::Accepted(_)))
                .count(),
            1
        );
        assert_eq!(events.len(), 2);
        let writes = peer.submissions.writes.lock().unwrap().clone();
        let mut expected =
            serde_json::from_str::<Value>(include_str!("../../test_data/rest_requests.json"))
                .unwrap()["native_gtc"]
                .clone();
        expected["ticker"] = serde_json::json!(order.instrument_id().symbol.as_str());
        expected["side"] = serde_json::json!(wire_side);
        assert_eq!(writes, vec![expected]);
        {
            let replay = native_reconnect(&harness, &mut output).await;
            assert!(replay.is_empty());
        }

        assert_eq!(native_balance(&harness), held);
        assert_eq!(native_status(&harness, id), OrderStatus::Accepted);
        assert_eq!(peer.submissions.writes.lock().unwrap().len(), 1);
        native_disconnect(&harness).await;
    })
    .await
    .unwrap();
}

fn dec(value: &str) -> Decimal {
    value.parse().unwrap()
}

#[rstest]
#[case::structured("rate-limited-json")]
#[case::empty("rate-limited-empty")]
#[case::truncated("rate-limited-truncated")]
#[case::bad_gzip("rate-limited-bad-gzip")]
#[case::delayed("rate-limited-delayed")]
#[case::lost_response("disconnect")]
#[tokio::test]
async fn single_submit_429_and_lost_response_recovery_at_shutdown(#[case] mode: &str) {
    // A LiveNode owns process-wide runtime state. Shared with the startup proof.
    let _node = LIVE_NODE.lock().await;

    tokio::time::timeout(Duration::from_secs(20), async {
        let peer = Peer::new(None).await;
        {
            let mut market = peer.market.lock().unwrap();
            market["open_time"] = "2020-01-01T00:00:00Z".into();
            market["close_time"] = "2100-01-01T00:00:00Z".into();
        }
        *peer.submissions.outcome.lock().unwrap() = mode.into();
        let account_id = peer.config.account_id;
        let trader_id = "TEST-001".into();
        let config = LiveNodeConfig {
            environment: Environment::Live,
            trader_id,
            exec_engine: LiveExecutionEngineConfig {
                reconciliation: false,
                inflight_check_interval_ms: 200,
                inflight_check_threshold_ms: 500,
                inflight_check_retries: 5,
                submission_recovery_policy: SubmissionRecoveryPolicy::RetainUnresolved,
                ..Default::default()
            },
            delay_post_stop: Duration::from_millis(50),
            ..Default::default()
        };
        let mut node = LiveNodeBuilder::from_config(config)
            .unwrap()
            .add_exec_client(
                None,
                Box::new(KalshiExecutionClientFactory::new()),
                Box::new(peer.config.clone()),
            )
            .unwrap()
            .build()
            .unwrap();
        let cache = node.kernel().cache.clone();
        let engine = Rc::downgrade(&node.kernel().exec_engine);
        let handle = node.handle();
        let instrument = bootstrap_instrument();
        let id = ClientOrderId::from(mode);
        let client = *KALSHI_CLIENT_ID;
        let order = OrderTestBuilder::new(OrderType::Limit)
            .trader_id(trader_id)
            .strategy_id(StrategyId::from("NATIVE-001"))
            .instrument_id(instrument.id)
            .client_order_id(id)
            .side(OrderSide::Buy)
            .quantity(Quantity::from("1.25"))
            .price(Price::from("0.600000"))
            .time_in_force(TimeInForce::Gtc)
            .build();
        cache.borrow_mut().add_instrument(instrument.into()).unwrap();
        let queries = Rc::new(Cell::new(0));
        let status = || cache.borrow().order(&id).unwrap().status();
        let locked = || {
            let cache = cache.borrow();
            let account = cache.account(&account_id).unwrap();
            account.last_event().unwrap().balances[0].locked.as_decimal()
        };
        let driver = async {
            wait_until_async(|| async { handle.is_running() }, Duration::from_secs(8)).await;
            msgbus::register_trading_command_endpoint(
                MessagingSwitchboard::exec_engine_execute(),
                TypedIntoHandler::from({
                    let queries = queries.clone();
                    move |command: TradingCommand| {
                        if matches!(&command, TradingCommand::QueryOrder(q) if q.client_order_id == id) {
                            queries.set(queries.get() + 1);
                        }
                        engine.upgrade().unwrap().borrow().execute(command);
                    }
                }),
            );
            msgbus::send_trading_command(
                MessagingSwitchboard::exec_engine_queue_execute(),
                TradingCommand::SubmitOrder(SubmitOrder::from_order(
                    &order,
                    trader_id,
                    Some(client),
                    None,
                    UUID4::new(),
                    get_atomic_clock_realtime().get_time_ns(),
                )),
            );
            peer.submissions.written.notified().await;
            wait_until_async(
                || async { status() == OrderStatus::Submitted && locked() == dec("0.75") },
                Duration::from_secs(2),
            )
            .await;
            peer.submissions.ack_gate.add_permits(1);

            if mode == "rate-limited-delayed" {
                // The body stays withheld until the order is Rejected and the
                // locked cash is zero: the rejection must come from the 429
                // headers alone, before any body arrives.
                wait_until_async(
                    || async { status() == OrderStatus::Rejected && locked() == Decimal::ZERO },
                    Duration::from_secs(5),
                )
                .await;
                peer.submissions.body_gate.add_permits(1);
            }

            if mode == "disconnect" {
                wait_until_async(|| async { queries.get() > 0 }, Duration::from_secs(3)).await;
                assert_eq!(status(), OrderStatus::Submitted);
                let fixtures = serde_json::from_str(include_str!("../../test_data/rest_responses.json")).unwrap();
                let request = peer.submissions.writes.lock().unwrap()[0].clone();
                SubmissionPeer::create(&request, &fixtures, &peer.orders, "resting", "late-order");
                wait_until_async(|| async { status() == OrderStatus::Accepted }, Duration::from_secs(7)).await;
            } else {
                // Allow the node to run all five inflight checks and exhaust the original budget
                tokio::time::sleep(Duration::from_millis(3_500)).await;
            }

            handle.stop();
        };

        let (shutdown, ()) = tokio::join!(node.run_with_mode(NodeRunMode::Hosted), driver);
        assert_eq!(node.state(), NodeState::Stopped);
        let writes = peer.submissions.writes.lock().unwrap();
        assert_eq!(writes.len(), 1);
        assert_eq!(writes[0]["client_order_id"], id.as_str());
        let cache = cache.borrow();
        let order = cache.order(&id).unwrap();
        let inflight = cache.orders_inflight_count(None, None, None, None, None);
        eprintln!(
            "id={id} posts={} status={:?} queries={} inflight={inflight} locked={} shutdown={shutdown:?}",
            writes.len(),
            order.status(),
            queries.get(),
            locked()
        );
        let mut events = order.events().into_iter().skip(1);
        assert!(matches!(events.next(), Some(OrderEventAny::Submitted(_))));
        if mode == "disconnect" {
            assert!(queries.get() > 0);
            assert_eq!(order.venue_order_id(), Some("late-order".into()));
            assert!(matches!(events.next(), Some(OrderEventAny::Accepted(_))));
        } else {
            assert_eq!(order.status(), OrderStatus::Rejected);
            assert_eq!(queries.get(), 0);
            assert_eq!(inflight, 0);
            assert_eq!(cache.orders_open_count(None, None, None, None, None), 0);
            assert_eq!(cache.orders_active_local_count(None, None, None, None, None), 0);
            let Some(OrderEventAny::Rejected(rejection)) = events.next() else {
                panic!("expected OrderRejected for {id}");
            };
            assert_eq!(rejection.client_order_id, id);
            assert_eq!(rejection.reason.as_str(), "rate limited (HTTP 429)");
            assert!(!rejection.due_post_only);
            assert_eq!(locked(), Decimal::ZERO);
        }
        assert!(events.next().is_none());
        shutdown.unwrap();
    })
    .await
    .unwrap();
}

#[rstest]
#[case("unknown", OrderStatus::Submitted, "0.750000")]
#[case("duplicate", OrderStatus::Submitted, "0.750000")]
#[case("reject", OrderStatus::Rejected, "0")]
#[case("post_only", OrderStatus::Rejected, "0")]
#[case("identity", OrderStatus::Submitted, "0.750000")]
#[tokio::test]
async fn native_gtc_failures_preserve_the_evidence_authority(
    #[case] mode: &str,
    #[case] expected: OrderStatus,
    #[case] locked: &str,
) {
    tokio::time::timeout(Duration::from_secs(18), async {
        let peer = Peer::with_timeout(None, 10).await;
        *peer.submissions.outcome.lock().unwrap() = mode.into();
        let (harness, mut output, _data) = native_consumer(&peer).await;
        let order = native_order(
            &harness,
            "native-outcome",
            OrderSide::Buy,
            mode == "post_only",
        );
        native_submit(&harness, &order, None);
        peer.submissions.ack_gate.add_permits(1);
        let id = order.client_order_id();
        let mut submitted = false;
        let mut events = Vec::new();

        loop {
            let event = output.recv().await.unwrap();
            if let ExecutionEvent::Order(order) = &event {
                submitted |= matches!(order, OrderEventAny::Submitted(_));
                events.push(order.clone());
            }

            let recovered = submitted
                && matches!(&event, ExecutionEvent::Account(_))
                && !peer.submissions.writes.lock().unwrap().is_empty();
            AsyncRunner::handle_exec_event(event);

            if recovered
                && native_status(&harness, id) == expected
                && native_balance(&harness).locked.as_decimal() == dec(locked)
            {
                break;
            }
        }

        assert_eq!(
            events
                .iter()
                .filter(|event| matches!(event, OrderEventAny::Submitted(_)))
                .count(),
            1
        );
        assert_eq!(
            events
                .iter()
                .filter(|event| matches!(event, OrderEventAny::Rejected(_)))
                .count(),
            usize::from(mode == "reject" || mode == "post_only")
        );
        assert!(
            !events
                .iter()
                .any(|event| matches!(event, OrderEventAny::Denied(_)))
        );

        for event in &events {
            if let OrderEventAny::Rejected(rejected) = event {
                assert_eq!(rejected.due_post_only, mode == "post_only");
                assert_eq!(
                    rejected.reason.as_str(),
                    if mode == "post_only" {
                        "Post-only order would cross"
                    } else {
                        "Insufficient balance"
                    }
                );
            }
        }

        assert_eq!(peer.submissions.writes.lock().unwrap().len(), 1);
        assert_eq!(native_balance(&harness).total.as_decimal(), dec("1.0001"));
        assert_eq!(
            native_balance(&harness).free.as_decimal(),
            dec("1.0001") - dec(locked)
        );
        native_disconnect(&harness).await;
    })
    .await
    .unwrap();
}

#[allow(
    clippy::await_holding_refcell_ref,
    reason = "single-threaded harness holds the client borrow only while collecting mass reports"
)]
#[rstest]
#[tokio::test]
async fn native_post_only_rejection_recovers_and_allows_following_order() {
    tokio::time::timeout(Duration::from_secs(150), async {
        let peer = Peer::with_timeout(None, 10).await;
        *peer.submissions.outcome.lock().unwrap() = "post_only".into();
        let (harness, mut output, _data) = native_consumer(&peer).await;
        let rejected = native_order(&harness, "post-only-rejected", OrderSide::Buy, true);
        native_submit(&harness, &rejected, None);
        peer.submissions.ack_gate.add_permits(1);

        let rejected_seen = Cell::new(false);
        let accounts_after_rejection = Cell::new(0);
        let rejected_events = native_wait_observing(
            &mut output,
            |event| match event {
                ExecutionEvent::Order(OrderEventAny::Rejected(_)) => rejected_seen.set(true),
                ExecutionEvent::Account(_) if rejected_seen.get() => {
                    accounts_after_rejection.set(accounts_after_rejection.get() + 1);
                }
                _ => {}
            },
            || {
                accounts_after_rejection.get() >= 2
                    && native_status(&harness, rejected.client_order_id()) == OrderStatus::Rejected
                    && maker_ready(&harness)
            },
        )
        .await;

        assert_eq!(rejected_events.len(), 2);
        assert!(matches!(rejected_events[0], OrderEventAny::Submitted(_)));
        assert!(matches!(rejected_events[1], OrderEventAny::Rejected(_)));
        assert_eq!(
            rejected_events
                .iter()
                .filter(|event| matches!(event, OrderEventAny::Rejected(_)))
                .count(),
            1
        );
        assert!(
            !rejected_events
                .iter()
                .any(|event| matches!(event, OrderEventAny::Denied(_)))
        );

        let rejection = rejected_events
            .iter()
            .find_map(|event| match event {
                OrderEventAny::Rejected(event) => Some(event),
                _ => None,
            })
            .unwrap();

        assert!(rejection.due_post_only);
        assert_eq!(rejection.reason.as_str(), "Post-only order would cross");

        let venue_update =
            jiff::Timestamp::from_nanosecond(i128::from(rejection.ts_event.as_u64()) + 1).unwrap();
        peer.orders.lock().unwrap()["orders"][0]["last_update_time"] =
            venue_update.to_string().into();
        assert!(native_reconnect(&harness, &mut output).await.is_empty());

        let mass = {
            let engine = harness.exec_engine().borrow();
            let client = engine.get_client(&harness.client_id()).unwrap();
            client.generate_mass_status(Some(1)).await.unwrap().unwrap()
        };

        let report = &mass.order_reports()[&VenueOrderId::from("native-1")];
        assert!(mass.reports_complete());
        assert_eq!(mass.order_reports().len(), 1);
        assert!(mass.fill_reports().is_empty());
        assert!(mass.position_reports().is_empty());
        assert_eq!(report.client_order_id, Some(rejected.client_order_id()));
        assert_eq!(report.venue_order_id, VenueOrderId::from("native-1"));
        assert_eq!(report.order_status, OrderStatus::Rejected);
        assert_eq!(report.quantity, Quantity::from("1.25"));
        assert_eq!(report.filled_qty.as_decimal(), Decimal::ZERO);
        assert_eq!(report.price, Some(Price::from("0.600000")));
        assert_eq!(report.ts_last.as_u64(), rejection.ts_event.as_u64() + 1);
        assert!(report.post_only);

        let balance = native_balance(&harness);

        let config = ExecutionManagerConfig {
            trader_id: harness.trader_id(),
            ..Default::default()
        };

        let mut manager =
            ExecutionManager::new(harness.clock().clone(), harness.cache().clone(), config)
                .unwrap();
        let result = manager.reconcile_execution_mass_status(&mass, harness.exec_engine());
        assert!(result.events.is_empty());
        assert!(result.external_orders.is_empty());
        assert!(result.unresolved_positions.is_empty());
        assert_eq!(native_balance(&harness), balance);
        {
            let cache = harness.cache().borrow();
            let cached = cache.order(&rejected.client_order_id()).unwrap();
            assert_eq!(cached.status(), OrderStatus::Rejected);
            assert_eq!(cached.quantity(), Quantity::from("1.25"));
            assert_eq!(cached.filled_qty().as_decimal(), Decimal::ZERO);
            assert!(cache.orders_open(None, None, None, None, None).is_empty());
            assert!(
                cache
                    .positions_open(None, None, None, Some(&harness.account_id()), None)
                    .is_empty()
            );
        }

        let canceled = peer.orders.lock().unwrap()["orders"][0].clone();
        for mode in ["resting", "filled", "identity"] {
            let mut source = canceled.clone();

            match mode {
                "resting" => {
                    source["status"] = "resting".into();
                    source["remaining_count_fp"] = "1.25".into();
                }
                "filled" => {
                    source["status"] = "executed".into();
                    source["fill_count_fp"] = "1.25".into();
                }
                "identity" => source["client_order_id"] = "identity-conflict".into(),
                _ => unreachable!(),
            }

            *peer.orders.lock().unwrap() = json!({"orders": [source], "cursor": ""});

            let error = {
                let engine = harness.exec_engine().borrow();
                let client = engine.get_client(&harness.client_id()).unwrap();
                client.generate_mass_status(Some(1)).await.unwrap_err()
            };

            let expected = if mode == "identity" {
                "cached client order identity mismatch"
            } else {
                "venue evidence conflicts with an unsent Kalshi order"
            };

            let actual = error.to_string();
            assert!(
                actual == expected
                    || mode == "identity" && actual == "private venue order binding mismatch",
                "{error}"
            );
            assert_eq!(
                native_status(&harness, rejected.client_order_id()),
                OrderStatus::Rejected
            );
            assert_eq!(native_balance(&harness), balance);
        }

        *peer.orders.lock().unwrap() = json!({"orders": [canceled], "cursor": ""});
        assert!(native_reconnect(&harness, &mut output).await.is_empty());

        *peer.submissions.outcome.lock().unwrap() = "resting".into();
        let following = native_order(&harness, "post-only-following", OrderSide::Buy, false);
        native_submit(&harness, &following, None);
        peer.submissions.ack_gate.add_permits(1);

        let following_events = native_wait(&mut output, || {
            native_status(&harness, following.client_order_id()) == OrderStatus::Accepted
                && harness
                    .exec_engine()
                    .borrow()
                    .get_client(&harness.client_id())
                    .unwrap()
                    .is_connected()
        })
        .await;

        assert_eq!(following_events.len(), 2);
        assert!(matches!(following_events[0], OrderEventAny::Submitted(_)));
        assert!(matches!(following_events[1], OrderEventAny::Accepted(_)));
        {
            let writes = peer.submissions.writes.lock().unwrap();
            assert_eq!(writes.len(), 2);
            assert_eq!(writes[0]["post_only"], true);
            assert_eq!(writes[1]["post_only"], false);
        }

        native_disconnect(&harness).await;
    })
    .await
    .unwrap();
}

#[allow(
    clippy::await_holding_refcell_ref,
    reason = "single-threaded harness holds the client borrow only while collecting mass reports"
)]
#[rstest]
#[tokio::test]
async fn native_unsent_rejection_is_not_recovered_by_mass_status() {
    tokio::time::timeout(Duration::from_secs(78), async {
        let peer = Peer::with_timeout(None, 10).await;
        let (harness, mut output, _data) = native_consumer(&peer).await;
        let instrument = bootstrap_instrument();
        let mut order = native_order(&harness, "unsent-rejection", OrderSide::Buy, false);
        let submitted_at = get_atomic_clock_realtime().get_time_ns();
        let rejected_at = UnixNanos::from(submitted_at.as_u64() + 1);
        order
            .apply(OrderEventAny::Submitted(OrderSubmitted::new(
                order.trader_id(),
                order.strategy_id(),
                instrument.id,
                order.client_order_id(),
                harness.account_id(),
                UUID4::new(),
                submitted_at,
                submitted_at,
            )))
            .unwrap();
        order
            .apply(OrderEventAny::Rejected(OrderRejected::new(
                order.trader_id(),
                order.strategy_id(),
                instrument.id,
                order.client_order_id(),
                harness.account_id(),
                "Order was not sent".into(),
                UUID4::new(),
                rejected_at,
                rejected_at,
                false,
                false,
            )))
            .unwrap();
        harness
            .cache()
            .borrow_mut()
            .add_order(order, None, Some(harness.client_id()), false)
            .unwrap();
        assert!(native_reconnect(&harness, &mut output).await.is_empty());
        let balance = native_balance(&harness);

        let fixtures: Value =
            serde_json::from_str(include_str!("../../test_data/rest_responses.json")).unwrap();
        let mut source = fixtures["order"]["order"].clone();
        let venue_update = jiff::Timestamp::from_nanosecond(i128::from(rejected_at.as_u64()))
            .unwrap()
            .to_string();
        source["order_id"] = "unsent-venue".into();
        source["client_order_id"] = "unsent-rejection".into();
        source["ticker"] = instrument.id.symbol.as_str().into();
        source["book_side"] = "bid".into();
        source["outcome_side"] = "yes".into();
        source["status"] = "canceled".into();
        source["fill_count_fp"] = "0.00".into();
        source["remaining_count_fp"] = "0.00".into();
        source["initial_count_fp"] = "1.25".into();
        source["yes_price_dollars"] = "0.6000".into();
        source["no_price_dollars"] = "0.4000".into();
        source["created_time"] = venue_update.clone().into();
        source["last_update_time"] = venue_update.into();
        *peer.orders.lock().unwrap() = json!({"orders": [source], "cursor": ""});

        let error = {
            let engine = harness.exec_engine().borrow();
            let client = engine.get_client(&harness.client_id()).unwrap();
            client.generate_mass_status(Some(1)).await.unwrap_err()
        };

        assert_eq!(
            error.to_string(),
            "venue evidence conflicts with an unsent Kalshi order"
        );
        assert_eq!(native_balance(&harness), balance);
        {
            let cache = harness.cache().borrow();
            let cached = cache
                .order(&ClientOrderId::from("unsent-rejection"))
                .unwrap();
            assert_eq!(cached.status(), OrderStatus::Rejected);
            assert_eq!(cached.quantity(), Quantity::from("1.25"));
            assert_eq!(cached.filled_qty().as_decimal(), Decimal::ZERO);
            assert!(cached.events().iter().any(|event| matches!(
                event,
                OrderEventAny::Rejected(event)
                    if event.reason.as_str() == "Order was not sent" && !event.due_post_only
            )));
            assert!(cache.orders_open(None, None, None, None, None).is_empty());
            assert!(
                cache
                    .positions_open(None, None, None, Some(&harness.account_id()), None)
                    .is_empty()
            );
        }

        native_disconnect(&harness).await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn native_private_notice_keeps_submissions_admitted_during_recovery() {
    tokio::time::timeout(Duration::from_secs(18), async {
        let peer = Peer::with_timeout(None, 10).await;
        peer.balance.lock().unwrap()["balance_dollars"] = "3.000100".into();
        peer.submissions.ack_gate.add_permits(3);
        let (harness, mut output, _data) = native_consumer(&peer).await;

        let execute = |order: &OrderAny| {
            let command = SubmitOrder::from_order(
                order,
                harness.trader_id(),
                Some(harness.client_id()),
                None,
                UUID4::new(),
                UnixNanos::default(),
            );
            harness
                .exec_engine()
                .borrow()
                .execute(TradingCommand::SubmitOrder(command));
        };

        let first = native_order(&harness, "notice-first", OrderSide::Buy, false);
        execute(&first);
        let events = native_wait(&mut output, || {
            native_status(&harness, first.client_order_id()) == OrderStatus::Accepted
                && harness
                    .exec_engine()
                    .borrow()
                    .get_client(&harness.client_id())
                    .unwrap()
                    .is_connected()
        })
        .await;

        assert_eq!(events.len(), 2);
        assert!(matches!(events[0], OrderEventAny::Submitted(_)));
        assert!(matches!(events[1], OrderEventAny::Accepted(_)));
        let session = harness
            .cache()
            .borrow()
            .account(&harness.account_id())
            .unwrap()
            .last_event()
            .unwrap()
            .info;
        let mut notification =
            serde_json::from_str::<Value>(include_str!("../../test_data/websocket_messages.json"))
                .unwrap()["order_native"]
                .clone();
        notification["msg"]["ticker"] = bootstrap_instrument().id.symbol.as_str().into();
        *peer.notification.lock().unwrap() = Some(notification);
        peer.notification_ready.notify_one();
        let during = native_order(&harness, "notice-during-recovery", OrderSide::Buy, false);

        loop {
            let event = output.recv().await.unwrap();
            if let ExecutionEvent::Account(account) = &event
                && account.info != session
            {
                assert!(
                    !harness
                        .exec_engine()
                        .borrow()
                        .get_client(&harness.client_id())
                        .unwrap()
                        .is_connected()
                );

                execute(&during);
                AsyncRunner::handle_exec_event(event);
                break;
            }

            AsyncRunner::handle_exec_event(event);
        }

        let events = native_wait(&mut output, || {
            native_status(&harness, during.client_order_id()) == OrderStatus::Accepted
                && harness
                    .exec_engine()
                    .borrow()
                    .get_client(&harness.client_id())
                    .unwrap()
                    .is_connected()
        })
        .await;

        assert!(
            !events
                .iter()
                .any(|event| matches!(event, OrderEventAny::Denied(_)))
        );

        let second = native_order(&harness, "notice-second", OrderSide::Sell, false);
        execute(&second);
        let events = native_wait(&mut output, || {
            native_status(&harness, second.client_order_id()) == OrderStatus::Accepted
        })
        .await;

        assert_eq!(events.len(), 2);
        assert!(matches!(events[0], OrderEventAny::Submitted(_)));
        assert!(matches!(events[1], OrderEventAny::Accepted(_)));
        let balance = native_balance(&harness);
        assert_eq!(balance.total.as_decimal(), dec("3.000100"));
        assert_eq!(balance.locked.as_decimal(), dec("2.000000"));
        assert_eq!(balance.free.as_decimal(), dec("1.000100"));
        assert_eq!(
            native_status(&harness, first.client_order_id()),
            OrderStatus::Accepted
        );
        let writes = peer.submissions.writes.lock().unwrap().clone();
        assert_eq!(writes.len(), 3);
        assert_eq!(writes[0]["client_order_id"], "notice-first");
        assert_eq!(writes[0]["side"], "bid");
        assert_eq!(writes[1]["client_order_id"], "notice-during-recovery");
        assert_eq!(writes[1]["side"], "bid");
        assert_eq!(writes[2]["client_order_id"], "notice-second");
        assert_eq!(writes[2]["side"], "ask");
        native_disconnect(&harness).await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn native_gtc_competing_orders_dispatch_beyond_free_cash() {
    tokio::time::timeout(Duration::from_secs(18), async {
        let peer = Peer::with_timeout(None, 10).await;
        let (harness, mut output, _data) = native_consumer(&peer).await;
        let a = native_order(&harness, "competing-a", OrderSide::Buy, false);
        let b = native_order(&harness, "competing-b", OrderSide::Buy, false);
        native_submit(&harness, &a, None);
        native_submit(&harness, &b, None);

        // Kalshi decides whether the balance funds both; the holds only report committed cash
        native_wait(&mut output, || {
            native_status(&harness, a.client_order_id()) == OrderStatus::Submitted
                && native_status(&harness, b.client_order_id()) == OrderStatus::Submitted
        })
        .await;

        wait_until_async(
            || async { peer.submissions.writes.lock().unwrap().len() == 2 },
            Duration::from_secs(5),
        )
        .await;

        let balance = native_balance(&harness);
        assert_eq!(balance.total.as_decimal(), dec("1.0001"));
        assert_eq!(balance.locked.as_decimal(), dec("1.0001"));
        assert_eq!(balance.free.as_decimal(), Decimal::ZERO);
        peer.submissions.ack_gate.add_permits(2);
        native_wait(&mut output, || {
            native_status(&harness, a.client_order_id()) == OrderStatus::Accepted
                && native_status(&harness, b.client_order_id()) == OrderStatus::Accepted
        })
        .await;

        native_disconnect(&harness).await;
    })
    .await
    .unwrap();
}

#[rstest]
#[case("ioc_post_only")]
#[case("fok_post_only")]
#[case("gtd")]
#[case("day")]
#[case("market")]
#[case("reduce_only")]
#[case("quote_qty")]
#[case("display")]
#[case("fraction")]
#[case("precision")]
#[case("off_grid")]
#[case("stp")]
#[case("pause")]
#[case("params")]
#[tokio::test]
async fn native_gtc_invalid_instructions_never_submit(#[case] scenario: &str) {
    tokio::time::timeout(Duration::from_secs(12), async {
        let peer = Peer::with_timeout(None, 10).await;
        let (harness, mut output, _data) = native_consumer(&peer).await;

        let mut builder = OrderTestBuilder::new(if scenario == "market" {
            OrderType::Market
        } else {
            OrderType::Limit
        });

        builder
            .trader_id(harness.trader_id())
            .strategy_id(StrategyId::from("NATIVE-001"))
            .instrument_id(bootstrap_instrument().id)
            .client_order_id(ClientOrderId::from("invalid-gtc"))
            .side(OrderSide::Buy)
            .quantity(Quantity::from(if scenario == "fraction" {
                "0.001"
            } else {
                "1.25"
            }))
            .price(Price::from(match scenario {
                "precision" => "0.600001",
                "off_grid" => "0.600100",
                _ => "0.600000",
            }))
            .time_in_force(match scenario {
                "ioc_post_only" => TimeInForce::Ioc,
                "fok_post_only" => TimeInForce::Fok,
                "gtd" => TimeInForce::Gtd,
                "day" => TimeInForce::Day,
                _ => TimeInForce::Gtc,
            })
            .reduce_only(scenario == "reduce_only")
            .post_only(matches!(scenario, "ioc_post_only" | "fok_post_only"))
            .quote_quantity(scenario == "quote_qty");

        if scenario == "gtd" {
            builder.expire_time(UnixNanos::from(u64::MAX));
        }

        if scenario == "display" {
            builder.display_qty(Quantity::from("0.25"));
        }

        let order = builder.build();

        let params = match scenario {
            "stp" => Some(nautilus_core::Params::new(
                [("self_trade_prevention_type".into(), "none".into())].into(),
            )),
            "pause" => Some(nautilus_core::Params::new(
                [("cancel_order_on_pause".into(), "true".into())].into(),
            )),
            "params" => Some(nautilus_core::Params::new(
                [("subaccount".into(), 1.into())].into(),
            )),
            _ => None,
        };

        native_submit(&harness, &order, params);
        let events = native_wait(&mut output, || {
            native_status(&harness, order.client_order_id()) == OrderStatus::Denied
        })
        .await;

        assert_eq!(events.len(), 1);

        let OrderEventAny::Denied(denied) = &events[0] else {
            panic!("expected Denied");
        };

        assert_eq!(denied.client_order_id, order.client_order_id());
        assert_eq!(denied.strategy_id, order.strategy_id());
        assert_eq!(denied.trader_id, harness.trader_id());
        assert_eq!(denied.instrument_id, order.instrument_id());

        let expected = match scenario {
            "ioc_post_only" | "fok_post_only" => {
                "VALIDATION_FAILED: Kalshi post-only requires GTC or GTD"
            }
            "gtd" => "VALIDATION_FAILED: Kalshi GTD expiry must use whole Unix seconds",
            "day" => "UNSUPPORTED_TIME_IN_FORCE: DAY",
            "market" => "UNSUPPORTED_ORDER_TYPE: MARKET",
            "reduce_only" => "UNSUPPORTED_REDUCE_ONLY",
            "quote_qty" => "UNSUPPORTED_QUOTE_QUANTITY",
            "display" => "VALIDATION_FAILED: unsupported Kalshi limit instruction combination",
            "fraction" | "precision" => "VALIDATION_FAILED: invalid exact Kalshi quantity or price",
            "off_grid" => "VALIDATION_FAILED: Kalshi price is off the market grid",
            "stp" => "VALIDATION_FAILED: unsupported Kalshi self-trade prevention",
            "pause" => "VALIDATION_FAILED: invalid Kalshi cancel-on-pause",
            "params" => "VALIDATION_FAILED: unsupported Kalshi submission parameter",
            _ => unreachable!(),
        };

        assert_eq!(denied.reason.as_str(), expected);
        assert_eq!(
            *peer.submissions.writes.lock().unwrap(),
            Vec::<Value>::new()
        );
        assert_eq!(native_balance(&harness).locked.as_decimal(), Decimal::ZERO);
        assert_eq!(native_balance(&harness).free.as_decimal(), dec("1.0001"));
        native_disconnect(&harness).await;
    })
    .await
    .unwrap();
}

#[rstest]
#[case("trader")]
#[case("client")]
#[case("strategy")]
#[case("instrument")]
#[case("order_init")]
#[tokio::test]
async fn native_gtc_command_identity_cannot_replace_cached_terms(#[case] field: &str) {
    tokio::time::timeout(Duration::from_secs(12), async {
        let peer = Peer::with_timeout(None, 10).await;
        let (harness, mut output, _data) = native_consumer(&peer).await;
        let order = native_order(&harness, "identity-gtc", OrderSide::Buy, false);
        harness
            .cache()
            .borrow_mut()
            .add_order(order.clone(), None, Some(harness.client_id()), false)
            .unwrap();
        let mut cmd = SubmitOrder::from_order(
            &order,
            harness.trader_id(),
            Some(harness.client_id()),
            None,
            UUID4::new(),
            UnixNanos::default(),
        );

        match field {
            "trader" => cmd.trader_id = "OTHER-001".into(),
            "client" => cmd.client_id = Some("OTHER".into()),
            "strategy" => cmd.strategy_id = "OTHER-001".into(),
            "instrument" => cmd.instrument_id = "OTHER.KALSHI".into(),
            "order_init" => cmd.order_init.quantity = Quantity::from("1.00"),
            _ => unreachable!(),
        }

        let error = harness
            .exec_engine()
            .borrow()
            .get_client(&harness.client_id())
            .unwrap()
            .submit_order(cmd)
            .unwrap_err();
        assert_eq!(
            error.to_string(),
            "Kalshi submission command or cached identity mismatch"
        );
        assert_eq!(
            native_status(&harness, order.client_order_id()),
            OrderStatus::Initialized
        );
        assert_eq!(native_balance(&harness).locked.as_decimal(), Decimal::ZERO);
        assert_eq!(peer.submissions.writes.lock().unwrap().len(), 0);
        assert!(output.try_recv().is_err());
        native_disconnect(&harness).await;
    })
    .await
    .unwrap();
}

#[rstest]
#[case("command")]
#[case("cached")]
#[case("order")]
#[tokio::test]
async fn native_position_binding_cannot_select_another_strategy(#[case] binding: &str) {
    tokio::time::timeout(Duration::from_secs(12), async {
        let peer = Peer::with_timeout(None, 10).await;
        let (harness, mut output, _data) = native_consumer(&peer).await;
        let mut order = native_order(&harness, "position-binding", OrderSide::Buy, false);
        let position_id = PositionId::from(format!("{}-OTHER-002", order.instrument_id()));
        if binding == "order" {
            order.set_position_id(Some(position_id));
        }

        harness
            .cache()
            .borrow_mut()
            .add_order(
                order.clone(),
                (binding == "cached").then_some(position_id),
                Some(harness.client_id()),
                false,
            )
            .unwrap();
        let cmd = SubmitOrder::from_order(
            &order,
            harness.trader_id(),
            Some(harness.client_id()),
            (binding == "command").then_some(position_id),
            UUID4::new(),
            UnixNanos::default(),
        );
        harness
            .exec_engine()
            .borrow()
            .get_client(&harness.client_id())
            .unwrap()
            .submit_order(cmd)
            .unwrap();

        let events = native_wait(&mut output, || {
            native_status(&harness, order.client_order_id()) == OrderStatus::Denied
        })
        .await;

        assert_eq!(events.len(), 1);

        let OrderEventAny::Denied(denied) = &events[0] else {
            panic!("expected Denied")
        };

        assert_eq!(
            denied.reason.as_str(),
            "VALIDATION_FAILED: Kalshi NETTING position binding must match the submitting strategy"
        );
        assert_eq!(peer.submissions.writes.lock().unwrap().len(), 0);
        assert_eq!(native_balance(&harness).locked.as_decimal(), Decimal::ZERO);
        assert_eq!(native_balance(&harness).total.as_decimal(), dec("1.0001"));
        native_disconnect(&harness).await;
    })
    .await
    .unwrap();
}

#[rstest]
#[case(
    OrderSide::Buy,
    "0.250000",
    "1.25",
    false,
    false,
    TimeInForce::Gtc,
    "1.25"
)]
#[case(
    OrderSide::Sell,
    "0.500000",
    "-1.25",
    false,
    false,
    TimeInForce::Gtc,
    "1.25"
)]
#[case(
    OrderSide::Buy,
    "0.250000",
    "1.25",
    true,
    false,
    TimeInForce::Gtc,
    "1.25"
)]
#[case(
    OrderSide::Sell,
    "0.500000",
    "-1.25",
    true,
    false,
    TimeInForce::Gtc,
    "1.25"
)]
#[case(
    OrderSide::Buy,
    "0.250000",
    "1.25",
    true,
    true,
    TimeInForce::Gtc,
    "1.25"
)]
#[case(
    OrderSide::Sell,
    "0.500000",
    "-1.25",
    true,
    true,
    TimeInForce::Gtc,
    "1.25"
)]
#[case(
    OrderSide::Buy,
    "0.250000",
    "1.25",
    false,
    false,
    TimeInForce::Ioc,
    "1.25"
)]
#[case(
    OrderSide::Sell,
    "0.500000",
    "-1.25",
    false,
    false,
    TimeInForce::Ioc,
    "1.25"
)]
#[case(
    OrderSide::Buy,
    "0.250000",
    "1.25",
    false,
    false,
    TimeInForce::Fok,
    "1.25"
)]
#[case(
    OrderSide::Sell,
    "0.500000",
    "-1.25",
    false,
    false,
    TimeInForce::Fok,
    "1.25"
)]
#[case(
    OrderSide::Buy,
    "0.250000",
    "1.25",
    false,
    false,
    TimeInForce::Gtd,
    "1.25"
)]
#[case(
    OrderSide::Sell,
    "0.500000",
    "-1.25",
    false,
    false,
    TimeInForce::Gtd,
    "1.25"
)]
#[case(
    OrderSide::Buy,
    "0.700000",
    "0.50",
    false,
    false,
    TimeInForce::Ioc,
    "0.50"
)]
#[case(
    OrderSide::Sell,
    "0.800000",
    "-0.50",
    false,
    false,
    TimeInForce::Ioc,
    "0.50"
)]
#[tokio::test]
async fn native_limit_fill_before_ack_and_duplicate_delivery_apply_once(
    #[case] side: OrderSide,
    #[case] cash: &str,
    #[case] net: &str,
    #[case] reset_queued: bool,
    #[case] tied_timestamps: bool,
    #[case] tif: TimeInForce,
    #[case] fill_qty: &str,
) {
    tokio::time::timeout(Duration::from_secs(145), async {
        let peer = Peer::with_timeout(None, 10).await;
        let (harness, mut output, _data) = native_consumer(&peer).await;
        let mut builder = native_order_builder(&harness, "native-filled", side);
        builder.time_in_force(tif);
        if tif == TimeInForce::Gtd {
            builder.expire_time(UnixNanos::from(4_102_444_800_000_000_000));
        }

        let order = builder.build();
        native_submit(&harness, &order, None);
        peer.submissions.written.notified().await;
        let fixtures: Value =
            serde_json::from_str(include_str!("../../test_data/rest_responses.json")).unwrap();
        let mut source = peer.orders.lock().unwrap()["orders"][0].clone();
        let now = if tied_timestamps {
            source["created_time"]
                .as_str()
                .unwrap()
                .parse::<jiff::Timestamp>()
                .unwrap()
        } else {
            jiff::Timestamp::now()
        };

        source["status"] = if fill_qty == "1.25" {
            "executed"
        } else {
            "canceled"
        }
        .into();

        source["fill_count_fp"] = fill_qty.into();
        source["remaining_count_fp"] = "0.00".into();
        source["last_update_time"] = now.to_string().into();
        source["taker_fees_dollars"] = "0.000100".into();
        let mut fill = fixtures["fills"]["fills"][0].clone();
        fill["order_id"] = source["order_id"].clone();
        fill["ticker"] = source["ticker"].clone();
        fill["market_ticker"] = source["ticker"].clone();
        fill["outcome_side"] = source["outcome_side"].clone();
        fill["book_side"] = source["book_side"].clone();
        fill["count_fp"] = fill_qty.into();
        fill["yes_price_dollars"] = "0.600000".into();
        fill["no_price_dollars"] = "0.400000".into();
        fill["fee_cost"] = "0.000100".into();
        fill["created_time"] = now.to_string().into();
        let mut position = fixtures["positions"]["market_positions"][0].clone();
        position["ticker"] = source["ticker"].clone();
        position["position_fp"] = net.into();
        position["last_updated_ts"] = now.to_string().into();
        *peer.orders.lock().unwrap() = json!({"orders":[source],"cursor":""});
        *peer.fills.lock().unwrap() = json!({"fills":[fill],"cursor":""});
        *peer.positions.lock().unwrap() =
            json!({"market_positions":[position],"event_positions":[],"cursor":""});
        // Keep the original authoritative sample while replay and reset install
        // the same execution. The eligible-refresh matrix covers releasing it.
        let unsettled = dec("1.0001") - dec(cash);
        let id = order.client_order_id();
        let mut events = Vec::new();
        if reset_queued {
            native_reset_on_fill(&harness, &mut output, &mut events, id).await;
        }

        events.extend(
            native_wait(&mut output, || {
                native_status(&harness, id)
                    == if fill_qty == "1.25" {
                        OrderStatus::Filled
                    } else {
                        OrderStatus::Canceled
                    }
                    && maker_reservations(&harness).1 == unsettled
            })
            .await,
        );

        assert_eq!(events.len(), if fill_qty == "1.25" { 3 } else { 4 });

        if fill_qty != "1.25" {
            assert!(matches!(events[3], OrderEventAny::Canceled(_)));
        }

        assert!(matches!(events[0], OrderEventAny::Submitted(_)));
        assert!(matches!(events[1], OrderEventAny::Accepted(_)));

        let OrderEventAny::Filled(fill) = &events[2] else {
            panic!("expected Filled");
        };

        assert_eq!(fill.client_order_id, id);
        assert_eq!(fill.venue_order_id, VenueOrderId::from("native-1"));
        assert_eq!(fill.instrument_id, order.instrument_id());
        assert_eq!(fill.strategy_id, order.strategy_id());
        assert_eq!(fill.order_side, side);
        assert_eq!(fill.order_type, OrderType::Limit);
        assert_eq!(fill.last_qty, Quantity::from(fill_qty));
        assert_eq!(fill.last_px, Price::from("0.600000"));
        assert_eq!(fill.commission.unwrap().as_decimal(), dec("0.000100"));
        assert_eq!(fill.commission.unwrap().currency, Currency::USD());
        assert_eq!(fill.liquidity_side, LiquiditySide::Taker);

        if tied_timestamps {
            let OrderEventAny::Accepted(accepted) = &events[1] else {
                unreachable!();
            };

            assert_eq!(fill.ts_event, accepted.ts_event);
        }

        let balance = native_balance(&harness);
        assert_eq!(balance.total.as_decimal(), dec("1.0001"));
        assert_eq!(balance.locked.as_decimal(), unsettled);
        assert_eq!(balance.free.as_decimal(), dec(cash));
        {
            let cache = harness.cache().borrow();
            let positions = cache.positions_open(
                None,
                Some(&order.instrument_id()),
                None,
                Some(&harness.account_id()),
                None,
            );
            assert_eq!(positions.len(), 1);
            assert_eq!(positions[0].signed_decimal_qty(), dec(net));
        }

        peer.submissions.ack_gate.add_permits(1);
        native_wait(&mut output, || {
            harness
                .exec_engine()
                .borrow()
                .get_client(&harness.client_id())
                .unwrap()
                .is_connected()
        })
        .await;

        let replay = native_reconnect(&harness, &mut output).await;

        assert!(
            replay
                .iter()
                .all(|event| matches!(event, ExecutionEvent::Report(ExecutionReport::Position(_))))
        );
        replay_bootstrap(&replay);
        assert_eq!(native_balance(&harness), balance);
        assert_eq!(
            harness.cache().borrow().order(&id).unwrap().trade_ids(),
            vec![&TradeId::from("fill-a")]
        );
        assert_eq!(peer.submissions.writes.lock().unwrap().len(), 1);
        native_disconnect(&harness).await;
    })
    .await
    .unwrap();
}

#[rstest]
#[tokio::test]
async fn maker_ws_before_ack_requires_rest_and_applies_once() {
    use nautilus_model::events::OrderEventType::{Accepted, Filled, Submitted};

    tokio::time::timeout(Duration::from_secs(30), async {
        let peer = Peer::with_timeout(None, 25).await;
        let (harness, mut output, _data) = maker_consumer(&peer).await;
        let order = native_order_builder(&harness, "maker-early", OrderSide::Sell)
            .quantity(Quantity::from("0.10"))
            .post_only(true)
            .build();
        let id = order.client_order_id();
        native_submit(&harness, &order, None);
        peer.submissions.written.notified().await;
        let mut events = native_wait_observing(&mut output, assert_no_maker_order_reports, || {
            native_status(&harness, id) == OrderStatus::Submitted
        })
        .await;
        assert_maker_events(&harness, &order, "native-1", &events, &[Submitted]);
        assert_maker_cash(
            &harness,
            false,
            ["1.0001", "0.0400", "0.9601"],
            "0.0400",
            "0",
        );
        assert!(maker_ready(&harness));

        peer.cutoff_gate
            .forget_permits(peer.cutoff_gate.available_permits());
        let created = maker_parent_created_at(&peer, &order);
        let time = jiff::Timestamp::from_millisecond(created.as_millisecond() + 1).unwrap();
        let frame = json!({"type": "fill", "msg": {
            "trade_id": "fill-early", "fill_id": "fill-early", "order_id": "native-1",
            "market_ticker": order.instrument_id().symbol.as_str(), "exchange_index": 3,
            "subaccount_number": 0, "is_taker": false, "outcome_side": "no", "book_side": "ask",
            "count_fp": "0.10", "yes_price_dollars": "0.600000", "no_price_dollars": "0.400000",
            "fee_cost": "0.000000", "ts_ms": time.as_millisecond(), "ts": time.as_second(),
        }});
        let previous = peer.cutoff_reads.load(Ordering::SeqCst);
        *peer.notification.lock().unwrap() = Some(frame.clone());
        peer.notification_ready.notify_one();
        peer.scoped_positions.notice_sent.notified().await;
        wait_until_async(|| async { !maker_ready(&harness) }, Duration::from_secs(5)).await;

        wait_until_cutoff_after(&peer, previous).await;
        let seen = peer.cutoff_reads.load(Ordering::SeqCst);
        peer.cutoff_gate.add_permits(1);
        events.extend(
            apply_until_observing(
                &mut output,
                wait_until_cutoff_after(&peer, seen),
                assert_no_maker_order_reports,
            )
            .await,
        );
        assert!(!maker_ready(&harness));
        assert!(events.iter().all(|event| matches!(
            event,
            OrderEventAny::Submitted(_) | OrderEventAny::Accepted(_)
        )));
        assert!(
            harness
                .cache()
                .borrow()
                .order_ref(&id)
                .unwrap()
                .trade_ids()
                .is_empty()
        );
        assert_maker_position(&harness, &order, "0");

        maker_fill_row(&peer, &order, "fill-early", "0.10", "executed", time);
        maker_snapshot(&peer, "-0.10", "0.9601", ["0.04", "0.04", "0"], time);
        peer.cutoff_gate.add_permits(1);
        events.extend(
            native_wait_observing(&mut output, assert_no_maker_order_reports, || {
                maker_ready(&harness) && native_status(&harness, id) == OrderStatus::Filled
            })
            .await,
        );
        assert_maker_events(
            &harness,
            &order,
            "native-1",
            &events,
            &[Submitted, Accepted, Filled],
        );
        assert_maker_fill(
            &events[2],
            OrderSide::Sell,
            "fill-early",
            ["0.10", "0.600000"],
            time,
        );
        let assert_filled = || {
            assert_maker_order(
                &harness,
                &order,
                "native-1",
                OrderStatus::Filled,
                ["0.60", "0.10", "0"],
                Some("fill-early"),
            );
            assert_maker_position(&harness, &order, "-0.10");
            assert_maker_cash(
                &harness,
                false,
                ["1.0001", "0.0400", "0.9601"],
                "0",
                "0.0400",
            );
        };
        assert_filled();

        peer.submissions.ack_gate.add_permits(1);
        *peer.notification.lock().unwrap() = Some(frame);
        peer.notification_ready.notify_one();
        peer.scoped_positions.notice_sent.notified().await;
        assert_maker_replay(&peer, &harness, &mut output, "-0.10").await;
        assert_filled();
        native_disconnect(&harness).await;
        assert!(drain_maker_events(&mut output).is_empty());
        assert_maker_creates(&peer, &[&order]);
        assert!(peer.changes.writes.lock().unwrap().is_empty());
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn maker_numbered_account_unannotated_fill_applies_once() {
    use nautilus_model::events::OrderEventType::{Accepted, Filled, Submitted};

    tokio::time::timeout(Duration::from_secs(30), async {
        let peer = Peer::with_scope(None, 25, 7).await;
        let (harness, mut output, _data) = maker_consumer(&peer).await;
        let order = native_order_builder(&harness, "maker-numbered", OrderSide::Sell)
            .quantity(Quantity::from("0.10"))
            .post_only(true)
            .build();
        let id = order.client_order_id();
        peer.submissions.ack_gate.add_permits(1);
        native_submit(&harness, &order, None);
        let mut events = native_wait_observing(&mut output, assert_no_maker_order_reports, || {
            maker_ready(&harness) && native_status(&harness, id) == OrderStatus::Accepted
        })
        .await;
        assert_maker_events(
            &harness,
            &order,
            "native-1",
            &events,
            &[Submitted, Accepted],
        );
        assert_eq!(
            peer.orders.lock().unwrap()["orders"][0]["subaccount_number"],
            7
        );
        let balance_reads = peer.balance_reads.load(Ordering::SeqCst);

        let mut notice = peer.orders.lock().unwrap()["orders"][0].clone();
        notice["subaccount"] = 7.into();
        let seen = peer.cutoff_reads.load(Ordering::SeqCst);
        *peer.notification.lock().unwrap() = Some(json!({"type":"user_order","msg":notice}));
        peer.notification_ready.notify_one();
        peer.scoped_positions.notice_sent.notified().await;
        wait_until_cutoff_after(&peer, seen).await;
        assert!(
            native_wait_observing(&mut output, assert_no_maker_order_reports, || maker_ready(
                &harness
            ))
            .await
            .is_empty()
        );

        peer.cutoff_gate
            .forget_permits(peer.cutoff_gate.available_permits());
        let created = maker_parent_created_at(&peer, &order);
        let time = jiff::Timestamp::from_millisecond(created.as_millisecond() + 1).unwrap();
        let frame = json!({"type":"fill","msg":{
            "trade_id":"numbered-fill","fill_id":"numbered-fill","order_id":"native-1",
            "market_ticker":order.instrument_id().symbol.as_str(),"exchange_index":3,
            "is_taker":false,"outcome_side":"no","book_side":"ask","count_fp":"0.10",
            "yes_price_dollars":"0.600000","no_price_dollars":"0.400000","fee_cost":"0.000000",
            "ts_ms":time.as_millisecond(),"ts":time.as_second()
        }});
        let seen = peer.cutoff_reads.load(Ordering::SeqCst);
        *peer.notification.lock().unwrap() = Some(frame.clone());
        peer.notification_ready.notify_one();
        peer.scoped_positions.notice_sent.notified().await;
        wait_until_async(|| async { !maker_ready(&harness) }, Duration::from_secs(5)).await;
        wait_until_cutoff_after(&peer, seen).await;
        events.extend(
            native_wait_observing(&mut output, assert_no_maker_order_reports, || {
                native_status(&harness, id) == OrderStatus::Filled
            })
            .await,
        );
        assert_eq!(peer.cutoff_gate.available_permits(), 0);
        assert!(
            peer.fills.lock().unwrap()["fills"]
                .as_array()
                .unwrap()
                .is_empty()
        );

        maker_fill_row(&peer, &order, "numbered-fill", "0.10", "executed", time);
        peer.fills.lock().unwrap()["fills"][0]["subaccount_number"] = 7.into();
        maker_snapshot(&peer, "-0.10", "0.9601", ["0.04", "0.04", "0"], time);
        peer.cutoff_gate.add_permits(1);
        events.extend(
            native_wait_observing(&mut output, assert_no_maker_order_reports, || {
                maker_ready(&harness) && native_status(&harness, id) == OrderStatus::Filled
            })
            .await,
        );
        assert_maker_events(
            &harness,
            &order,
            "native-1",
            &events,
            &[Submitted, Accepted, Filled],
        );
        assert_maker_fill(
            &events[2],
            OrderSide::Sell,
            "numbered-fill",
            ["0.10", "0.600000"],
            time,
        );
        let assert_economics = || {
            assert_maker_position(&harness, &order, "-0.10");
            assert_maker_cash(
                &harness,
                false,
                ["1.0001", "0.0400", "0.9601"],
                "0",
                "0.0400",
            );
        };
        assert_economics();

        let cache = harness.cache();
        let account_id = harness.account_id();
        let read = || {
            let cache = cache.borrow();
            let cash = cache.account(&account_id).unwrap().last_event().unwrap();
            let order = cache.order_ref(&id).unwrap();
            let executions = order
                .events()
                .iter()
                .filter(|event| event.event_type() == Filled)
                .count();
            (
                maker_ready(&harness),
                executions,
                cash.info.unwrap()["kalshi_session"].clone(),
                peer.balance_reads.load(Ordering::SeqCst),
            )
        };
        let before = read();
        assert_eq!((before.0, before.1), (true, 1));
        assert_eq!(before.3, balance_reads);
        let seen = peer.cutoff_reads.load(Ordering::SeqCst);
        *peer.notification.lock().unwrap() = Some(frame);
        peer.notification_ready.notify_one();
        peer.scoped_positions.notice_sent.notified().await;

        let marker = "KX-TEST-NUMBERED-REPLAY-COMPLETION".to_owned();
        assert!(ustr::Ustr::from_existing(&marker).is_none());
        *peer.notification.lock().unwrap() = Some(json!({"type":"fill","msg":{
            "market_ticker": marker, "exchange_index": 3
        }}));
        peer.notification_ready.notify_one();
        // The adapter interns the foreign ticker while classifying the next frame on the
        // same fill subscription, after the duplicate has passed through producer admission.
        wait_until_async(
            || async { ustr::Ustr::from_existing(&marker).is_some() },
            Duration::from_secs(5),
        )
        .await;
        assert_eq!(read(), before);
        assert_eq!(peer.cutoff_reads.load(Ordering::SeqCst), seen);

        let (position_requested, release_position) = peer.park_next_position_response();
        native_refresh(&harness);
        wait_until_cutoff_after(&peer, seen).await;
        peer.cutoff_gate.add_permits(1);
        position_requested.await.unwrap();
        let parked = read();
        assert_eq!(
            (parked.1, parked.2, parked.3),
            (before.1, before.2.clone(), before.3)
        );
        assert_eq!(peer.cutoff_reads.load(Ordering::SeqCst), seen + 1);
        release_position.send(()).unwrap();
        let position = output.recv().await.unwrap();
        let ExecutionEvent::Report(ExecutionReport::Position(report)) = &position else {
            panic!("expected a position report from the order query, received {position:?}");
        };
        assert_eq!(report.instrument_id, order.instrument_id());
        assert_eq!(report.account_id, harness.account_id());
        assert_eq!(report.signed_decimal_qty, dec("-0.10"));
        AsyncRunner::handle_exec_event(position);
        let cash = output.recv().await.unwrap();
        let ExecutionEvent::Account(replacement) = &cash else {
            panic!("expected replacement Cash from the order query, received {cash:?}");
        };
        assert!(!replacement.is_reported);
        assert!(!maker_ready(&harness));
        AsyncRunner::handle_exec_event(cash);
        let ready = || maker_ready(&harness);
        let events = native_wait_observing(&mut output, assert_no_maker_order_reports, ready).await;
        assert!(events.is_empty() && drain_maker_events(&mut output).is_empty());
        let after = read();
        assert_eq!((after.0, after.1, after.3), (true, before.1, before.3));
        assert_economics();
        assert_eq!(
            harness.cache().borrow().order_ref(&id).unwrap().trade_ids(),
            vec![&TradeId::from("numbered-fill")]
        );
        assert_economics();
        native_disconnect(&harness).await;
    })
    .await
    .unwrap();
}

#[rstest]
#[case(TimeInForce::Ioc, false, false)]
#[case(TimeInForce::Fok, false, false)]
#[case::during_recovery(TimeInForce::Ioc, true, false)]
#[case::order_notice_during_recovery(TimeInForce::Ioc, true, true)]
#[tokio::test]
async fn native_notified_fill_readiness_admits_reduce_only_close(
    #[case] tif: TimeInForce,
    #[case] during_recovery: bool,
    #[case] order_notice: bool,
) {
    tokio::time::timeout(Duration::from_secs(100), async {
        let peer = Peer::with_timeout(None, 10).await;
        let (harness, mut output, _data) = native_consumer(&peer).await;
        let order = native_order_builder(&harness, "native-current", OrderSide::Buy)
            .quantity(Quantity::from("0.01"))
            .time_in_force(tif)
            .build();
        peer.submissions.ack_gate.add_permits(1);
        native_submit(&harness, &order, None);
        let accepted = native_wait(&mut output, || {
            native_status(&harness, order.client_order_id()) == OrderStatus::Accepted
                && harness
                    .exec_engine()
                    .borrow()
                    .get_client(&harness.client_id())
                    .unwrap()
                    .is_connected()
        })
        .await;

        assert_eq!(accepted.len(), 2);

        let fixtures: Value =
            serde_json::from_str(include_str!("../../test_data/rest_responses.json")).unwrap();
        let mut source = peer.orders.lock().unwrap()["orders"][0].clone();
        let now = jiff::Timestamp::now();
        source["status"] = "executed".into();
        source["fill_count_fp"] = "0.01".into();
        source["remaining_count_fp"] = "0.00".into();
        source["last_update_time"] = now.to_string().into();
        source["taker_fees_dollars"] = "0.000000".into();
        let mut fill = fixtures["fills"]["fills"][0].clone();
        fill["fill_id"] = "current-fill".into();
        fill["trade_id"] = "current-fill".into();
        fill["order_id"] = source["order_id"].clone();
        fill["ticker"] = source["ticker"].clone();
        fill["market_ticker"] = source["ticker"].clone();
        fill["outcome_side"] = source["outcome_side"].clone();
        fill["book_side"] = source["book_side"].clone();
        fill["count_fp"] = "0.01".into();
        fill["yes_price_dollars"] = "0.600000".into();
        fill["no_price_dollars"] = "0.400000".into();
        fill["fee_cost"] = "0.000000".into();
        fill["created_time"] = now.to_string().into();
        let mut position = fixtures["positions"]["market_positions"][0].clone();
        position["ticker"] = source["ticker"].clone();
        position["position_fp"] = "0.01".into();
        position["realized_pnl_dollars"] = "0.000000".into();
        position["fees_paid_dollars"] = "0.000000".into();
        position["last_updated_ts"] = now.to_string().into();

        let mut notification =
            serde_json::from_str::<Value>(include_str!("../../test_data/websocket_messages.json"))
                .unwrap()["fill_native"]
                .clone();
        notification["msg"]["order_id"] = serde_json::json!(source["order_id"]);
        notification["msg"]["market_ticker"] = serde_json::json!(source["ticker"]);
        notification["msg"]["ts_ms"] = serde_json::json!(now.as_millisecond());

        let connected = || {
            harness
                .exec_engine()
                .borrow()
                .get_client(&harness.client_id())
                .unwrap()
                .is_connected()
        };

        let pass_end = if during_recovery {
            // A successful refresh after the acknowledgement retires its ledger revision
            loop {
                let event = output.recv().await.unwrap();
                let recovered = matches!(event, ExecutionEvent::Account(_));
                AsyncRunner::handle_exec_event(event);

                if recovered {
                    break;
                }
            }

            assert!(native_wait(&mut output, connected).await.is_empty());

            hold_maker_cutoff(&peer, &harness).await;
            let reads = peer.cutoff_reads.load(Ordering::SeqCst);
            let now = jiff::Timestamp::now();
            source["last_update_time"] = now.to_string().into();
            fill["created_time"] = now.to_string().into();
            position["last_updated_ts"] = now.to_string().into();
            notification["msg"]["ts_ms"] = serde_json::json!(now.as_millisecond());

            if order_notice {
                let created = source["created_time"]
                    .as_str()
                    .unwrap()
                    .parse::<jiff::Timestamp>()
                    .unwrap();
                notification = json!({
                    "type": "user_order",
                    "sending_ts_ms": now.as_millisecond(),
                    "msg": {
                        "order_id": source["order_id"],
                        "user_id": "abcdef01-2345-4678-9012-abcdef012345",
                        "ticker": source["ticker"],
                        "exchange_index": source["exchange_index"],
                        "subaccount_number": 0,
                        "status": source["status"],
                        "side": "yes",
                        "is_yes": true,
                        "outcome_side": source["outcome_side"],
                        "book_side": source["book_side"],
                        "yes_price_dollars": source["yes_price_dollars"],
                        "fill_count_fp": source["fill_count_fp"],
                        "remaining_count_fp": source["remaining_count_fp"],
                        "initial_count_fp": source["initial_count_fp"],
                        "taker_fill_cost_dollars": "0.006000",
                        "maker_fill_cost_dollars": "0.000000",
                        "taker_fees_dollars": "0.000000",
                        "maker_fees_dollars": "0.000000",
                        "client_order_id": source["client_order_id"],
                        "created_time": source["created_time"],
                        "created_ts_ms": created.as_millisecond(),
                    },
                });
            }

            *peer.notification.lock().unwrap() = Some(notification);
            peer.notification_ready.notify_one();
            wait_until_async(|| async { !connected() }, Duration::from_secs(10)).await;
            Some(reads)
        } else {
            *peer.notification.lock().unwrap() = Some(notification);
            peer.notification_ready.notify_one();
            wait_until_async(
                || async { peer.notification.lock().unwrap().is_none() },
                Duration::from_secs(10),
            )
            .await;
            let read_target = peer.cutoff_reads.load(Ordering::SeqCst) + 1;
            wait_until_async(
                || async { peer.cutoff_reads.load(Ordering::SeqCst) >= read_target },
                Duration::from_secs(10),
            )
            .await;
            None
        };

        *peer.orders.lock().unwrap() = json!({"orders":[source],"cursor":""});
        *peer.fills.lock().unwrap() = json!({"fills":[fill],"cursor":""});
        *peer.positions.lock().unwrap() =
            json!({"market_positions":[position],"event_positions":[],"cursor":""});
        peer.balance.lock().unwrap()["balance_dollars"] = "0.994100".into();
        if pass_end.is_some() {
            peer.cutoff_gate.add_permits(1);
        }

        let recovered = native_wait(&mut output, || {
            native_status(&harness, order.client_order_id()) == OrderStatus::Filled
                && connected()
                && maker_reservations(&harness).1 == dec("0.006")
        });

        let events = if let Some(pass_end) = pass_end {
            let restarted = wait_until_async(
                || async { peer.cutoff_reads.load(Ordering::SeqCst) > pass_end },
                Duration::from_secs(10),
            );
            let events = tokio::select! {
                biased;
                events = recovered => events,
                () = restarted => panic!("covered fill forced recovery to restart"),
            };
            peer.cutoff_gate
                .add_permits(tokio::sync::Semaphore::MAX_PERMITS);
            events
        } else {
            recovered.await
        };

        assert_eq!(events.len(), 1);

        let OrderEventAny::Filled(current) = &events[0] else {
            panic!("expected current fill");
        };

        assert_eq!(current.client_order_id, order.client_order_id());
        assert_eq!(current.venue_order_id, VenueOrderId::from("native-1"));
        assert_eq!(current.instrument_id, order.instrument_id());
        assert_eq!(current.strategy_id, order.strategy_id());
        assert_eq!(current.order_side, OrderSide::Buy);
        assert_eq!(current.order_type, OrderType::Limit);
        assert_eq!(current.trade_id, TradeId::from("current-fill"));
        assert_eq!(current.last_qty, Quantity::from("0.01"));
        assert_eq!(current.last_px, Price::from("0.600000"));
        assert_eq!(current.commission, Some(Money::from("0 USD")));

        if !during_recovery {
            let session = harness
                .cache()
                .borrow()
                .account(&harness.account_id())
                .unwrap()
                .last_event()
                .unwrap()
                .info;
            let mut notification = serde_json::from_str::<Value>(include_str!(
                "../../test_data/websocket_messages.json"
            ))
            .unwrap()["position_native"]
                .clone();
            notification["msg"]["market_ticker"] = serde_json::json!(position["ticker"]);
            notification["msg"]["position_fp"] = serde_json::json!(position["position_fp"]);
            notification["msg"]["realized_pnl_dollars"] =
                serde_json::json!(position["realized_pnl_dollars"]);
            notification["msg"]["fees_paid_dollars"] =
                serde_json::json!(position["fees_paid_dollars"]);
            *peer.notification.lock().unwrap() = Some(notification);

            peer.notification_ready.notify_one();

            let late = native_wait(&mut output, || {
                let current_session = harness
                    .cache()
                    .borrow()
                    .account(&harness.account_id())
                    .unwrap()
                    .last_event()
                    .unwrap()
                    .info;
                current_session != session
                    && harness
                        .exec_engine()
                        .borrow()
                        .get_client(&harness.client_id())
                        .unwrap()
                        .is_connected()
            })
            .await;

            assert!(late.is_empty());

            let replay = native_reconnect(&harness, &mut output).await;
            assert!(
                replay
                    .iter()
                    .all(|event| !matches!(event, ExecutionEvent::Order(OrderEventAny::Filled(_))))
            );
            replay_bootstrap(&replay);
        }

        *peer.submissions.outcome.lock().unwrap() = "immediate".into();
        peer.submissions.ack_gate.add_permits(1);
        let close = native_order_builder(&harness, "native-close", OrderSide::Sell)
            .quantity(Quantity::from("0.01"))
            .time_in_force(TimeInForce::Ioc)
            .reduce_only(true)
            .build();
        native_submit(&harness, &close, None);

        let closed = native_wait(&mut output, || {
            native_status(&harness, close.client_order_id()) == OrderStatus::Canceled
                && harness
                    .exec_engine()
                    .borrow()
                    .get_client(&harness.client_id())
                    .unwrap()
                    .is_connected()
        })
        .await;

        assert!(
            closed.iter().all(|event| !matches!(
                event,
                OrderEventAny::Denied(_) | OrderEventAny::Rejected(_)
            ))
        );
        assert_eq!(
            closed
                .iter()
                .filter(|event| matches!(event, OrderEventAny::Canceled(_)))
                .count(),
            1
        );
        let writes = peer.submissions.writes.lock().unwrap().clone();
        assert_eq!(writes.len(), 2);
        assert_eq!(
            writes[0]["time_in_force"],
            if tif == TimeInForce::Ioc {
                "immediate_or_cancel"
            } else {
                "fill_or_kill"
            }
        );
        assert_eq!(writes[1]["client_order_id"], "native-close");
        assert_eq!(writes[1]["side"], "ask");
        assert_eq!(writes[1]["count"], "0.01");
        assert_eq!(writes[1]["time_in_force"], "immediate_or_cancel");
        assert_eq!(writes[1]["reduce_only"], true);
        let cash = if during_recovery {
            ["1.0001", "0.0060", "0.9941"]
        } else {
            // That branch reconnects and reads the changed venue total. The reply's
            // old timestamp still leaves the completed fill unsettled.
            ["0.9941", "0.0060", "0.9881"]
        };
        assert_maker_cash(&harness, false, cash, "0", "0.0060");
        native_disconnect(&harness).await;
    })
    .await
    .unwrap();
}

#[rstest]
#[case::reservation_only(false)]
#[case::with_acknowledgements(true)]
#[tokio::test]
async fn native_submissions_continue_while_recovery_applies_each_pass(#[case] acknowledge: bool) {
    tokio::time::timeout(Duration::from_secs(20), async {
        let peer = Peer::with_timeout(None, 15).await;
        let (harness, mut output, _data) = native_consumer(&peer).await;
        let connected = || maker_ready(&harness);

        let seen = peer.cutoff_reads.load(Ordering::SeqCst);
        peer.cutoff_gate.forget_permits(peer.cutoff_gate.available_permits());
        notify_flat_position(&peer);
        wait_until_cutoff_after(&peer, seen).await;

        let mut orders = Vec::new();

        for round in 1..=3 {
            let order = native_order_builder(
                &harness,
                &format!("during-recovery-{round}"),
                OrderSide::Buy,
            )
            .quantity(Quantity::from("0.10"))
            .time_in_force(TimeInForce::Gtc)
            .build();
            let written = peer.submissions.written.notified();
            native_submit(&harness, &order, None);

            let events = native_wait(&mut output, || {
                native_status(&harness, order.client_order_id()) == OrderStatus::Submitted
            })
            .await;

            assert!(matches!(events.as_slice(), [OrderEventAny::Submitted(_)]));
            written.await;

            if acknowledge {
                peer.submissions.ack_gate.add_permits(1);

                let events = native_wait(&mut output, || {
                    native_status(&harness, order.client_order_id()) == OrderStatus::Accepted
                })
                .await;

                assert!(matches!(events.as_slice(), [OrderEventAny::Accepted(_)]));
            }

            let locked = dec("0.06") * Decimal::from(round);
            let balance = native_balance(&harness);
            assert_eq!(balance.locked.as_decimal(), locked);
            assert_eq!(balance.free.as_decimal(), dec("1.0001") - locked);
            assert!(output.is_empty());

            peer.cutoff_gate.add_permits(1);
            let mut events = native_wait(&mut output, || {
                connected() && native_status(&harness, order.client_order_id()) == OrderStatus::Accepted
            }).await;
            events.extend(native_dispatch(std::iter::from_fn(|| {
                output.try_recv().ok()
            })));
            assert_eq!(events.len(), usize::from(!acknowledge));
            assert!(
                events
                    .iter()
                    .all(|event| matches!(event, OrderEventAny::Accepted(_)))
            );
            orders.push(order);
            if round < 3 {
                hold_maker_cutoff(&peer, &harness).await;
            }
        }

        assert!(native_wait(&mut output, connected).await.is_empty());

        peer.cutoff_gate
            .add_permits(tokio::sync::Semaphore::MAX_PERMITS);

        assert!(orders.iter().all(|order| {
            native_status(&harness, order.client_order_id()) == OrderStatus::Accepted
        }));

        let remaining = if acknowledge { 0 } else { orders.len() };
        assert!(native_dispatch(std::iter::from_fn(|| output.try_recv().ok())).is_empty());

        let balance = native_balance(&harness);
        assert_eq!(balance.total.as_decimal(), dec("1.0001"));
        assert_eq!(balance.locked.as_decimal(), dec("0.18"));
        assert_eq!(balance.free.as_decimal(), dec("0.8201"));
        assert!(native_wait(&mut output, connected).await.is_empty());

        peer.submissions.ack_gate.add_permits(remaining);
        native_disconnect(&harness).await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn native_late_acknowledgement_requires_fill_coverage_after_rest_binding() {
    tokio::time::timeout(Duration::from_secs(22), async {
        let peer = Peer::with_timeout(None, 15).await;
        let (harness, mut output, _data) = native_consumer(&peer).await;

        let connected = || {
            harness
                .exec_engine()
                .borrow()
                .get_client(&harness.client_id())
                .unwrap()
                .is_connected()
        };

        *peer.submissions.outcome.lock().unwrap() = "delayed-partial".into();

        let entry = native_order_builder(&harness, "late-acknowledgement", OrderSide::Buy)
            .quantity(Quantity::from("0.20"))
            .time_in_force(TimeInForce::Gtc)
            .build();
        let id = entry.client_order_id();
        native_submit(&harness, &entry, None);
        native_wait(&mut output, || native_status(&harness, id) == OrderStatus::Submitted).await;
        peer.submissions.written.notified().await;
        native_refresh(&harness);
        native_wait(&mut output, || {
            native_status(&harness, id) == OrderStatus::Accepted && connected()
        })
        .await;

        assert_eq!(peer.balance_reads.load(Ordering::SeqCst), 1);
        assert_eq!(peer.submissions.ack_gate.available_permits(), 0);

        hold_maker_cutoff(&peer, &harness).await;
        let (requested, release) = peer.park_next_position_response();
        peer.cutoff_gate.add_permits(1);
        requested.await.unwrap();

        *peer.submissions.outcome.lock().unwrap() = "resting".into();
        let overlap = native_order_builder(&harness, "overlap-late-ack", OrderSide::Buy)
            .quantity(Quantity::from("0.10"))
            .time_in_force(TimeInForce::Gtc)
            .build();
        let overlap_id = overlap.client_order_id();
        native_submit(&harness, &overlap, None);
        native_wait(&mut output, || {
            native_status(&harness, overlap_id) == OrderStatus::Submitted
        })
        .await;

        while peer.submissions.writes.lock().unwrap().len() < 2 {
            peer.submissions.written.notified().await;
        }

        assert_eq!(native_status(&harness, id), OrderStatus::Accepted);

        peer.submissions.ack_gate.add_permits(1);
        wait_until_async(|| async { !connected() }, Duration::from_secs(3)).await;
        let retry = peer.cutoff_read.notified();
        release.send(()).unwrap();
        retry.await;
        assert!(!connected());
        let mut events = native_dispatch(std::iter::from_fn(|| output.try_recv().ok()));

        let covered = peer.cutoff_read.notified();
        peer.cutoff_gate.add_permits(1);
        covered.await;
        assert!(!connected());
        assert_eq!(native_status(&harness, id), OrderStatus::Accepted);
        events.extend(native_dispatch(std::iter::from_fn(|| {
            output.try_recv().ok()
        })));

        native_fill_for_order(&peer, id.as_str(), "0.10", false);
        peer.cutoff_gate
            .add_permits(tokio::sync::Semaphore::MAX_PERMITS);

        events.extend(
            native_wait(&mut output, || {
                connected() && native_status(&harness, id) == OrderStatus::PartiallyFilled
            })
            .await,
        );

        let [
            OrderEventAny::Accepted(accepted),
            OrderEventAny::Filled(filled),
        ] = events.as_slice()
        else {
            panic!(
                "expected the overlapping acceptance and one recovered fill, received {events:?}"
            );
        };

        assert_eq!(accepted.client_order_id, overlap_id);
        assert_eq!(filled.client_order_id, id);
        assert_eq!(filled.last_qty, Quantity::from("0.10"));
        assert_eq!(native_status(&harness, id), OrderStatus::PartiallyFilled);
        assert_maker_cash(
            &harness,
            false,
            ["1.0001", "0.1801", "0.8200"],
            "0.1200",
            "0.0601",
        );

        peer.submissions.ack_gate.add_permits(1);
        native_disconnect(&harness).await;
    })
    .await
    .unwrap();
}

async fn wait_until_cutoff_after(peer: &Peer, seen: usize) {
    loop {
        // Snapshot the broadcast before the load. A cutoff that arrives after
        // this point wakes the wait; one that arrived earlier is already counted.
        let notified = peer.cutoff_read.notified();
        if peer.cutoff_reads.load(Ordering::SeqCst) > seen {
            return;
        }
        notified.await;
    }
}

#[tokio::test]
async fn native_quote_flow_stays_admitted_through_own_order_notices() {
    const ROUNDS: usize = 24;
    const FILLED_ROUND: usize = ROUNDS / 2;

    tokio::time::timeout(Duration::from_secs(30), async {
        let peer = Peer::with_timeout(None, 12).await;

        // Keep the fixture's execution reads within its mock quota during the burst.
        {
            let mut limits = peer.limits.lock().unwrap();
            limits["usage_tier"] = "expert".into();
            limits["read"]["refill_rate"] = 20_000.into();
            limits["read"]["bucket_capacity"] = 20_000.into();
        }

        let (harness, mut output, _data) = native_consumer(&peer).await;

        let connected = || {
            harness
                .exec_engine()
                .borrow()
                .get_client(&harness.client_id())
                .unwrap()
                .is_connected()
        };

        let seen = peer.cutoff_reads.load(Ordering::SeqCst);
        peer.cutoff_gate
            .forget_permits(peer.cutoff_gate.available_permits());
        notify_flat_position(&peer);
        wait_until_cutoff_after(&peer, seen).await;

        let mut ids: Vec<ClientOrderId> = Vec::with_capacity(ROUNDS);
        for round in 0..ROUNDS {
            let order = native_quote_order(&harness, "flow", round);
            let id = order.client_order_id();
            let notice_first = round % 2 == 1;
            if !notice_first {
                peer.submissions.ack_gate.add_permits(1);
            }

            let written = peer.submissions.written.notified();
            native_try_submit(&harness, &order, None)
                .unwrap_or_else(|e| panic!("round {round} failed admission: {e}"));
            written.await;

            if notice_first {
                native_notify_own_order(&peer, round, id).await;
                peer.submissions.ack_gate.add_permits(1);
            }

            let events = native_wait(&mut output, || {
                matches!(
                    native_status(&harness, id),
                    OrderStatus::Accepted | OrderStatus::Denied | OrderStatus::Rejected
                )
            })
            .await;

            assert!(
                matches!(
                    events.as_slice(),
                    [OrderEventAny::Submitted(_), OrderEventAny::Accepted(_)]
                ),
                "round {round} order events: {events:?}"
            );

            if !notice_first {
                native_notify_own_order(&peer, round, id).await;
            }

            // An update newer than its REST row leaves the next pass without full coverage
            let pending = (round == FILLED_ROUND).then(|| {
                let mut row = peer.orders.lock().unwrap()["orders"][round].clone();
                let updated = row["last_update_time"]
                    .as_str()
                    .unwrap()
                    .parse::<jiff::Timestamp>()
                    .unwrap()
                    .checked_add(jiff::SignedDuration::from_secs(1))
                    .unwrap();
                row["last_updated_ts_ms"] = updated.as_millisecond().into();
                *peer.notification.lock().unwrap() =
                    Some(json!({"type": "user_order", "msg": row}));
                peer.notification_ready.notify_one();
                native_fill_for_order(&peer, ids[0].as_str(), "0.01", true);
                updated
            });

            if pending.is_some() {
                wait_until_async(
                    || async { peer.notification.lock().unwrap().is_none() },
                    Duration::from_secs(5),
                )
                .await;
            }

            // Release the held pass and hold the next one
            let seen = peer.cutoff_reads.load(Ordering::SeqCst);
            peer.cutoff_gate.add_permits(1);
            wait_until_cutoff_after(&peer, seen).await;

            // The uncovered pass still publishes the fill while quoting continues
            if let Some(updated) = pending {
                let events = native_dispatch(std::iter::from_fn(|| output.try_recv().ok()));
                assert!(
                    events.iter().any(|event| matches!(
                        event,
                        OrderEventAny::Filled(fill) if fill.client_order_id == ids[0]
                    )),
                    "fill was not published during quoting: {events:?}"
                );
                assert!(!connected());
                peer.orders.lock().unwrap()["orders"][round]["last_update_time"] =
                    updated.to_string().into();
            }

            ids.push(id);
        }

        peer.cutoff_gate.add_permits(1);

        loop {
            let event = output.recv().await.unwrap();
            let refreshed = matches!(event, ExecutionEvent::Account(_));
            AsyncRunner::handle_exec_event(event);

            if refreshed {
                break;
            }
        }

        assert!(native_wait(&mut output, connected).await.is_empty());
        assert_eq!(peer.submissions.writes.lock().unwrap().len(), ROUNDS);
        assert_eq!(native_status(&harness, ids[0]), OrderStatus::Filled);

        for id in &ids[1..] {
            assert_eq!(native_status(&harness, *id), OrderStatus::Accepted);
        }

        assert_eq!(
            native_balance(&harness).locked.as_decimal(),
            dec("0.006000") * Decimal::from(ROUNDS - 1) + dec("0.0061")
        );
        native_disconnect(&harness).await;
    })
    .await
    .unwrap();
}

async fn native_notify_own_order(peer: &Peer, index: usize, id: ClientOrderId) {
    let row = peer.orders.lock().unwrap()["orders"][index].clone();
    assert_eq!(row["client_order_id"], id.as_str());
    *peer.notification.lock().unwrap() = Some(json!({"type": "user_order", "msg": row}));
    peer.notification_ready.notify_one();
    wait_until_async(
        || async { peer.notification.lock().unwrap().is_none() },
        Duration::from_secs(5),
    )
    .await;
}

#[tokio::test]
async fn native_external_cancellation_applies_during_local_submissions() {
    tokio::time::timeout(Duration::from_secs(20), async {
        let peer = Peer::with_timeout(None, 15).await;
        peer.balance.lock().unwrap()["balance_dollars"] = "3.0001".into();
        resting_bootstrap(&peer, &bootstrap_instrument());
        let (harness, mut output, _data) = native_consumer(&peer).await;
        let external = ClientOrderId::from("order-a");

        let connected = || {
            harness
                .exec_engine()
                .borrow()
                .get_client(&harness.client_id())
                .unwrap()
                .is_connected()
        };

        assert_eq!(native_status(&harness, external), OrderStatus::Accepted);
        assert_eq!(native_balance(&harness).locked.as_decimal(), dec("1.2002"));

        let reads = peer.cutoff_reads.load(Ordering::SeqCst);
        peer.cutoff_gate.forget_permits(peer.cutoff_gate.available_permits());
        notify_flat_position(&peer);
        wait_until_cutoff_after(&peer, reads).await;

        for (id, canceled) in [("external-replay", false), ("external-cancel", true)] {
            let order = native_order_builder(&harness, id, OrderSide::Buy)
                .quantity(Quantity::from("0.10"))
                .time_in_force(TimeInForce::Gtc)
                .build();
            let written = peer.submissions.written.notified();
            native_submit(&harness, &order, None);

            let events = native_wait(&mut output, || {
                native_status(&harness, order.client_order_id()) == OrderStatus::Submitted
            })
            .await;

            assert!(matches!(events.as_slice(), [OrderEventAny::Submitted(_)]));
            written.await;

            if canceled {
                let mut orders = peer.orders.lock().unwrap();
                let row = &mut orders["orders"][0];
                row["status"] = "canceled".into();
                row["remaining_count_fp"] = "0.00".into();
                row["last_update_time"] = jiff::Timestamp::now().to_string().into();
            }

            assert!(output.is_empty());
            peer.cutoff_gate.add_permits(1);
            native_wait(&mut output, connected).await;
            native_dispatch(std::iter::from_fn(|| output.try_recv().ok()));
            assert_eq!(
                native_status(&harness, external),
                if canceled {
                    OrderStatus::Canceled
                } else {
                    OrderStatus::Accepted
                }
            );
            assert!(connected());
            if !canceled {
                hold_maker_cutoff(&peer, &harness).await;
            }
        }

        assert_eq!(peer.submissions.writes.lock().unwrap().len(), 2);
        assert_eq!(native_balance(&harness).locked.as_decimal(), dec("0.12"));
        peer.submissions.ack_gate.add_permits(2);
        native_disconnect(&harness).await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn native_recovery_keeps_hold_released_after_definitive_local_rejection() {
    tokio::time::timeout(Duration::from_secs(16), async {
        let peer = Peer::with_timeout(None, 10).await;
        seed_flat_native_position(&peer);

        let (harness, mut output, _data) = native_consumer(&peer).await;
        *peer.submissions.outcome.lock().unwrap() = "reject".into();
        let seen = peer.cutoff_reads.load(Ordering::SeqCst);
        peer.cutoff_gate.forget_permits(peer.cutoff_gate.available_permits());
        notify_flat_position(&peer);
        wait_until_cutoff_after(&peer, seen).await;

        let order = native_order(&harness, "reject-during-recovery", OrderSide::Buy, false);
        let id = order.client_order_id();
        let written = peer.submissions.written.notified();
        native_submit(&harness, &order, None);

        let events = native_wait(&mut output, || {
            native_status(&harness, id) == OrderStatus::Submitted
        })
        .await;

        assert!(matches!(events.as_slice(), [OrderEventAny::Submitted(_)]));
        written.await;

        let (requested, release) = peer.park_next_position_response();
        peer.cutoff_gate.add_permits(1);
        requested.await.unwrap();
        peer.submissions.ack_gate.add_permits(1);

        let events = native_wait(&mut output, || {
            native_status(&harness, id) == OrderStatus::Rejected
        })
        .await;

        assert!(matches!(events.as_slice(), [OrderEventAny::Rejected(_)]));
        let balance = output.recv().await.unwrap();
        assert!(matches!(&balance, ExecutionEvent::Account(_)));
        AsyncRunner::handle_exec_event(balance);
        assert_eq!(native_balance(&harness).locked.as_decimal(), Decimal::ZERO);
        assert!(output.is_empty());

        let retry = peer.cutoff_read.notified();
        release.send(()).unwrap();
        retry.await;
        native_dispatch(std::iter::from_fn(|| output.try_recv().ok()));
        assert_eq!(native_balance(&harness).locked.as_decimal(), Decimal::ZERO);
        assert!(
            native_wait(&mut output, || maker_ready(&harness))
                .await
                .is_empty()
        );
        native_disconnect(&harness).await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn native_rest_only_fill_publishes_during_local_submissions() {
    tokio::time::timeout(Duration::from_secs(22), async {
        let peer = Peer::with_timeout(None, 10).await;
        peer.submissions.ack_gate.add_permits(2);
        seed_flat_native_position(&peer);

        let (harness, mut output, _data) = native_consumer(&peer).await;

        let connected = || {
            harness
                .exec_engine()
                .borrow()
                .get_client(&harness.client_id())
                .unwrap()
                .is_connected()
        };

        let entry = native_order_builder(&harness, "rest-only-entry", OrderSide::Buy)
            .quantity(Quantity::from("0.10"))
            .time_in_force(TimeInForce::Gtc)
            .build();
        let exit = native_order_builder(&harness, "rest-only-exit", OrderSide::Sell)
            .quantity(Quantity::from("0.10"))
            .time_in_force(TimeInForce::Gtc)
            .build();
        let ids = [entry.client_order_id(), exit.client_order_id()];
        let flat_seen = std::cell::Cell::new(false);
        let observe_flat = |event: &ExecutionEvent| {
            if let ExecutionEvent::Report(ExecutionReport::Position(report)) = event {
                assert_eq!(report.instrument_id, entry.instrument_id());
                assert_eq!(report.signed_decimal_qty, Decimal::ZERO);
                flat_seen.set(true);
            }
        };
        for order in [&entry, &exit] {
            native_submit(&harness, order, None);
            native_wait_observing(&mut output, observe_flat, || {
                native_status(&harness, order.client_order_id()) == OrderStatus::Accepted
                    && connected()
            })
            .await;
        }
        assert!(
            native_wait_observing(&mut output, observe_flat, || flat_seen.get())
                .await
                .is_empty()
        );

        hold_maker_cutoff(&peer, &harness).await;
        let pending = native_order_builder(&harness, "overlapping-rest-fill", OrderSide::Buy)
            .quantity(Quantity::from("0.10"))
            .time_in_force(TimeInForce::Gtc)
            .build();
        let pending_id = pending.client_order_id();
        native_submit(&harness, &pending, None);
        native_wait(&mut output, || {
            native_status(&harness, pending_id) == OrderStatus::Submitted
        })
        .await;

        while peer.submissions.writes.lock().unwrap().len() < 3 {
            peer.submissions.written.notified().await;
        }

        // The two fills net to zero in position and retain their individual principal holds.
        let mut fills = Vec::new();

        for id in ids {
            native_fill_for_order(&peer, id.as_str(), "0.10", true);
            let mut fill = peer.fills.lock().unwrap()["fills"][0].clone();
            fill["fill_id"] = id.as_str().into();
            fill["trade_id"] = id.as_str().into();
            fill["fee_cost"] = "0.000000".into();
            fills.push(fill);
        }

        for row in peer.orders.lock().unwrap()["orders"]
            .as_array_mut()
            .unwrap()
        {
            row["taker_fees_dollars"] = "0.000000".into();
        }

        peer.positions.lock().unwrap()["market_positions"][0]["position_fp"] = "0.00".into();
        *peer.fills.lock().unwrap() = json!({"fills": fills, "cursor": ""});
        let cash = dec("1.0001");
        peer.balance.lock().unwrap()["balance_dollars"] = "1.0001".into();
        let held = native_balance(&harness);
        assert_eq!(held.total.as_decimal(), cash);
        assert!(output.is_empty());

        // Local submission activity does not hold back the fills this pass collected.
        peer.cutoff_gate
            .add_permits(tokio::sync::Semaphore::MAX_PERMITS);

        let events = native_wait(&mut output, || {
            connected()
                && ids
                    .iter()
                    .all(|id| native_status(&harness, *id) == OrderStatus::Filled)
                && native_status(&harness, pending_id) == OrderStatus::Accepted
                && maker_reservations(&harness) == (dec("0.06"), dec("0.10"))
        })
        .await;

        let [
            OrderEventAny::Accepted(accepted),
            OrderEventAny::Filled(entry_fill),
            OrderEventAny::Filled(exit_fill),
        ] = events.as_slice()
        else {
            panic!("expected one acceptance and two fills, received {events:?}");
        };

        assert_eq!(accepted.client_order_id, pending_id);
        assert_eq!([entry_fill.client_order_id, exit_fill.client_order_id], ids);
        assert_eq!(entry_fill.last_qty, Quantity::from("0.10"));
        assert_eq!(exit_fill.last_qty, Quantity::from("0.10"));
        let balance = native_balance(&harness);
        assert_eq!(balance.total.as_decimal(), cash);
        assert_eq!(balance.locked.as_decimal(), dec("0.1600"));
        assert_eq!(balance.free.as_decimal(), dec("0.8401"));
        assert_eq!(peer.balance_reads.load(Ordering::SeqCst), 1);
        peer.submissions.ack_gate.add_permits(1);
        native_disconnect(&harness).await;
    })
    .await
    .unwrap();
}

#[rstest]
#[case::unequal("0.20", "0.10", "0.10", ["0.9601", "0.1700", "0.7901"], ["0.14", "0.05", "0.01"])]
#[case::offsetting("0.10", "0.20", "0", ["1.0101", "0.2200", "0.7901"], ["0.09", "0", "0.01"])]
#[tokio::test]
async fn maker_distinct_partial_fills_preserve_each_order(
    #[case] bid_fill: &str,
    #[case] bid_leaves: &str,
    #[case] net: &str,
    #[case] cash: [&str; 3],
    #[case] position_economics: [&str; 3],
) {
    use nautilus_model::events::OrderEventType::{Accepted, Filled, Submitted};

    tokio::time::timeout(Duration::from_secs(25), async {
        let peer = Peer::with_timeout(None, 10).await;
        let (harness, mut output, _data) = maker_consumer(&peer).await;
        peer.submissions.ack_gate.add_permits(2);
        let bid = native_order_builder(&harness, "maker-bid", OrderSide::Buy)
            .quantity(Quantity::from("0.30"))
            .price(Price::from("0.50"))
            .post_only(true)
            .build();
        let ask = native_order_builder(&harness, "maker-ask", OrderSide::Sell)
            .quantity(Quantity::from("0.40"))
            .post_only(true)
            .build();
        let mut events = Vec::new();
        for order in [&bid, &ask] {
            native_submit(&harness, order, None);
            events.extend(
                native_wait_observing(&mut output, assert_no_maker_order_reports, || {
                    maker_ready(&harness)
                        && native_status(&harness, order.client_order_id()) == OrderStatus::Accepted
                })
                .await,
            );
        }
        assert_eq!(
            native_status(&harness, bid.client_order_id()),
            OrderStatus::Accepted
        );
        assert_maker_cash(
            &harness,
            false,
            ["1.0001", "0.3100", "0.6901"],
            "0.3100",
            "0",
        );

        hold_maker_cutoff(&peer, &harness).await;
        let latest_parent =
            maker_parent_created_at(&peer, &bid).max(maker_parent_created_at(&peer, &ask));
        let second = jiff::Timestamp::now();
        let first = second
            .checked_sub(jiff::SignedDuration::from_nanos(1))
            .unwrap();
        assert!(latest_parent < first);
        let executions = [
            (
                &bid,
                "native-1",
                "maker-fill-a",
                ["0.50", bid_fill, bid_leaves],
                first,
            ),
            (
                &ask,
                "native-2",
                "maker-fill-b",
                ["0.60", "0.10", "0.30"],
                second,
            ),
        ];
        for (order, _, trade, terms, time) in executions {
            maker_fill_row(&peer, order, trade, terms[1], "resting", time);
        }
        maker_snapshot(&peer, net, cash[0], position_economics, second);
        let (working, unsettled) = if net == "0" {
            ("0.2200", "0.0900")
        } else {
            ("0.1700", "0.1400")
        };
        peer.cutoff_gate.add_permits(1);
        events.extend(
            native_wait_observing(&mut output, assert_no_maker_order_reports, || {
                maker_ready(&harness)
                    && [&bid, &ask].iter().all(|order| {
                        native_status(&harness, order.client_order_id())
                            == OrderStatus::PartiallyFilled
                    })
            })
            .await,
        );
        assert_eq!(events.len(), 6);
        for (order, venue, trade, terms, time) in executions {
            let own: Vec<_> = events
                .iter()
                .filter(|event| event.client_order_id() == order.client_order_id())
                .cloned()
                .collect();
            assert_maker_events(&harness, order, venue, &own, &[Submitted, Accepted, Filled]);
            assert_maker_fill(
                &own[2],
                order.order_side(),
                trade,
                [terms[1], terms[0]],
                time,
            );
        }
        let assert_partials = || {
            for (order, venue, trade, terms, _) in executions {
                assert_maker_order(
                    &harness,
                    order,
                    venue,
                    OrderStatus::PartiallyFilled,
                    terms,
                    Some(trade),
                );
            }
            assert_maker_position(&harness, &bid, net);
            assert_maker_cash(
                &harness,
                false,
                ["1.0001", "0.3100", "0.6901"],
                working,
                unsettled,
            );
        };
        assert_partials();
        assert_maker_replay(&peer, &harness, &mut output, net).await;
        assert_partials();
        native_disconnect(&harness).await;
        assert!(drain_maker_events(&mut output).is_empty());
        assert_maker_creates(&peer, &[&bid, &ask]);
        assert!(peer.changes.writes.lock().unwrap().is_empty());
    })
    .await
    .unwrap();
}

async fn submit_gap_orders(
    peer: &Peer,
    harness: &ExecutionHarness,
    output: &mut tokio::sync::mpsc::UnboundedReceiver<ExecutionEvent>,
    orders: &[&OrderAny],
) {
    peer.submissions.ack_gate.add_permits(orders.len());
    for order in orders {
        native_submit(harness, order, None);
        native_wait_observing(output, assert_no_maker_order_reports, || {
            native_status(harness, order.client_order_id()) == OrderStatus::Accepted
                && maker_ready(harness)
        })
        .await;
    }
}

#[rstest]
#[case::missing_first(false)]
#[case::missing_last(true)]
#[tokio::test]
async fn maker_missing_parent_preserves_independent_execution(#[case] reverse: bool) {
    assert_maker_gap_execution(true, reverse).await;
}

#[tokio::test]
async fn maker_partial_detail_gap_preserves_independent_execution() {
    assert_maker_gap_execution(false, false).await;
}

async fn assert_maker_gap_execution(missing_parent: bool, reverse: bool) {
    tokio::time::timeout(Duration::from_secs(22), async {
        let peer = Peer::with_timeout(None, 10).await;
        let (harness, mut output, _data) = maker_consumer(&peer).await;
        let [a, b] = [
            ("gap-a", OrderSide::Buy, "0.50", "0.50"),
            ("complete-b", OrderSide::Sell, "0.25", "0.60"),
        ]
        .map(|(id, side, qty, price)| {
            native_order_builder(&harness, id, side)
                .quantity(Quantity::from(qty))
                .price(Price::from(price))
                .post_only(true)
                .time_in_force(TimeInForce::Gtc)
                .build()
        });
        let orders = if reverse { [&b, &a] } else { [&a, &b] };
        submit_gap_orders(&peer, &harness, &mut output, &orders).await;
        maker_snapshot(&peer, "0.00", "1.0001", ["0"; 3], jiff::Timestamp::now());
        peer.cutoff_gate
            .forget_permits(peer.cutoff_gate.available_permits());
        assert_maker_replay(&peer, &harness, &mut output, "0.00").await;
        assert_maker_cash(
            &harness,
            false,
            ["1.0001", "0.3500", "0.6501"],
            "0.3500",
            "0",
        );
        hold_maker_cutoff(&peer, &harness).await;

        let now = jiff::Timestamp::now();
        if missing_parent {
            maker_fill_row(&peer, &a, "a1", "0.50", "executed", now);
        } else {
            maker_fill_row(&peer, &a, "a1", "0.30", "resting", now);
            maker_fill_row(&peer, &a, "a2", "0.20", "executed", now);
        }
        maker_fill_row(&peer, &b, "b1", "0.25", "executed", now);
        let a_index = usize::from(reverse);
        let full_orders = {
            let mut rows = peer.orders.lock().unwrap();
            rows["orders"][a_index]["fill_count_fp"] = "0.50".into();
            rows["orders"][a_index]["maker_fill_cost_dollars"] = "0.2500".into();
            rows["orders"][a_index]["maker_fees_dollars"] = "0.0005".into();
            rows["orders"][1 - a_index]["maker_fees_dollars"] = "0.0001".into();
            rows.clone()
        };
        let venue_a = full_orders["orders"][a_index]["order_id"].clone();
        let venue_b = full_orders["orders"][1 - a_index]["order_id"]
            .as_str()
            .unwrap();
        let full_fills = {
            let mut fills = peer.fills.lock().unwrap();
            for fill in fills["fills"].as_array_mut().unwrap() {
                fill["fee_cost"] = match fill["fill_id"].as_str().unwrap() {
                    "a1" if missing_parent => "0.0005",
                    "a1" => "0.0002",
                    "a2" => "0.0003",
                    "b1" => "0.0001",
                    trade => panic!("unexpected trade {trade}"),
                }
                .into();
            }
            let all = fills.clone();
            if !missing_parent {
                fills["fills"]
                    .as_array_mut()
                    .unwrap()
                    .retain(|fill| fill["fill_id"] != "a2");
            }
            all
        };
        if missing_parent {
            *peer.order_lookup.lock().unwrap() = Some(venue_a.clone());
            peer.orders.lock().unwrap()["orders"]
                .as_array_mut()
                .unwrap()
                .remove(a_index);
        }
        maker_snapshot(&peer, "0.25", "0.8995", ["0.3500", "0.1250", "0.0250"], now);
        peer.positions.lock().unwrap()["market_positions"][0]["fees_paid_dollars"] =
            "0.0006".into();

        let next = peer.cutoff_read.notified();
        peer.cutoff_gate.add_permits(1);
        let early = apply_until_observing(&mut output, next, |event| {
            assert_no_maker_order_reports(event);
            assert!(!matches!(
                event,
                ExecutionEvent::Report(ExecutionReport::Position(_))
            ));
        })
        .await;
        let [OrderEventAny::Filled(first)] = early.as_slice() else {
            panic!("expected only the independently supported fill, got {early:?}");
        };
        assert_eq!(first.client_order_id, b.client_order_id());
        assert_eq!(first.venue_order_id.as_str(), venue_b);
        assert_eq!(first.order_side, OrderSide::Sell);
        assert_eq!(first.trade_id, TradeId::from("b1"));
        assert_eq!(first.last_qty, Quantity::from("0.25"));
        assert_eq!(first.last_px, Price::from("0.600000"));
        assert_eq!(first.liquidity_side, LiquiditySide::Maker);
        assert_eq!(first.commission.unwrap().as_decimal(), dec("0.0001"));
        assert_eq!(
            native_status(&harness, a.client_order_id()),
            OrderStatus::Accepted
        );
        assert!(!maker_ready(&harness));
        assert_maker_position(&harness, &a, "-0.25");
        assert_maker_cash(
            &harness,
            false,
            ["1.0001", "0.3501", "0.6500"],
            "0.2500",
            "0.1001",
        );

        if missing_parent {
            let targets = peer.scoped_positions.targets.lock().unwrap();
            let direct = format!("/portfolio/orders/{}", venue_a.as_str().unwrap());
            assert_eq!(
                targets.iter().filter(|target| **target == direct).count(),
                1
            );
            for prefix in ["/portfolio/orders?ticker=", "/historical/orders?ticker="] {
                assert_eq!(
                    targets
                        .iter()
                        .filter(|target| {
                            target.starts_with(prefix)
                                && query_value(target, "min_ts").is_none()
                                && query_value(target, "status").is_none()
                        })
                        .count(),
                    1
                );
            }
        }
        *peer.orders.lock().unwrap() = full_orders;
        *peer.fills.lock().unwrap() = full_fills;
        peer.cutoff_gate.add_permits(1);
        let recovered = native_wait_observing(&mut output, assert_no_maker_order_reports, || {
            maker_ready(&harness)
                && native_status(&harness, a.client_order_id()) == OrderStatus::Filled
        })
        .await;
        let expected = if missing_parent {
            &[("a1", "0.50", "0.0005")][..]
        } else {
            &[("a1", "0.30", "0.0002"), ("a2", "0.20", "0.0003")][..]
        };
        assert_eq!(recovered.len(), expected.len());
        for (event, (trade, qty, fee)) in recovered.iter().zip(expected) {
            let OrderEventAny::Filled(fill) = event else {
                panic!("{event:?}")
            };
            assert_eq!(fill.client_order_id, a.client_order_id());
            assert_eq!(fill.venue_order_id.as_str(), venue_a.as_str().unwrap());
            assert_eq!(fill.order_side, OrderSide::Buy);
            assert_eq!(fill.trade_id, TradeId::from(*trade));
            assert_eq!(fill.last_qty, Quantity::from(*qty));
            assert_eq!(fill.last_px, Price::from("0.500000"));
            assert_eq!(fill.liquidity_side, LiquiditySide::Maker);
            assert_eq!(fill.commission.unwrap().as_decimal(), dec(fee));
        }
        for replay in [false, true] {
            if replay {
                assert_maker_replay(&peer, &harness, &mut output, "0.25").await;
            }
            assert_maker_position(&harness, &a, "0.25");
            let cash = ["1.0001", "0.3506", "0.6495"];
            assert_maker_cash(&harness, false, cash, "0", "0.3506");
        }
        assert_maker_creates(&peer, &orders);
        assert!(peer.changes.writes.lock().unwrap().is_empty());
        native_disconnect(&harness).await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn maker_gap_preserves_independent_native_changes() {
    tokio::time::timeout(Duration::from_secs(22), async {
        let peer = Peer::with_timeout(None, 10).await;
        let (harness, mut output, _data) = maker_consumer(&peer).await;
        let [a, amended, canceled] = ["gap-a", "amend-b", "cancel-c"].map(|id| {
            native_order_builder(&harness, id, OrderSide::Buy)
                .quantity(Quantity::from("0.50"))
                .post_only(true)
                .time_in_force(TimeInForce::Gtc)
                .build()
        });
        submit_gap_orders(&peer, &harness, &mut output, &[&a, &amended, &canceled]).await;
        hold_maker_cutoff(&peer, &harness).await;
        {
            let mut orders = peer.orders.lock().unwrap();
            let gap = &mut orders["orders"][0];
            gap["fill_count_fp"] = "0.25".into();
            gap["remaining_count_fp"] = "0.25".into();
            gap["last_update_time"] = jiff::Timestamp::now().to_string().into();
        }
        let cached = |order: &OrderAny| {
            harness
                .cache()
                .borrow()
                .order(&order.client_order_id())
                .unwrap()
                .clone()
        };
        let (amended, canceled) = (cached(&amended), cached(&canceled));

        *peer.changes.mode.lock().unwrap() = "lost".into();
        native_modify(&harness, &amended, None, Some(Price::from("0.40")));
        peer.changes.written.notified().await;
        native_cancel(&harness, &canceled);
        peer.changes.written.notified().await;
        peer.changes.ack_gate.add_permits(2);
        let next = peer.cutoff_read.notified();
        peer.cutoff_gate.add_permits(1);
        let events = apply_until_observing(&mut output, next, assert_no_maker_order_reports).await;
        let [
            OrderEventAny::Updated(update),
            OrderEventAny::Canceled(cancel),
        ] = events.as_slice()
        else {
            panic!("unexpected gap events {events:?}");
        };
        assert_eq!(update.client_order_id, amended.client_order_id());
        assert_eq!(update.venue_order_id, amended.venue_order_id());
        assert_eq!(update.price, Some(Price::from("0.40")));
        assert_eq!(cancel.client_order_id, canceled.client_order_id());
        assert_eq!(cancel.venue_order_id, canceled.venue_order_id());
        assert!(!maker_ready(&harness));
        assert_maker_cash(&harness, false, ["1.0001", "0.50", "0.5001"], "0.50", "0");
        {
            let writes = peer.changes.writes.lock().unwrap();
            assert_eq!(writes.len(), 2);
            assert!(
                writes[0]
                    .0
                    .starts_with("POST /portfolio/events/orders/native-2/amend?")
            );
            let amend: Value = serde_json::from_str(&writes[0].1).unwrap();
            assert_eq!(amend["price"], "0.4000");
            assert_eq!(amend["client_order_id"], amended.client_order_id().as_str());
            assert_change_wire(&writes[1], "cancel", &canceled, 0);
        }
        native_disconnect(&harness).await;
        assert!(drain_maker_events(&mut output).is_empty());
        assert_eq!(peer.changes.writes.lock().unwrap().len(), 2);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn native_recovery_retains_order_confirmation_when_another_fill_is_missing() {
    tokio::time::timeout(Duration::from_secs(18), async {
        let peer = Peer::with_timeout(None, 10).await;
        peer.submissions.ack_gate.add_permits(2);
        let (harness, mut output, _data) = native_consumer(&peer).await;
        let amended = native_order_builder(&harness, "amended", OrderSide::Buy)
            .quantity(Quantity::from("0.10"))
            .time_in_force(TimeInForce::Gtc)
            .build();
        let filled = native_order_builder(&harness, "filled", OrderSide::Buy)
            .quantity(Quantity::from("0.10"))
            .time_in_force(TimeInForce::Gtc)
            .build();

        let connected = || {
            harness
                .exec_engine()
                .borrow()
                .get_client(&harness.client_id())
                .unwrap()
                .is_connected()
        };

        for order in [&amended, &filled] {
            native_submit(&harness, order, None);
            native_wait(&mut output, || {
                native_status(&harness, order.client_order_id()) == OrderStatus::Accepted
                    && connected()
            })
            .await;
        }

        // The last submission acknowledgement can invalidate an in-flight refresh ticket
        loop {
            let event = output.recv().await.unwrap();
            let refreshed = matches!(event, ExecutionEvent::Account(_));
            AsyncRunner::handle_exec_event(event);

            if refreshed {
                break;
            }
        }

        hold_maker_cutoff(&peer, &harness).await;

        let version = jiff::Timestamp::now();

        let notice = {
            let mut orders = peer.orders.lock().unwrap();
            let row = &mut orders["orders"][0];
            row["yes_price_dollars"] = "0.4000".into();
            row["no_price_dollars"] = "0.6000".into();
            row["last_update_time"] = version.to_string().into();
            json!({"type": "user_order", "msg": row})
        };

        native_fill_for_order(&peer, "filled", "0.10", true);
        let fills = std::mem::replace(
            &mut *peer.fills.lock().unwrap(),
            json!({"fills": [], "cursor": ""}),
        );
        let retry = peer.cutoff_read.notified();
        *peer.notification.lock().unwrap() = Some(notice);
        peer.notification_ready.notify_one();
        wait_until_async(|| async { !connected() }, Duration::from_secs(5)).await;
        peer.cutoff_gate.add_permits(1);

        let first = apply_until(&mut output, retry).await;
        let [OrderEventAny::Updated(update)] = first.as_slice() else {
            panic!("expected only the supported amendment, got {first:?}");
        };
        assert_eq!(update.client_order_id, amended.client_order_id());
        assert_eq!(update.price, Some(Price::from("0.400000")));
        assert_eq!(
            native_status(&harness, filled.client_order_id()),
            OrderStatus::Accepted
        );
        assert!(!connected());

        {
            let mut orders = peer.orders.lock().unwrap();
            let row = &mut orders["orders"][0];
            row["yes_price_dollars"] = "0.5000".into();
            row["no_price_dollars"] = "0.5000".into();
            row["last_update_time"] = version
                .checked_add(jiff::SignedDuration::from_millis(1))
                .unwrap()
                .to_string()
                .into();
        }

        *peer.fills.lock().unwrap() = fills;

        let next_pass = peer.cutoff_read.notified();
        peer.cutoff_gate.add_permits(1);

        let recovered = native_wait(&mut output, || {
            connected() && native_status(&harness, filled.client_order_id()) == OrderStatus::Filled
        });

        let events = tokio::select! {
            biased;
            events = recovered => events,
            () = next_pass => panic!("confirmed order terms did not survive the failed pass"),
        };

        let ([OrderEventAny::Updated(update), OrderEventAny::Filled(fill)]
        | [OrderEventAny::Filled(fill), OrderEventAny::Updated(update)]) = events.as_slice()
        else {
            panic!("expected one amendment and one fill, received {events:?}");
        };

        assert_eq!(update.client_order_id, amended.client_order_id());
        assert_eq!(update.price, Some(Price::from("0.500000")));
        assert_eq!(fill.client_order_id, filled.client_order_id());
        assert_eq!(fill.last_qty, Quantity::from("0.10"));
        let balance = native_balance(&harness);
        assert_eq!(balance.total.as_decimal(), dec("1.0001"));
        assert_eq!(balance.locked.as_decimal(), dec("0.1101"));
        assert_eq!(balance.free.as_decimal(), dec("0.89"));
        native_disconnect(&harness).await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn native_quote_bursts_continue_through_account_and_fill_recovery() {
    const BURST: usize = 8;
    const LOCAL_ROUNDS: usize = 2;

    tokio::time::timeout(Duration::from_secs(25), async {
        let peer = Peer::with_timeout(None, 10).await;

        // Recovery cadence comes from the cutoff gates
        {
            let mut limits = peer.limits.lock().unwrap();
            limits["read"]["refill_rate"] = 20_000.into();
            limits["read"]["bucket_capacity"] = 20_000.into();
        }

        peer.submissions.ack_gate.add_permits(1);
        let (harness, mut output, _data) = native_consumer(&peer).await;
        let order = native_order_builder(&harness, "fill-coverage", OrderSide::Buy)
            .quantity(Quantity::from("0.10"))
            .time_in_force(TimeInForce::Gtc)
            .build();
        let id = order.client_order_id();

        let connected = || {
            harness
                .exec_engine()
                .borrow()
                .get_client(&harness.client_id())
                .unwrap()
                .is_connected()
        };

        let writes = || peer.submissions.writes.lock().unwrap().len();

        let phase = |completed: &str, next: &str| {
            eprintln!(
                "quote burst: completed={completed}, next={next}, cutoffs={}, permits={}, writes={}, ready={}, order={:?}, requests={:?}",
                peer.cutoff_reads.load(Ordering::SeqCst),
                peer.cutoff_gate.available_permits(),
                writes(),
                connected(),
                harness.cache().borrow().order(&id).map(|order| order.status()),
                startup_trace(&peer).requests,
            );
        };
        phase("peer setup", "initial acceptance and Cash");
        native_submit(&harness, &order, None);
        let accepted = Cell::new(false);
        let cash = Cell::new(false);
        native_wait_observing(&mut output, |event| match event {
            ExecutionEvent::Order(OrderEventAny::Accepted(_)) => accepted.set(true),
            ExecutionEvent::Account(_) if accepted.get() => cash.set(true),
            _ => {}
        }, || cash.get() && connected()).await;

        assert_eq!(writes(), 1);
        phase("initial acceptance and Cash", "initial parked cutoff");
        hold_maker_cutoff(&peer, &harness).await;

        let hold = dec("0.006000");

        for round in 1..=LOCAL_ROUNDS {
            let burst = format!("local-{round}");
            phase("parked cutoff", &burst);
            native_quote_burst(&harness, &peer, &mut output, &burst, BURST).await;
            assert_eq!(writes(), 1 + BURST * round);
            assert_eq!(
                native_balance(&harness).locked.as_decimal(),
                dec("0.06") + hold * Decimal::from(BURST * round)
            );
            assert!(output.is_empty());
            phase(&burst, "successor collection");
            let seen = peer.cutoff_reads.load(Ordering::SeqCst);
            peer.cutoff_gate.add_permits(1);
            assert!(apply_until(&mut output, wait_until_cutoff_after(&peer, seen)).await.is_empty());
            assert!(native_wait(&mut output, connected).await.is_empty());
            assert_eq!(native_status(&harness, id), OrderStatus::Accepted);
            assert_eq!(
                native_balance(&harness).locked.as_decimal(),
                dec("0.06") + hold * Decimal::from(BURST * round)
            );
            assert_eq!(native_balance(&harness).total.as_decimal(), dec("1.0001"));
        }

        phase("local burst 2 successor parked", "missing-fill notification");
        let resting = peer.orders.lock().unwrap().clone();
        let starting_positions = peer.positions.lock().unwrap().clone();
        let starting_cash = peer.balance.lock().unwrap()["balance_dollars"].clone();
        let cash = native_fill_for_order(&peer, "fill-coverage", "0.10", true);
        let filled_positions =
            std::mem::replace(&mut *peer.positions.lock().unwrap(), starting_positions);
        peer.balance.lock().unwrap()["balance_dollars"] = starting_cash;
        let filled = std::mem::replace(&mut *peer.orders.lock().unwrap(), resting);
        let fills = std::mem::replace(
            &mut *peer.fills.lock().unwrap(),
            json!({"fills": [], "cursor": ""}),
        );
        let fill = &fills["fills"][0];
        let trade_id = TradeId::from(fill["fill_id"].as_str().unwrap());
        let ts: jiff::Timestamp = fill["created_time"].as_str().unwrap().parse().unwrap();
        *peer.notification.lock().unwrap() = Some(json!({
            "type": "fill",
            "msg": {
                "trade_id": fill["fill_id"],
                "market_ticker": fill["market_ticker"],
                "order_id": fill["order_id"],
                "exchange_index": 3,
                "subaccount_number": 0,
                "ts_ms": ts.as_millisecond(),
            }
        }));
        peer.notification_ready.notify_one();
        wait_until_async(|| async { !connected() }, Duration::from_secs(5)).await;
        let phases = [("missing-fill", None), ("lagging-order", Some(fills))];
        for (phase_index, (name, partial_fills)) in phases.into_iter().enumerate() {
            if let Some(fills) = partial_fills {
                *peer.fills.lock().unwrap() = fills;
            }

            phase("incomplete recovery cutoff parked", name);
            native_quote_burst(&harness, &peer, &mut output, name, BURST).await;
            phase(name, "successor collection");
            assert_eq!(writes(), 1 + BURST * (LOCAL_ROUNDS + phase_index + 1));
            assert!(output.is_empty());
            let seen = peer.cutoff_reads.load(Ordering::SeqCst);
            peer.cutoff_gate.add_permits(1);
            assert!(apply_until(&mut output, wait_until_cutoff_after(&peer, seen)).await.is_empty());
            assert!(!connected());
            assert_eq!(native_status(&harness, id), OrderStatus::Accepted);
        }

        {
            let mut orders = peer.orders.lock().unwrap();

            let recovering: Vec<_> = orders["orders"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|row| {
                    let id = row["client_order_id"].as_str().unwrap();
                    id.starts_with("missing-fill") || id.starts_with("lagging-order")
                })
                .cloned()
                .collect();

            *orders = filled;
            orders["orders"].as_array_mut().unwrap().extend(recovering);
        }

        *peer.positions.lock().unwrap() = filled_positions;
        peer.balance.lock().unwrap()["balance_dollars"] = cash.to_string().into();
        peer.cutoff_gate.add_permits(1);

        phase("lagging-order successor", "authoritative fill and Cash");
        let events = native_wait(&mut output, || {
            connected() && native_status(&harness, id) == OrderStatus::Filled
        })
        .await;

        let [OrderEventAny::Filled(fill)] = events.as_slice() else {
            panic!("expected one fill, received {events:?}");
        };

        assert_eq!(fill.client_order_id, id);
        assert_eq!(fill.trade_id, trade_id);
        assert_eq!(fill.last_qty, Quantity::from("0.10"));
        assert_eq!(harness.cache().borrow().order(&id).unwrap().trade_ids(), [&trade_id]);
        let total = dec("1.0001");
        let unsettled = total - cash;
        let locked = hold * Decimal::from(BURST * (LOCAL_ROUNDS + 2)) + unsettled;
        let balance = native_balance(&harness);
        assert_eq!(balance.total.as_decimal(), total);
        assert_eq!(balance.locked.as_decimal(), locked);
        assert_eq!(locked, dec("0.2521"));
        assert_eq!(balance.free.as_decimal(), total - locked);

        phase("authoritative fill and Cash", "after-fill burst");
        native_quote_burst(&harness, &peer, &mut output, "after-fill", BURST).await;
        assert_eq!(writes(), 1 + BURST * (LOCAL_ROUNDS + 3));
        let locked = locked + hold * Decimal::from(BURST);
        let balance = native_balance(&harness);
        assert_eq!(balance.total.as_decimal(), total);
        assert_eq!(balance.locked.as_decimal(), locked);
        assert_eq!(locked, dec("0.3001"));
        assert_eq!(balance.free.as_decimal(), total - locked);
        phase("after-fill burst", "shutdown");
        native_disconnect(&harness).await;
    })
    .await
    .unwrap();
}

async fn native_quote_burst(
    harness: &ExecutionHarness,
    peer: &Peer,
    output: &mut tokio::sync::mpsc::UnboundedReceiver<ExecutionEvent>,
    prefix: &str,
    count: usize,
) {
    peer.submissions.ack_gate.add_permits(count);
    let mut ids = Vec::with_capacity(count);
    for index in 0..count {
        let order = native_quote_order(harness, prefix, index);
        native_try_submit(harness, &order, None)
            .unwrap_or_else(|e| panic!("{prefix} quote {index} failed admission: {e}"));
        ids.push(order.client_order_id());
    }

    let events = native_wait(output, || {
        ids.iter()
            .all(|id| native_status(harness, *id) == OrderStatus::Accepted)
            || ids.iter().any(|id| {
                matches!(
                    native_status(harness, *id),
                    OrderStatus::Denied | OrderStatus::Rejected
                )
            })
    })
    .await;

    assert_eq!(events.len(), count * 2, "{prefix} order events: {events:?}");

    for id in ids {
        let quote_events: Vec<_> = events
            .iter()
            .filter(|event| event.client_order_id() == id)
            .collect();
        assert!(
            matches!(
                quote_events.as_slice(),
                [OrderEventAny::Submitted(_), OrderEventAny::Accepted(_)]
            ),
            "{id} order events: {quote_events:?}"
        );
    }
}

fn native_quote_order(harness: &ExecutionHarness, prefix: &str, index: usize) -> OrderAny {
    native_order_builder(harness, &format!("{prefix}-{index}"), OrderSide::Buy)
        .quantity(Quantity::from("0.01"))
        .time_in_force(TimeInForce::Gtc)
        .build()
}

async fn native_reset_on_fill(
    harness: &ExecutionHarness,
    output: &mut tokio::sync::mpsc::UnboundedReceiver<ExecutionEvent>,
    events: &mut Vec<OrderEventAny>,
    id: ClientOrderId,
) {
    loop {
        let event = output.recv().await.unwrap();
        if let ExecutionEvent::Order(order) = &event {
            events.push(order.clone());
        }

        if matches!(&event, ExecutionEvent::Order(OrderEventAny::Filled(_))) {
            assert_eq!(native_status(harness, id), OrderStatus::Accepted);
            harness
                .exec_engine()
                .borrow_mut()
                .get_client_adapter_mut(&harness.client_id())
                .unwrap()
                .reset()
                .unwrap();
            let replay = native_reconnect(harness, output).await;
            assert!(replay.iter().all(|event| matches!(
                event,
                ExecutionEvent::Report(ExecutionReport::Position(_))
            )));
            AsyncRunner::handle_exec_event(event);
            replay_bootstrap(&replay);
            break;
        }

        AsyncRunner::handle_exec_event(event);
    }
}

#[rstest]
#[case(false)]
#[case(true)]
#[tokio::test]
async fn native_gtc_queued_denial_keeps_the_submission_claim(#[case] upfront: bool) {
    tokio::time::timeout(Duration::from_secs(12), async {
        let peer = Peer::with_timeout(None, 10).await;
        let (harness, mut output, _data) = native_consumer(&peer).await;

        let params = if upfront {
            Some(nautilus_core::Params::new(
                [("subaccount".into(), 1.into())].into(),
            ))
        } else {
            None
        };

        // The off-grid price fails in the queued submission task, after the claim
        let order = native_order_builder(&harness, "denied-duplicate", OrderSide::Buy)
            .price(Price::from(if upfront { "0.600000" } else { "0.600100" }))
            .time_in_force(TimeInForce::Gtc)
            .build();
        native_submit(&harness, &order, params);
        let mut denied = None;
        while denied.is_none() {
            let event = output.recv().await.unwrap();
            if let ExecutionEvent::Order(OrderEventAny::Denied(value)) = event {
                denied = Some(value);
            } else {
                AsyncRunner::handle_exec_event(event);
            }
        }

        assert_eq!(
            native_status(&harness, order.client_order_id()),
            OrderStatus::Initialized
        );
        let cmd = SubmitOrder::from_order(
            &order,
            harness.trader_id(),
            Some(harness.client_id()),
            None,
            UUID4::new(),
            UnixNanos::default(),
        );
        assert_eq!(
            harness
                .exec_engine()
                .borrow()
                .get_client(&harness.client_id())
                .unwrap()
                .submit_order(cmd)
                .unwrap_err()
                .to_string(),
            "Kalshi submission already claimed"
        );

        let query = QueryOrder::new(
            harness.trader_id(),
            Some(harness.client_id()),
            order.strategy_id(),
            order.instrument_id(),
            order.client_order_id(),
            None,
            UUID4::new(),
            UnixNanos::default(),
            None,
            None,
        );

        harness
            .exec_engine()
            .borrow()
            .get_client(&harness.client_id())
            .unwrap()
            .query_order(query)
            .unwrap();

        let replay = native_wait(&mut output, || {
            harness
                .exec_engine()
                .borrow()
                .get_client(&harness.client_id())
                .unwrap()
                .is_connected()
        })
        .await;

        assert_eq!(replay, Vec::<OrderEventAny>::new());
        assert_eq!(native_balance(&harness).locked.as_decimal(), Decimal::ZERO);
        assert_eq!(native_balance(&harness).free.as_decimal(), dec("1.0001"));
        AsyncRunner::handle_exec_event(ExecutionEvent::Order(OrderEventAny::Denied(
            denied.unwrap(),
        )));
        assert_eq!(
            native_status(&harness, order.client_order_id()),
            OrderStatus::Denied
        );
        assert_eq!(peer.submissions.writes.lock().unwrap().len(), 0);
        assert_eq!(native_balance(&harness).locked.as_decimal(), Decimal::ZERO);
        native_disconnect(&harness).await;
    })
    .await
    .unwrap();
}

#[allow(
    clippy::await_holding_refcell_ref,
    reason = "lifecycle owns the client borrow and does not consume order events"
)]
async fn native_disconnect(harness: &ExecutionHarness) {
    harness
        .exec_engine()
        .borrow_mut()
        .get_client_adapter_mut(&harness.client_id())
        .unwrap()
        .disconnect()
        .await
        .unwrap();
}

#[allow(
    clippy::await_holding_refcell_ref,
    reason = "bootstrap consumes accounts and queues order events until the client borrow ends"
)]
async fn native_reconnect(
    harness: &ExecutionHarness,
    output: &mut tokio::sync::mpsc::UnboundedReceiver<ExecutionEvent>,
) -> Vec<ExecutionEvent> {
    let mut engine = harness.exec_engine().borrow_mut();
    let client = engine.get_client_adapter_mut(&harness.client_id()).unwrap();
    client.stop().unwrap();
    client.disconnect().await.unwrap();
    advance_balance_interval().await;
    connect_consuming_accounts(client.as_mut(), output).await
}

async fn replay_native_terminal(
    harness: &ExecutionHarness,
    output: &mut tokio::sync::mpsc::UnboundedReceiver<ExecutionEvent>,
    original: &OrderAny,
) {
    native_disconnect(harness).await;
    let replay = native_reconnect(harness, output).await;
    for event in &replay {
        assert!(matches!(
            event,
            ExecutionEvent::Report(ExecutionReport::Position(_))
        ));
    }
    replay_bootstrap(&replay);
    assert!(drain_maker_events(output).is_empty());
    let cache = harness.cache().borrow();
    let current = cache.order(&original.client_order_id()).unwrap();
    assert_eq!(current.venue_order_id(), original.venue_order_id());
    assert_eq!(current.status(), OrderStatus::Canceled);
}

#[tokio::test]
async fn native_gtc_reset_keeps_pending_write_authority_for_late_recovery() {
    tokio::time::timeout(Duration::from_secs(78), async {
        let peer = Peer::with_timeout(None, 10).await;
        *peer.submissions.outcome.lock().unwrap() = "unknown".into();
        let (harness, mut output, _data) = native_consumer(&peer).await;
        let order = native_order(&harness, "reset-pending", OrderSide::Buy, false);
        let id = order.client_order_id();
        native_submit(&harness, &order, None);
        let events = native_wait(&mut output, || {
            native_status(&harness, id) == OrderStatus::Submitted
        })
        .await;

        assert_eq!(events.len(), 1);
        peer.submissions.written.notified().await;
        let held = native_balance(&harness);
        harness
            .exec_engine()
            .borrow_mut()
            .get_client_adapter_mut(&harness.client_id())
            .unwrap()
            .reset()
            .unwrap();
        native_disconnect(&harness).await;
        peer.submissions.ack_gate.add_permits(1);
        let replay = native_reconnect(&harness, &mut output).await;
        assert!(replay.is_empty());
        assert_eq!(native_status(&harness, id), OrderStatus::Submitted);
        assert_eq!(native_balance(&harness), held);
        let fixtures: Value =
            serde_json::from_str(include_str!("../../test_data/rest_responses.json")).unwrap();
        let mut source = fixtures["order"]["order"].clone();
        let now = jiff::Timestamp::now().to_string();
        source["order_id"] = "native-1".into();
        source["client_order_id"] = id.as_str().into();
        source["ticker"] = order.instrument_id().symbol.as_str().into();
        source["book_side"] = "bid".into();
        source["outcome_side"] = "yes".into();
        source["fill_count_fp"] = "0.00".into();
        source["remaining_count_fp"] = "1.25".into();
        source["initial_count_fp"] = "1.25".into();
        source["yes_price_dollars"] = "0.600000".into();
        source["no_price_dollars"] = "0.400000".into();
        source["created_time"] = now.clone().into();
        source["last_update_time"] = now.into();
        for key in [
            "taker_fees_dollars",
            "maker_fees_dollars",
            "taker_fill_cost_dollars",
            "maker_fill_cost_dollars",
        ] {
            source[key] = "0.000000".into();
        }

        *peer.orders.lock().unwrap() = json!({"orders":[source],"cursor":""});

        let events = native_wait(&mut output, || {
            native_status(&harness, id) == OrderStatus::Accepted
                && harness
                    .exec_engine()
                    .borrow()
                    .get_client(&harness.client_id())
                    .unwrap()
                    .is_connected()
        })
        .await;

        assert_eq!(events.len(), 1);
        assert!(matches!(events[0], OrderEventAny::Accepted(_)));
        assert_eq!(
            harness
                .cache()
                .borrow()
                .order(&id)
                .unwrap()
                .venue_order_id(),
            Some(VenueOrderId::from("native-1"))
        );
        assert_eq!(native_balance(&harness), held);
        assert_eq!(held.total.as_decimal(), dec("1.0001"));
        assert_eq!(held.locked.as_decimal(), dec("0.750000"));
        assert_eq!(held.free.as_decimal(), dec("0.250100"));
        assert_eq!(peer.submissions.writes.lock().unwrap().len(), 1);
        native_disconnect(&harness).await;
    })
    .await
    .unwrap();
}

#[rstest]
#[case(TimeInForce::Ioc, "immediate_or_cancel", OrderStatus::Canceled)]
#[case(TimeInForce::Fok, "fill_or_kill", OrderStatus::Canceled)]
#[case(TimeInForce::Gtd, "good_till_canceled", OrderStatus::Accepted)]
#[tokio::test]
async fn native_limit_matrix_recovers_final_state_and_exact_wire(
    #[case] tif: TimeInForce,
    #[case] wire_tif: &str,
    #[case] status: OrderStatus,
    #[values(OrderSide::Buy, OrderSide::Sell)] side: OrderSide,
) {
    tokio::time::timeout(Duration::from_secs(18), async {
        let peer = Peer::with_timeout(None, 10).await;
        if tif != TimeInForce::Gtd {
            *peer.submissions.outcome.lock().unwrap() = "immediate".into();
        }

        let (harness, mut output, _data) = native_consumer(&peer).await;
        let mut builder = native_order_builder(&harness, "matrix-native", side);
        builder
            .time_in_force(tif)
            .post_only(tif == TimeInForce::Gtd);
        if tif == TimeInForce::Gtd {
            builder.expire_time(UnixNanos::from(4_102_444_800_000_000_000));
        }

        let order = builder.build();
        let id = order.client_order_id();
        native_submit(&harness, &order, None);
        peer.submissions.ack_gate.add_permits(1);

        let events = native_wait(&mut output, || {
            native_status(&harness, id) == status
                && harness
                    .exec_engine()
                    .borrow()
                    .get_client(&harness.client_id())
                    .unwrap()
                    .is_connected()
        })
        .await;

        let mut expected =
            serde_json::from_str::<Value>(include_str!("../../test_data/rest_requests.json"))
                .unwrap()["native_limit_matrix"]
                .clone();
        expected["ticker"] = serde_json::json!(order.instrument_id().symbol.as_str());
        expected["side"] = serde_json::json!(if side == OrderSide::Buy { "bid" } else { "ask" });
        expected["time_in_force"] = serde_json::json!(wire_tif);
        expected["post_only"] = serde_json::json!(tif == TimeInForce::Gtd);
        if tif == TimeInForce::Gtd {
            expected["expiration_time"] = 4_102_444_800_i64.into();
        }

        assert_eq!(*peer.submissions.writes.lock().unwrap(), vec![expected]);
        assert_eq!(
            events.len(),
            if status == OrderStatus::Canceled {
                3
            } else {
                2
            }
        );
        assert!(matches!(events[0], OrderEventAny::Submitted(_)));
        assert!(matches!(events[1], OrderEventAny::Accepted(_)));

        if status == OrderStatus::Canceled {
            assert!(matches!(events[2], OrderEventAny::Canceled(_)));
        }

        let locked = if status == OrderStatus::Canceled {
            Decimal::ZERO
        } else if side == OrderSide::Buy {
            dec("0.750000")
        } else {
            dec("0.500000")
        };

        assert_eq!(native_balance(&harness).total.as_decimal(), dec("1.0001"));
        assert_eq!(native_balance(&harness).locked.as_decimal(), locked);
        assert_eq!(
            native_balance(&harness).free.as_decimal(),
            dec("1.0001") - locked
        );
        assert_eq!(
            harness.cache().borrow().order(&id).unwrap().filled_qty(),
            Quantity::from("0.00")
        );
        native_disconnect(&harness).await;
    })
    .await
    .unwrap();
}

#[rstest]
#[case::flat_buy(
    None,
    OrderSide::Buy,
    "0.25",
    false,
    Some("VALIDATION_FAILED: Kalshi reduce-only side does not reduce the account net")
)]
#[case::flat_sell(
    None,
    OrderSide::Sell,
    "0.25",
    false,
    Some("VALIDATION_FAILED: Kalshi reduce-only side does not reduce the account net")
)]
#[case::wrong_side(
    Some(OrderSide::Buy),
    OrderSide::Buy,
    "0.25",
    false,
    Some("VALIDATION_FAILED: Kalshi reduce-only side does not reduce the account net")
)]
#[case::oversize(
    Some(OrderSide::Buy),
    OrderSide::Sell,
    "0.26",
    false,
    Some("VALIDATION_FAILED: Kalshi reduce-only quantity exceeds the unreserved account net")
)]
#[case::long(Some(OrderSide::Buy), OrderSide::Sell, "0.25", false, None)]
#[case::short(Some(OrderSide::Sell), OrderSide::Buy, "0.25", false, None)]
#[case::short_oversize(
    Some(OrderSide::Sell),
    OrderSide::Buy,
    "0.26",
    false,
    Some("VALIDATION_FAILED: Kalshi reduce-only quantity exceeds the unreserved account net")
)]
#[case::external(
    Some(OrderSide::Buy),
    OrderSide::Sell,
    "0.25",
    true,
    Some("VALIDATION_FAILED: Kalshi reduce-only quantity exceeds the unreserved account net")
)]
#[case::external_with_capacity(
    Some(OrderSide::Buy),
    OrderSide::Sell,
    "0.10",
    true,
    Some(concat!(
        "VALIDATION_FAILED: Kalshi reduce-only requires resolved external orders ",
        "on its reducing side"
    ))
)]
#[tokio::test]
async fn native_reduce_only_ioc_uses_account_net_across_strategies(
    #[case] opening: Option<OrderSide>,
    #[case] side: OrderSide,
    #[case] qty: &str,
    #[case] external_order: bool,
    #[case] reason: Option<&str>,
) {
    tokio::time::timeout(Duration::from_secs(18), async {
        let peer = Peer::with_timeout(None, 10).await;
        peer.market.lock().unwrap()["open_time"] = "2020-01-01T00:00:00Z".into();
        peer.market.lock().unwrap()["close_time"] = "2100-01-01T00:00:00Z".into();
        *peer.submissions.outcome.lock().unwrap() = "immediate".into();
        let instrument = bootstrap_instrument();
        let (harness, mut client, mut output, _data) =
            bootstrap_consumer(&peer, &instrument, false);

        if let Some(opening) = opening {
            let position_id = PositionId::from(format!("{}-OWNER-001", instrument.id));
            bootstrap_opening_position(&harness, &instrument, opening, position_id);
            let fixtures: Value =
                serde_json::from_str(include_str!("../../test_data/rest_responses.json")).unwrap();
            let mut position = fixtures["positions"]["market_positions"][0].clone();
            position["ticker"] = instrument.id.symbol.as_str().into();
            position["position_fp"] = if opening == OrderSide::Sell {
                "-0.25"
            } else {
                "0.25"
            }
            .into();

            *peer.positions.lock().unwrap() =
                json!({"market_positions":[position],"event_positions":[],"cursor":""});
        }

        if external_order {
            let fixtures: Value =
                serde_json::from_str(include_str!("../../test_data/rest_responses.json")).unwrap();
            let mut external = fixtures["order"]["order"].clone();
            external["order_id"] = "external-competing".into();
            external["client_order_id"] = "external-competing".into();
            external["ticker"] = instrument.id.symbol.as_str().into();
            external["book_side"] = "ask".into();
            external["outcome_side"] = "no".into();
            external["status"] = "resting".into();
            external["fill_count_fp"] = "0.00".into();
            external["remaining_count_fp"] = "0.10".into();
            external["initial_count_fp"] = "0.10".into();
            external["yes_price_dollars"] = "0.600000".into();
            external["no_price_dollars"] = "0.400000".into();
            external["expiration_time"] = Value::Null;
            *peer.orders.lock().unwrap() = json!({"orders":[external],"cursor":""});
        }

        client.start().unwrap();
        let queued = connect_consuming_accounts(&mut client, &mut output).await;
        assert!(queued.iter().all(|event| matches!(
            event,
            ExecutionEvent::Report(
                ExecutionReport::OrderWithFills(_, _) | ExecutionReport::Position(_)
            )
        )));
        assert_eq!(
            queued
                .iter()
                .filter(|event| matches!(
                    event,
                    ExecutionEvent::Report(ExecutionReport::OrderWithFills(_, _))
                ))
                .count(),
            usize::from(external_order) * 2
        );
        replay_bootstrap(&queued);
        harness.register_client(Box::new(client)).unwrap();

        let order = native_order_builder(&harness, "reduce-native", side)
            .strategy_id("OWNER-001".into())
            .quantity(Quantity::from(qty))
            .time_in_force(TimeInForce::Ioc)
            .reduce_only(true)
            .build();
        let id = order.client_order_id();
        native_submit(&harness, &order, None);
        peer.submissions.ack_gate.add_permits(1);

        let expected = if reason.is_none() {
            OrderStatus::Canceled
        } else {
            OrderStatus::Denied
        };

        let events = native_wait(&mut output, || {
            native_status(&harness, id) == expected
                && harness
                    .exec_engine()
                    .borrow()
                    .get_client(&harness.client_id())
                    .unwrap()
                    .is_connected()
        })
        .await;

        if let Some(reason) = reason {
            assert_eq!(events.len(), 1);

            let OrderEventAny::Denied(denied) = &events[0] else {
                panic!("expected Denied")
            };

            assert_eq!(denied.reason.as_str(), reason);
            assert_eq!(peer.submissions.writes.lock().unwrap().len(), 0);
        } else {
            assert_eq!(events.len(), 3);
            assert!(matches!(events[0], OrderEventAny::Submitted(_)));
            assert!(matches!(events[1], OrderEventAny::Accepted(_)));
            assert!(matches!(events[2], OrderEventAny::Canceled(_)));

            let mut expected =
                serde_json::from_str::<Value>(include_str!("../../test_data/rest_requests.json"))
                    .unwrap()["native_reduce"]
                    .clone();
            expected["ticker"] = serde_json::json!(instrument.id.symbol.as_str());
            expected["side"] =
                serde_json::json!(if side == OrderSide::Buy { "bid" } else { "ask" });

            assert_eq!(*peer.submissions.writes.lock().unwrap(), vec![expected]);
        }

        assert_eq!(native_balance(&harness).total.as_decimal(), dec("1.0001"));
        assert_eq!(
            native_balance(&harness).locked.as_decimal(),
            if external_order {
                dec("0.040000")
            } else {
                Decimal::ZERO
            }
        );
        assert_eq!(
            native_balance(&harness).free.as_decimal(),
            if external_order {
                dec("0.960100")
            } else {
                dec("1.0001")
            }
        );
        native_disconnect(&harness).await;
    })
    .await
    .unwrap();
}

#[rstest]
#[case::unbound(false)]
#[case::explicit(true)]
#[tokio::test]
async fn native_reduce_only_accepts_scoped_external_netting_position(#[case] explicit: bool) {
    tokio::time::timeout(Duration::from_secs(18), async {
        let peer = Peer::with_timeout(None, 10).await;
        peer.market.lock().unwrap()["open_time"] = "2020-01-01T00:00:00Z".into();
        peer.market.lock().unwrap()["close_time"] = "2100-01-01T00:00:00Z".into();
        *peer.submissions.outcome.lock().unwrap() = "immediate".into();
        let instrument = bootstrap_instrument();
        let (harness, mut client, mut output, _data) =
            bootstrap_consumer(&peer, &instrument, false);
        let strategy_id = StrategyId::external();
        let position_id = external_netting_position_id(instrument.id, harness.account_id());
        bootstrap_strategy_position(
            &harness,
            &instrument,
            OrderSide::Buy,
            position_id,
            strategy_id,
        );
        let fixtures: Value =
            serde_json::from_str(include_str!("../../test_data/rest_responses.json")).unwrap();
        let mut position = fixtures["positions"]["market_positions"][0].clone();
        position["ticker"] = instrument.id.symbol.as_str().into();
        position["position_fp"] = "0.25".into();
        *peer.positions.lock().unwrap() =
            json!({"market_positions":[position],"event_positions":[],"cursor":""});

        client.start().unwrap();
        replay_bootstrap(&connect_consuming_accounts(&mut client, &mut output).await);
        harness.register_client(Box::new(client)).unwrap();
        peer.submissions.ack_gate.add_permits(1);

        let order = native_order_builder(&harness, "reduce-external-scoped", OrderSide::Sell)
            .strategy_id(strategy_id)
            .quantity(Quantity::from("0.10"))
            .time_in_force(TimeInForce::Ioc)
            .reduce_only(true)
            .build();
        let cmd = SubmitOrder::from_order(
            &order,
            harness.trader_id(),
            Some(harness.client_id()),
            explicit.then_some(position_id),
            UUID4::new(),
            UnixNanos::default(),
        );
        harness
            .exec_engine()
            .borrow_mut()
            .execute(TradingCommand::SubmitOrder(cmd));
        let id = order.client_order_id();
        native_wait(&mut output, || native_status(&harness, id).is_closed()).await;
        assert_eq!(native_status(&harness, id), OrderStatus::Canceled);

        {
            let writes = peer.submissions.writes.lock().unwrap();

            let [request] = writes.as_slice() else {
                panic!("Expected one Kalshi submission");
            };

            assert_eq!(request["client_order_id"], id.as_str());
            assert_eq!(request["side"], "ask");
            assert_eq!(request["count"], "0.1");
            assert_eq!(request["reduce_only"], true);
        }

        native_disconnect(&harness).await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn native_reduce_only_requires_recovery_readiness() {
    tokio::time::timeout(Duration::from_secs(18), async {
        let peer = Peer::with_timeout(None, 10).await;
        let instrument = bootstrap_instrument();
        let (harness, mut client, mut output, _data) =
            bootstrap_consumer(&peer, &instrument, false);
        let position_id = PositionId::from(format!("{}-OWNER-001", instrument.id));
        bootstrap_opening_position(&harness, &instrument, OrderSide::Buy, position_id);
        let fixtures: Value =
            serde_json::from_str(include_str!("../../test_data/rest_responses.json")).unwrap();
        let mut position = fixtures["positions"]["market_positions"][0].clone();
        position["ticker"] = instrument.id.symbol.as_str().into();
        position["position_fp"] = "0.25".into();
        *peer.positions.lock().unwrap() =
            json!({"market_positions":[position],"event_positions":[],"cursor":""});

        client.start().unwrap();
        let queued = connect_consuming_accounts(&mut client, &mut output).await;
        replay_bootstrap(&queued);
        harness.register_client(Box::new(client)).unwrap();

        let connected = || {
            harness
                .exec_engine()
                .borrow()
                .get_client(&harness.client_id())
                .unwrap()
                .is_connected()
        };

        let started = peer.cutoff_read.notified();
        peer.cutoff_gate
            .forget_permits(peer.cutoff_gate.available_permits());
        let mut notification =
            serde_json::from_str::<Value>(include_str!("../../test_data/websocket_messages.json"))
                .unwrap()["position_native"]
                .clone();
        notification["msg"]["market_ticker"] = instrument.id.symbol.as_str().into();
        *peer.notification.lock().unwrap() = Some(notification);
        peer.notification_ready.notify_one();
        started.await;
        wait_until_async(|| async { !connected() }, Duration::from_secs(5)).await;

        let order = native_order_builder(&harness, "reduce-recovering", OrderSide::Sell)
            .strategy_id("OWNER-001".into())
            .quantity(Quantity::from("0.25"))
            .time_in_force(TimeInForce::Ioc)
            .reduce_only(true)
            .build();
        let error = native_try_submit(&harness, &order, None).unwrap_err();

        assert_eq!(
            error.to_string(),
            "Kalshi reduce-only waits for the target position notice"
        );
        assert!(peer.submissions.writes.lock().unwrap().is_empty());
        peer.cutoff_gate
            .add_permits(tokio::sync::Semaphore::MAX_PERMITS);
        native_disconnect(&harness).await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn native_reduce_only_stops_when_recovery_session_changes_before_dispatch() {
    tokio::time::timeout(Duration::from_secs(20), async {
        let peer = Peer::with_timeout(None, 10).await;
        let instrument = bootstrap_instrument();
        let (harness, mut client, mut output, _data) =
            bootstrap_consumer(&peer, &instrument, false);
        let position_id = PositionId::from(format!("{}-OWNER-001", instrument.id));
        bootstrap_opening_position(&harness, &instrument, OrderSide::Buy, position_id);
        let fixtures: Value =
            serde_json::from_str(include_str!("../../test_data/rest_responses.json")).unwrap();
        let mut position = fixtures["positions"]["market_positions"][0].clone();
        position["ticker"] = instrument.id.symbol.as_str().into();
        position["position_fp"] = "0.25".into();
        *peer.positions.lock().unwrap() =
            json!({"market_positions":[position],"event_positions":[],"cursor":""});

        client.start().unwrap();
        let queued = connect_consuming_accounts(&mut client, &mut output).await;
        replay_bootstrap(&queued);
        harness.register_client(Box::new(client)).unwrap();
        let discovery = native_hold_quota_discovery(&peer).await;
        native_wait(&mut output, || {
            harness
                .exec_engine()
                .borrow()
                .get_client(&harness.client_id())
                .unwrap()
                .is_connected()
        })
        .await;

        let order = native_order_builder(&harness, "reduce-session", OrderSide::Sell)
            .strategy_id("OWNER-001".into())
            .quantity(Quantity::from("0.25"))
            .time_in_force(TimeInForce::Ioc)
            .reduce_only(true)
            .build();
        let id = order.client_order_id();
        native_submit(&harness, &order, None);
        native_wait(&mut output, || {
            native_status(&harness, id) == OrderStatus::Submitted
        })
        .await;

        // A query restores the cache into a new recovery session
        let query = QueryOrder::new(
            harness.trader_id(),
            Some(harness.client_id()),
            order.strategy_id(),
            order.instrument_id(),
            id,
            None,
            UUID4::new(),
            UnixNanos::default(),
            None,
            None,
        );

        harness
            .exec_engine()
            .borrow()
            .get_client(&harness.client_id())
            .unwrap()
            .query_order(query)
            .unwrap();
        drop(discovery);

        let events = tokio::select! {
            () = peer.submissions.written.notified() => {
                panic!("reduce-only submission reached the venue after its session changed")
            }
            events = native_wait(&mut output, || {
                native_status(&harness, id) == OrderStatus::Rejected
            }) => events,
        };

        let OrderEventAny::Rejected(rejected) = events.last().unwrap() else {
            panic!("expected Rejected")
        };

        assert_eq!(rejected.reason.as_str(), "Order was not sent");
        assert!(peer.submissions.writes.lock().unwrap().is_empty());
        native_disconnect(&harness).await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn native_queued_submission_stops_when_connection_drops_before_dispatch() {
    tokio::time::timeout(Duration::from_secs(20), async {
        let peer = Peer::with_timeout(None, 10).await;
        let (harness, mut output, _data) = native_consumer(&peer).await;
        let discovery = native_hold_quota_discovery(&peer).await;
        let order = native_order(&harness, "queued-disconnect", OrderSide::Buy, false);
        let id = order.client_order_id();
        native_submit(&harness, &order, None);
        native_wait(&mut output, || {
            native_status(&harness, id) == OrderStatus::Submitted
        })
        .await;

        let connected = || {
            harness
                .exec_engine()
                .borrow()
                .get_client(&harness.client_id())
                .unwrap()
                .is_connected()
        };

        assert!(connected());
        *peer.notification.lock().unwrap() = Some(json!({"type":"disconnect"}));
        peer.notification_ready.notify_one();
        // Automatic reconnection is disabled, so the dropped transport stays inactive
        wait_until_async(|| async { !connected() }, Duration::from_secs(10)).await;
        drop(discovery);

        let events = tokio::select! {
            () = peer.submissions.written.notified() => {
                panic!("queued submission reached the venue after its connection dropped")
            }
            events = native_wait(&mut output, || {
                native_status(&harness, id) == OrderStatus::Rejected
            }) => events,
        };

        let OrderEventAny::Rejected(rejected) = events.last().unwrap() else {
            panic!("expected Rejected")
        };

        assert_eq!(rejected.reason.as_str(), "Order was not sent");
        assert!(peer.submissions.writes.lock().unwrap().is_empty());
        native_disconnect(&harness).await;
    })
    .await
    .unwrap();
}

// An independent historical cutoff read discovers the expired shared quota grant.
async fn native_hold_quota_discovery(peer: &Peer) -> tokio::sync::OwnedSemaphorePermit {
    let transport = KalshiDataClientConfig {
        api_key_id: peer.config.api_key_id.clone(),
        private_key: peer.config.private_key.clone(),
        base_url_http: peer.config.base_url_http.clone(),
        ..Default::default()
    };

    let http = KalshiHttpClient::new_authenticated(&transport).unwrap();
    peer.limits.lock().unwrap()["grants"][0]["expires_ts"] =
        (jiff::Timestamp::now().as_second() + 2).into();
    http.get_account_limits().await.unwrap();
    tokio::time::sleep(Duration::from_millis(2_500)).await;
    peer.limits.lock().unwrap()["grants"][0]["expires_ts"] = Value::Null;
    let _ = peer.limits_read.notified().now_or_never();
    let discovery = Arc::clone(&peer.limits_gate).acquire_owned().await.unwrap();
    let hit = peer.limits_read.notified();
    tokio::spawn(async move { http.get_historical_cutoff().await.unwrap() });
    hit.await;
    discovery
}

#[tokio::test]
async fn native_settlement_block_denies_submissions_and_cancels() {
    tokio::time::timeout(Duration::from_secs(20), async {
        let peer = Peer::with_timeout(None, 10).await;
        peer.submissions.ack_gate.add_permits(1);
        let (harness, mut output, _data) = native_consumer(&peer).await;
        let resting = native_order(&harness, "settled-resting", OrderSide::Buy, false);
        native_submit(&harness, &resting, None);
        native_wait(&mut output, || {
            native_status(&harness, resting.client_order_id()) == OrderStatus::Accepted
        })
        .await;

        let connected = || {
            harness
                .exec_engine()
                .borrow()
                .get_client(&harness.client_id())
                .unwrap()
                .is_connected()
        };

        harness
            .cache()
            .borrow_mut()
            .add_instrument_close(InstrumentClose::new(
                bootstrap_instrument().id,
                Price::from("1.000000"),
                InstrumentCloseType::ContractExpired,
                UnixNanos::from(1),
                UnixNanos::from(1),
            ))
            .unwrap();
        // The owner account subscription seals the cached close. A readiness poll
        // must not. Design:99, Design:57, root 6.
        let observed = {
            let cache = harness.cache().borrow();
            cache
                .account(&harness.account_id())
                .and_then(|account| account.last_event())
                .expect("bootstrap account")
        };
        msgbus::publish_account_state(
            format!("events.account.{}", harness.account_id()).into(),
            &observed,
        );
        // A later fill is unapplied evidence after settlement
        native_fill(&peer, "0.25", false);

        // Register before the refresh so a cutoff notification is not lost.
        // The post-accept refresh may already have finished. This query is the
        // covering read. Design:100, root 7.
        let first_cutoff = peer.cutoff_read.notified();
        tokio::pin!(first_cutoff);
        tokio::select! {
            biased;
            _ = &mut first_cutoff => {}
            _ = async {
                tokio::task::yield_now().await;
                let command = QueryAccount::new(
                    harness.trader_id(),
                    Some(harness.client_id()),
                    harness.account_id(),
                    UUID4::new(),
                    UnixNanos::default(),
                    None,
                    None,
                );
                harness
                    .exec_engine()
                    .borrow()
                    .get_client(&harness.client_id())
                    .unwrap()
                    .query_account(command)
                    .unwrap();
                std::future::pending::<()>().await
            } => {}
        }
        // The blocking pass ends, then the next pass starts.
        peer.cutoff_read.notified().await;
        wait_until_async(|| async { !connected() }, Duration::from_secs(5)).await;

        let order = native_order(&harness, "settled-submit", OrderSide::Buy, false);
        native_submit(&harness, &order, None);

        let events = native_wait(&mut output, || {
            matches!(
                native_status(&harness, order.client_order_id()),
                OrderStatus::Denied | OrderStatus::Rejected
            )
        })
        .await;

        let cached = harness
            .cache()
            .borrow()
            .order(&resting.client_order_id())
            .unwrap()
            .clone();
        native_cancel(&harness, &cached);

        let cancel_denied = loop {
            let event = output.recv().await.unwrap();
            if let ExecutionEvent::Order(OrderEventAny::CancelDenied(denied)) = &event {
                break *denied;
            }

            AsyncRunner::handle_exec_event(event);
        };

        let OrderEventAny::Denied(denied) = events.last().unwrap() else {
            panic!("expected Denied")
        };

        assert!(!connected());
        assert_eq!(
            denied.reason.as_str(),
            "VALIDATION_FAILED: Kalshi submission is blocked by settlement authority"
        );
        assert_eq!(cancel_denied.client_order_id, resting.client_order_id());
        assert_eq!(
            cancel_denied.reason.as_str(),
            "VALIDATION_FAILED: Kalshi change is blocked by settlement authority"
        );
        assert_eq!(peer.submissions.writes.lock().unwrap().len(), 1);
        assert!(peer.changes.writes.lock().unwrap().is_empty());
        native_disconnect(&harness).await;
    })
    .await
    .unwrap();
}

#[rstest]
#[case::long(OrderSide::Buy, "0.25", "1.1500")]
#[case::short(OrderSide::Sell, "-0.25", "1.1000")]
#[tokio::test]
async fn native_reduce_only_fills_keep_canonical_account_net(
    #[case] opening: OrderSide,
    #[case] net: &str,
    #[case] cash: &str,
    #[values(false, true)] cross_strategy: bool,
) {
    tokio::time::timeout(Duration::from_secs(25), async {
        let peer = Peer::with_timeout(None, 10).await;
        peer.market.lock().unwrap()["open_time"] = "2020-01-01T00:00:00Z".into();
        peer.market.lock().unwrap()["close_time"] = "2100-01-01T00:00:00Z".into();
        let instrument = bootstrap_instrument();
        let (harness, mut client, mut output, _data) =
            bootstrap_consumer(&peer, &instrument, false);
        let position_id = PositionId::from(format!("{}-OWNER-001", instrument.id));
        bootstrap_opening_position(&harness, &instrument, opening, position_id);
        let fixtures: Value =
            serde_json::from_str(include_str!("../../test_data/rest_responses.json")).unwrap();
        let mut position = fixtures["positions"]["market_positions"][0].clone();
        position["ticker"] = instrument.id.symbol.as_str().into();
        position["position_fp"] = net.into();
        let snapshot_positions = json!({
            "market_positions":[position],
            "event_positions":[],
            "cursor":"",
        });
        *peer.positions.lock().unwrap() = snapshot_positions;
        client.start().unwrap();
        let queued = connect_consuming_accounts(&mut client, &mut output).await;
        replay_bootstrap(&queued);
        harness.register_client(Box::new(client)).unwrap();

        let side = if opening == OrderSide::Buy {
            OrderSide::Sell
        } else {
            OrderSide::Buy
        };

        let order = native_order_builder(&harness, "canonical-reduction", side)
            .strategy_id(if cross_strategy {
                "OTHER-002".into()
            } else {
                "OWNER-001".into()
            })
            .quantity(Quantity::from("0.25"))
            .time_in_force(TimeInForce::Ioc)
            .reduce_only(true)
            .build();

        native_submit(&harness, &order, None);

        if cross_strategy {
            let events = native_wait(&mut output, || {
                native_status(&harness, order.client_order_id()) == OrderStatus::Denied
            })
            .await;

            assert_eq!(events.len(), 1);

            let OrderEventAny::Denied(denied) = &events[0] else {
                panic!("expected Denied")
            };

            assert_eq!(
                denied.reason.as_str(),
                "VALIDATION_FAILED: Kalshi reduce-only requires a strategy-owned canonical position"
            );
            assert_eq!(peer.submissions.writes.lock().unwrap().len(), 0);
            let canonical = harness
                .cache()
                .borrow()
                .positions_open_refs(
                    None,
                    Some(&instrument.id),
                    None,
                    Some(&harness.account_id()),
                    None,
                )
                .iter()
                .map(|position| position.signed_decimal_qty())
                .sum::<Decimal>();
            assert_eq!(canonical, dec(net));
            assert_eq!(native_balance(&harness).total.as_decimal(), dec("1.0001"));
            assert_eq!(native_balance(&harness).locked.as_decimal(), Decimal::ZERO);
            native_disconnect(&harness).await;
            return;
        }

        peer.submissions.written.notified().await;
        let competing = native_order_builder(&harness, "canonical-competing", opening)
            .strategy_id("OWNER-001".into())
            .quantity(Quantity::from("0.10"))
            .time_in_force(TimeInForce::Gtc)
            .build();
        native_submit(&harness, &competing, None);
        let competing_events = native_wait(&mut output, || {
            native_status(&harness, competing.client_order_id()) == OrderStatus::Denied
        })
        .await;

        let competing_denial = competing_events
            .iter()
            .find_map(|event| {
                if let OrderEventAny::Denied(denied) = event {
                    Some(denied)
                } else {
                    None
                }
            })
            .unwrap();

        assert_eq!(
            competing_denial.reason.as_str(),
            concat!(
                "VALIDATION_FAILED: Kalshi reduce-only requires ",
                "exclusive strategy-instrument order flow",
            )
        );
        assert_eq!(peer.submissions.writes.lock().unwrap().len(), 1);
        let mut source = peer.orders.lock().unwrap()["orders"][0].clone();
        let now = jiff::Timestamp::now().to_string();
        source["status"] = "executed".into();
        source["fill_count_fp"] = "0.25".into();
        source["remaining_count_fp"] = "0.00".into();
        source["last_update_time"] = now.clone().into();
        source["taker_fees_dollars"] = "0.000100".into();
        let mut fill = fixtures["fills"]["fills"][0].clone();
        fill["order_id"] = source["order_id"].clone();
        fill["ticker"] = source["ticker"].clone();
        fill["market_ticker"] = source["ticker"].clone();
        fill["book_side"] = source["book_side"].clone();
        fill["outcome_side"] = source["outcome_side"].clone();
        fill["count_fp"] = "0.25".into();
        fill["yes_price_dollars"] = "0.600000".into();
        fill["no_price_dollars"] = "0.400000".into();
        fill["fee_cost"] = "0.000100".into();
        fill["created_time"] = now.clone().into();
        let mut position = fixtures["positions"]["market_positions"][0].clone();
        position["ticker"] = source["ticker"].clone();
        position["position_fp"] = "0.00".into();
        position["last_updated_ts"] = now.into();
        let snapshot_orders = json!({
            "orders":[source],
            "cursor":"",
        });
        *peer.orders.lock().unwrap() = snapshot_orders;
        let snapshot_fills = json!({
            "fills":[fill],
            "cursor":"",
        });
        *peer.fills.lock().unwrap() = snapshot_fills;
        let snapshot_positions = json!({
            "market_positions":[position],
            "event_positions":[],
            "cursor":"",
        });
        *peer.positions.lock().unwrap() = snapshot_positions;
        peer.balance.lock().unwrap()["balance_dollars"] = cash.into();

        let events = native_wait(&mut output, || {
            native_status(&harness, order.client_order_id()) == OrderStatus::Filled
                && harness
                    .exec_engine()
                    .borrow()
                    .get_client(&harness.client_id())
                    .unwrap()
                    .is_connected()
        })
        .await;

        let canonical = harness
            .cache()
            .borrow()
            .positions_open_refs(
                None,
                Some(&instrument.id),
                None,
                Some(&harness.account_id()),
                None,
            )
            .iter()
            .map(|position| position.signed_decimal_qty())
            .sum::<Decimal>();
        assert_eq!(
            events
                .iter()
                .filter(|event| matches!(event, OrderEventAny::Filled(_)))
                .count(),
            1
        );
        let unsettled = if opening == OrderSide::Buy {
            "0.1001"
        } else {
            "0.1501"
        };
        let balance = native_balance(&harness);
        assert_eq!(balance.total.as_decimal(), dec("1.0001"));
        assert_eq!(balance.locked.as_decimal(), dec(unsettled));
        assert_eq!(balance.free.as_decimal(), dec("1.0001") - dec(unsettled));
        assert_eq!(
            canonical,
            Decimal::ZERO,
            "canonical account net differs from flat venue net"
        );
        assert_eq!(peer.submissions.writes.lock().unwrap().len(), 1);
        peer.submissions.ack_gate.add_permits(2);
        *peer.submissions.outcome.lock().unwrap() = "immediate".into();
        let next = native_order_builder(&harness, "canonical-after", opening)
            .strategy_id("OWNER-001".into())
            .quantity(Quantity::from("0.01"))
            .time_in_force(TimeInForce::Ioc)
            .build();
        native_submit(&harness, &next, None);
        native_wait(&mut output, || {
            native_status(&harness, next.client_order_id()) == OrderStatus::Canceled
                && harness
                    .exec_engine()
                    .borrow()
                    .get_client(&harness.client_id())
                    .unwrap()
                    .is_connected()
        })
        .await;

        assert_eq!(peer.submissions.writes.lock().unwrap().len(), 2);
        let unsettled = if opening == OrderSide::Buy {
            "0.1001"
        } else {
            "0.1501"
        };
        let balance = native_balance(&harness);
        assert_eq!(balance.total.as_decimal(), dec("1.0001"));
        assert_eq!(balance.locked.as_decimal(), dec(unsettled));
        assert_eq!(balance.free.as_decimal(), dec("1.0001") - dec(unsettled));
        native_disconnect(&harness).await;
    })
    .await
    .unwrap();
}

struct MutationPeer {
    writes: Mutex<Vec<(String, String)>>,
    mode: Mutex<String>,
    written: tokio::sync::Notify,
    ack_gate: Arc<tokio::sync::Semaphore>,
    response_status: Mutex<Option<tokio::sync::oneshot::Sender<u16>>>,
}

impl MutationPeer {
    async fn respond(
        &self,
        mut stream: tokio::net::TcpStream,
        headers: &str,
        orders: &Mutex<Value>,
    ) {
        let target = headers.lines().next().unwrap().to_owned();

        let length = headers
            .lines()
            .find_map(|line| {
                line.to_ascii_lowercase()
                    .strip_prefix("content-length:")
                    .map(|length| length.trim().parse::<usize>().unwrap())
            })
            .unwrap_or(0);

        let mut bytes = vec![0; length];
        stream.read_exact(&mut bytes).await.unwrap();
        let body = String::from_utf8(bytes).unwrap();
        self.writes
            .lock()
            .unwrap()
            .push((target.clone(), body.clone()));

        let request: Value = if body.is_empty() {
            Value::Null
        } else {
            serde_json::from_str(&body).unwrap()
        };

        let mode = self.mode.lock().unwrap().clone();
        let now;
        let mut ack;
        {
            let mut rows = orders.lock().unwrap();
            let venue_id = target
                .split("/orders/")
                .nth(1)
                .unwrap()
                .split(['/', '?', ' '])
                .next()
                .unwrap();
            let source = rows["orders"]
                .as_array_mut()
                .unwrap()
                .iter_mut()
                .find(|row| row["order_id"] == venue_id)
                .unwrap();
            now = Self::timestamp(source, &mode);
            ack = json!({"order_id": source["order_id"], "client_order_id": source["client_order_id"], "ts_ms":now.as_millisecond()});
            ack["remaining_count"] = source["remaining_count_fp"].clone();
            ack["reduced_by"] = source["remaining_count_fp"].clone();

            if matches!(
                mode.as_str(),
                "success"
                    | "lost"
                    | "late-reject"
                    | "partial"
                    | "future"
                    | "partial-ahead"
                    | "partial-behind"
            ) {
                if target.contains("/amend?") {
                    let price = request["price"]
                        .as_str()
                        .unwrap()
                        .parse::<Decimal>()
                        .unwrap();
                    source["yes_price_dollars"] = request["price"].clone();
                    source["no_price_dollars"] = (Decimal::ONE - price).to_string().into();
                    let total = request["count"]
                        .as_str()
                        .unwrap()
                        .parse::<Decimal>()
                        .unwrap();
                    let filled = source["fill_count_fp"]
                        .as_str()
                        .unwrap()
                        .parse::<Decimal>()
                        .unwrap();
                    source["remaining_count_fp"] =
                        (total - filled).max(Decimal::ZERO).to_string().into();
                } else if target.contains("/decrease?") {
                    let remaining = source["remaining_count_fp"]
                        .as_str()
                        .unwrap()
                        .parse::<Decimal>()
                        .unwrap();

                    let reduce_by = if mode.starts_with("partial") {
                        dec("0.25")
                    } else {
                        request["reduce_by"]
                            .as_str()
                            .unwrap()
                            .parse::<Decimal>()
                            .unwrap()
                    };

                    source["remaining_count_fp"] = (remaining - reduce_by)
                        .max(Decimal::ZERO)
                        .to_string()
                        .into();

                    if source["remaining_count_fp"]
                        .as_str()
                        .unwrap()
                        .parse::<Decimal>()
                        .unwrap()
                        .is_zero()
                    {
                        source["status"] = "canceled".into();
                    }
                } else {
                    source["remaining_count_fp"] = "0.00".into();
                    source["status"] = "canceled".into();
                }

                source["last_update_time"] = now.to_string().into();
                ack["remaining_count"] = source["remaining_count_fp"].clone();
            }
        }

        self.written.notify_one();

        let fixtures: Value =
            serde_json::from_str(include_str!("../../test_data/rest_responses.json")).unwrap();

        let (status, body) = match mode.as_str() {
            "unknown" | "lost" => (503, fixtures["reject_temporary"].to_string()),
            "cancel-bucket" => (429, r#"{"code":"too_many_requests"}"#.into()),
            "quota-empty" | "quota-stalled" | "quota-truncated" => (429, String::new()),
            "quota-malformed" => (429, "{".into()),
            "quota-unfamiliar" => (429, r#"{"error":"unknown"}"#.into()),
            "quota-invalid-compression" => (429, "invalid gzip".into()),
            "not-found" => (404, fixtures["reject_missing_order"].to_string()),
            "reject" | "late-reject" => (400, fixtures["reject_parameters"].to_string()),
            "malformed" => (200, "{".into()),
            "identity" => {
                ack["order_id"] = "other-order".into();
                (200, ack.to_string())
            }
            "future" => {
                ack["ts_ms"] = (now.as_millisecond() + 86_400_000).into();
                (200, ack.to_string())
            }
            "stale" => {
                ack["ts_ms"] = 1.into();
                (200, ack.to_string())
            }
            _ => (200, ack.to_string()),
        };

        let gate = Arc::clone(&self.ack_gate);
        let response_status = self.response_status.lock().unwrap().take();

        tokio::spawn(async move {
            let permit = gate.acquire().await.unwrap();
            permit.forget();

            if mode == "cancel-timeout" {
                // The client closes the unanswered request when its HTTP deadline expires
                assert_eq!(stream.read(&mut [0]).await.unwrap(), 0);
            }

            if matches!(mode.as_str(), "cancel-timeout" | "cancel-connection-loss") {
                drop(stream);
                return;
            }

            let length = if matches!(mode.as_str(), "quota-stalled" | "quota-truncated") {
                64
            } else {
                body.len()
            };
            let encoding = if mode == "quota-invalid-compression" {
                "Content-Encoding: gzip\r\n"
            } else {
                ""
            };
            let response = format!(
                "HTTP/1.1 {status} Response\r\nContent-Length: {length}\r\n{encoding}Connection: close\r\n\r\n{body}",
            );

            if stream.write_all(response.as_bytes()).await.is_ok()
                && let Some(response_status) = response_status
            {
                let _ = response_status.send(status);
            }

            if mode == "quota-stalled" {
                // Keep the advertised body incomplete until the client closes the exchange
                assert_eq!(stream.read(&mut [0]).await.unwrap(), 0);
            }
        });
    }

    fn timestamp(source: &Value, mode: &str) -> jiff::Timestamp {
        let now = jiff::Timestamp::now();

        match mode {
            "partial-ahead" => {
                jiff::Timestamp::from_millisecond(now.as_millisecond() + 60_000).unwrap()
            }
            "partial-behind" => {
                let previous: jiff::Timestamp = source["last_update_time"]
                    .as_str()
                    .unwrap()
                    .parse()
                    .unwrap();
                jiff::Timestamp::from_millisecond(previous.as_millisecond() + 1).unwrap()
            }
            _ => now,
        }
    }
}

fn native_modify(
    harness: &ExecutionHarness,
    order: &OrderAny,
    quantity: Option<Quantity>,
    price: Option<Price>,
) -> UUID4 {
    let command_id = UUID4::new();

    let cmd = ModifyOrder::new(
        order.trader_id(),
        Some(harness.client_id()),
        order.strategy_id(),
        order.instrument_id(),
        order.client_order_id(),
        order.venue_order_id(),
        quantity,
        price,
        None,
        command_id,
        UnixNanos::default(),
        None,
        None,
    );

    harness
        .exec_engine()
        .borrow()
        .get_client(&harness.client_id())
        .unwrap()
        .modify_order(cmd)
        .unwrap();
    command_id
}

fn native_cancel(harness: &ExecutionHarness, order: &OrderAny) -> UUID4 {
    let command_id = UUID4::new();

    let cmd = CancelOrder::new(
        order.trader_id(),
        Some(harness.client_id()),
        order.strategy_id(),
        order.instrument_id(),
        order.client_order_id(),
        order.venue_order_id(),
        command_id,
        UnixNanos::default(),
        None,
        None,
    );

    harness
        .exec_engine()
        .borrow()
        .get_client(&harness.client_id())
        .unwrap()
        .cancel_order(cmd)
        .unwrap();
    command_id
}

#[rstest]
#[tokio::test]
async fn native_closed_order_changes_are_denied_before_dispatch(
    #[values(false, true)] modify: bool,
) {
    tokio::time::timeout(Duration::from_secs(18), async {
        let peer = Peer::with_timeout(None, 10).await;
        peer.submissions.ack_gate.add_permits(1);
        peer.changes.ack_gate.add_permits(1);
        let (harness, mut output, _data) = native_consumer(&peer).await;
        let order = native_order(&harness, "closed-change", OrderSide::Buy, false);
        let id = order.client_order_id();
        native_submit(&harness, &order, None);
        native_wait(&mut output, || {
            native_status(&harness, id) == OrderStatus::Accepted
                && harness
                    .exec_engine()
                    .borrow()
                    .get_client(&harness.client_id())
                    .unwrap()
                    .is_connected()
        })
        .await;

        let accepted = harness.cache().borrow().order(&id).unwrap().clone();
        native_cancel(&harness, &accepted);
        native_wait(&mut output, || {
            native_status(&harness, id) == OrderStatus::Canceled
                && harness
                    .exec_engine()
                    .borrow()
                    .get_client(&harness.client_id())
                    .unwrap()
                    .is_connected()
        })
        .await;

        let closed = harness.cache().borrow().order(&id).unwrap().clone();
        let balance = native_balance(&harness);
        let command_id = if modify {
            native_modify(&harness, &closed, None, Some(Price::from("0.500000")))
        } else {
            native_cancel(&harness, &closed)
        };

        let events = tokio::time::timeout(
            Duration::from_secs(10),
            native_wait(&mut output, || {
                match harness.cache().borrow().order(&id).unwrap().last_event() {
                    OrderEventAny::CancelDenied(event) => event.causation_id == Some(command_id),
                    OrderEventAny::ModifyDenied(event) => event.causation_id == Some(command_id),
                    _ => false,
                }
            }),
        )
        .await
        .expect("closed-order command must emit its denial");

        assert_eq!(events.len(), 1);
        let event = &events[0];
        assert!(matches!(
            (modify, event),
            (true, OrderEventAny::ModifyDenied(_)) | (false, OrderEventAny::CancelDenied(_))
        ));
        assert_eq!(event.trader_id(), closed.trader_id());
        assert_eq!(event.strategy_id(), closed.strategy_id());
        assert_eq!(event.instrument_id(), closed.instrument_id());
        assert_eq!(event.client_order_id(), id);
        assert_eq!(event.venue_order_id(), closed.venue_order_id());
        assert_eq!(event.account_id(), closed.account_id());

        let causation_id = match event {
            OrderEventAny::CancelDenied(event) => event.causation_id,
            OrderEventAny::ModifyDenied(event) => event.causation_id,
            _ => unreachable!(),
        };

        assert_eq!(causation_id, Some(command_id));
        assert_eq!(event.ts_event(), closed.ts_last());
        assert_eq!(
            event.message().unwrap().as_str(),
            "VALIDATION_FAILED: Kalshi order is already closed"
        );
        let cached = harness.cache().borrow().order(&id).unwrap().clone();
        assert_eq!(cached.status(), OrderStatus::Canceled);
        assert_eq!(cached.quantity(), closed.quantity());
        assert_eq!(cached.price(), closed.price());
        assert_eq!(cached.filled_qty(), closed.filled_qty());
        assert_eq!(cached.leaves_qty(), closed.leaves_qty());
        assert_eq!(cached.venue_order_id(), closed.venue_order_id());
        assert!(!cached.has_pending_cancel_command());
        assert!(!cached.has_pending_update_command());
        assert_eq!(native_balance(&harness), balance);
        assert_eq!(peer.submissions.writes.lock().unwrap().len(), 1);
        assert_eq!(peer.changes.writes.lock().unwrap().len(), 1);
        native_disconnect(&harness).await;
    })
    .await
    .unwrap();
}

#[rstest]
#[case::buy_first([("stop-buy", OrderSide::Buy), ("stop-sell", OrderSide::Sell)])]
#[case::sell_first([("stop-sell", OrderSide::Sell), ("stop-buy", OrderSide::Buy)])]
#[tokio::test]
async fn native_individual_cancels_drain_both_orders_across_readiness_invalidation(
    #[case] submissions: [(&str, OrderSide); 2],
) {
    tokio::time::timeout(Duration::from_secs(25), async {
        let peer = Peer::with_timeout(None, 10).await;
        peer.balance.lock().unwrap()["balance_dollars"] = "3.0001".into();
        peer.submissions.ack_gate.add_permits(2);
        let (harness, mut output, _data) = native_consumer(&peer).await;
        let mut orders = Vec::new();

        let connected = || {
            harness
                .exec_engine()
                .borrow()
                .get_client(&harness.client_id())
                .unwrap()
                .is_connected()
        };

        for (name, side) in submissions {
            let order = native_order(&harness, name, side, false);
            let id = order.client_order_id();
            native_submit(&harness, &order, None);
            native_wait(&mut output, || {
                native_status(&harness, id) == OrderStatus::Accepted && connected()
            })
            .await;

            orders.push(harness.cache().borrow().order(&id).unwrap().clone());
        }

        let recovery = peer.cutoff_read.notified();
        peer.cutoff_gate
            .forget_permits(peer.cutoff_gate.available_permits());
        recovery.await;
        assert!(native_wait(&mut output, connected).await.is_empty());

        let first_write = peer.changes.written.notified();
        native_cancel(&harness, &orders[0]);
        first_write.await;
        assert!(!connected());

        let second_write = peer.changes.written.notified();
        native_cancel(&harness, &orders[1]);
        second_write.await;

        {
            let writes = peer.changes.writes.lock().unwrap();
            assert_eq!(writes.len(), orders.len());

            for (wire, order) in writes.iter().zip(&orders) {
                assert_change_wire(wire, "cancel", order, 0);
            }
        }

        peer.changes.ack_gate.add_permits(2);
        peer.cutoff_gate
            .add_permits(tokio::sync::Semaphore::MAX_PERMITS);

        let events = native_wait(&mut output, || {
            for order in &orders {
                let cached = harness
                    .cache()
                    .borrow()
                    .order(&order.client_order_id())
                    .unwrap()
                    .clone();
                assert!(
                    !matches!(cached.last_event(), OrderEventAny::CancelDenied(_)),
                    "{cached:?}"
                );
            }

            orders.iter().all(|order| {
                native_status(&harness, order.client_order_id()) == OrderStatus::Canceled
            }) && connected()
        })
        .await;

        assert_eq!(peer.changes.writes.lock().unwrap().len(), 2);
        assert_eq!(events.len(), 2);

        for order in &orders {
            let id = order.client_order_id();
            assert_eq!(
                events
                    .iter()
                    .filter(|event| matches!(event, OrderEventAny::Canceled(event) if event.client_order_id == id))
                    .count(),
                1
            );
            let current = harness.cache().borrow().order(&id).unwrap().clone();
            assert_eq!(current.quantity(), order.quantity());
            assert_eq!(current.filled_qty(), Quantity::from("0.00"));
            assert_eq!(current.price(), order.price());
        }

        assert_eq!(native_balance(&harness).locked.as_decimal(), Decimal::ZERO);
        assert!(
            peer.orders.lock().unwrap()["orders"]
                .as_array()
                .unwrap()
                .iter()
                .all(|order| order["status"] == "canceled")
        );
        native_disconnect(&harness).await;
    })
    .await
    .unwrap();
}

#[rstest]
#[case::amend(OrderStatus::Accepted, false)]
#[case::cancel(OrderStatus::Canceled, false)]
#[case::cancel_after_fill(OrderStatus::Canceled, true)]
#[tokio::test]
async fn native_changes_dispatch_during_query_recovery(
    #[case] expected: OrderStatus,
    #[values(OrderSide::Buy, OrderSide::Sell)] side: OrderSide,
    #[case] partial_fill: bool,
) {
    let cancel = expected == OrderStatus::Canceled;

    tokio::time::timeout(Duration::from_secs(30), async {
        let peer = Peer::with_timeout(None, 10).await;
        peer.submissions.ack_gate.add_permits(1);
        peer.changes.ack_gate.add_permits(1);
        let (harness, mut output, _data) = native_consumer(&peer).await;
        let order = native_order(&harness, "queued-change", side, false);
        let id = order.client_order_id();

        let connected = || {
            harness
                .exec_engine()
                .borrow()
                .get_client(&harness.client_id())
                .unwrap()
                .is_connected()
        };

        native_submit(&harness, &order, None);
        native_wait(&mut output, || {
            native_status(&harness, id) == OrderStatus::Accepted && connected()
        })
        .await;

        let cached = harness.cache().borrow().order(&id).unwrap().clone();

        let query = QueryOrder::new(
            harness.trader_id(),
            Some(harness.client_id()),
            cached.strategy_id(),
            cached.instrument_id(),
            id,
            cached.venue_order_id(),
            UUID4::new(),
            UnixNanos::default(),
            None,
            None,
        );

        harness
            .exec_engine()
            .borrow()
            .get_client(&harness.client_id())
            .unwrap()
            .query_order(query)
            .unwrap();
        assert!(!connected());

        let written = peer.changes.written.notified();

        if cancel {
            native_cancel(&harness, &cached);
        } else {
            native_modify(&harness, &cached, None, Some(Price::from("0.500000")));
        }

        if partial_fill {
            native_fill(&peer, "0.25", false);
        }

        // The change reaches the venue before recovery publishes the queried account session
        written.await;
        assert_eq!(peer.changes.writes.lock().unwrap().len(), 1);

        let events = native_wait(&mut output, || {
            let cache = harness.cache().borrow();
            let current = cache.order(&id).unwrap();
            let settled = if cancel {
                current.status() == OrderStatus::Canceled
            } else {
                current.price() == Some(Price::from("0.500000"))
            };

            settled
                && current.filled_qty()
                    == Quantity::from(if partial_fill { "0.25" } else { "0.00" })
        })
        .await;

        native_wait(&mut output, connected).await;

        let changes: Vec<_> = events
            .iter()
            .filter(|event| !matches!(event, OrderEventAny::Filled(_)))
            .collect();
        assert_eq!(changes.len(), 1);
        assert!(
            matches!(changes[0], OrderEventAny::Canceled(_) if cancel)
                || matches!(changes[0], OrderEventAny::Updated(_) if !cancel)
        );
        assert_eq!(
            events
                .iter()
                .filter(|event| matches!(event, OrderEventAny::Filled(_)))
                .count(),
            usize::from(partial_fill)
        );
        assert_eq!(native_status(&harness, id), expected);
        assert_eq!(peer.changes.writes.lock().unwrap().len(), 1);
        native_disconnect(&harness).await;
    })
    .await
    .unwrap();
}

#[rstest]
#[case::price("price", "1.25", "0.500000", false)]
#[case::increase("increase", "1.50", "0.600000", false)]
#[case::decrease("decrease", "0.50", "0.600000", false)]
#[case::zero("zero", "0.00", "0.600000", true)]
#[case::cancel("cancel", "1.25", "0.600000", true)]
#[tokio::test]
async fn native_change_wire_and_final_state(
    #[case] mode: &str,
    #[case] qty: &str,
    #[case] price: &str,
    #[case] canceled: bool,
    #[values(OrderSide::Buy, OrderSide::Sell)] side: OrderSide,
    #[values(0, 7)] subaccount: u32,
) {
    tokio::time::timeout(Duration::from_secs(18), async {
        let peer = Peer::with_scope(None, 10, subaccount).await;
        peer.submissions.ack_gate.add_permits(1);
        peer.changes.ack_gate.add_permits(1);

        let (harness, mut output, _data) = native_consumer(&peer).await;
        let order = native_order(&harness, "native-change", side, false);
        native_submit(&harness, &order, None);
        native_wait(&mut output, || {
            native_status(&harness, order.client_order_id()) == OrderStatus::Accepted
                && harness
                    .exec_engine()
                    .borrow()
                    .get_client(&harness.client_id())
                    .unwrap()
                    .is_connected()
        })
        .await;

        let cached = harness
            .cache()
            .borrow()
            .order(&order.client_order_id())
            .unwrap()
            .clone();

        if mode == "cancel" {
            native_cancel(&harness, &cached);
        } else {
            native_modify(
                &harness,
                &cached,
                if mode == "price" {
                    None
                } else {
                    Some(Quantity::from(qty))
                },
                if mode == "price" {
                    Some(Price::from(price))
                } else {
                    None
                },
            );
        }

        let events = native_wait(&mut output, || {
            let cache = harness.cache().borrow();
            let current = cache.order(&order.client_order_id()).unwrap();
            (if canceled {
                current.status() == OrderStatus::Canceled
            } else {
                current.quantity() == Quantity::from(qty)
                    && current.price() == Some(Price::from(price))
            }) && harness
                .exec_engine()
                .borrow()
                .get_client(&harness.client_id())
                .unwrap()
                .is_connected()
        })
        .await;

        let writes = peer.changes.writes.lock().unwrap().clone();
        assert_eq!(writes.len(), 1);

        assert_change_wire(&writes[0], mode, &cached, subaccount);
        assert_eq!(
            peer.submissions.writes.lock().unwrap()[0]["subaccount"],
            subaccount
        );
        assert_eq!(
            events
                .iter()
                .filter(|event| matches!(event, OrderEventAny::Canceled(_)))
                .count(),
            usize::from(canceled)
        );
        assert_eq!(
            events
                .iter()
                .filter(|event| matches!(event, OrderEventAny::Updated(_)))
                .count(),
            usize::from(!canceled)
        );
        assert!(events.iter().all(|event| !matches!(
            event,
            OrderEventAny::ModifyRejected(_)
                | OrderEventAny::CancelRejected(_)
                | OrderEventAny::Filled(_)
        )));
        let current = harness
            .cache()
            .borrow()
            .order(&order.client_order_id())
            .unwrap()
            .clone();
        assert_eq!(current.filled_qty(), Quantity::from("0.00"));
        assert_eq!(current.venue_order_id(), cached.venue_order_id());
        assert_eq!(current.price(), Some(Price::from(price)));
        assert_eq!(
            current.quantity(),
            if canceled {
                cached.quantity()
            } else {
                Quantity::from(qty)
            }
        );
        native_disconnect(&harness).await;
    })
    .await
    .unwrap();
}

fn assert_change_wire(wire: &(String, String), mode: &str, order: &OrderAny, subaccount: u32) {
    let side = order.order_side();
    if mode == "cancel" {
        let venue_order_id = order.venue_order_id().unwrap();
        assert_eq!(
            *wire,
            (
                format!(
                    "DELETE /portfolio/events/orders/{venue_order_id}?subaccount={subaccount}&exchange_index=3&market_ticker={} HTTP/1.1",
                    order.instrument_id().symbol
                ),
                String::new()
            )
        );
    } else {
        let fixtures: Value =
            serde_json::from_str(include_str!("../../test_data/rest_requests.json")).unwrap();

        let (path, body) = if mode == "decrease" || mode == "zero" {
            let mut body = fixtures["native_decrease"].clone();
            body["market_ticker"] = order.instrument_id().symbol.as_str().into();
            body["reduce_by"] = if mode == "zero" { "1.25" } else { "0.75" }.into();

            (
                format!(
                    "POST /portfolio/events/orders/native-1/decrease?subaccount={subaccount} HTTP/1.1"
                ),
                body,
            )
        } else {
            let mut body = fixtures["native_amend"].clone();
            body["count"] = if mode == "price" { "1.25" } else { "1.5" }.into();
            body["price"] = if mode == "price" { "0.5000" } else { "0.6000" }.into();
            body["side"] = if side == OrderSide::Buy { "bid" } else { "ask" }.into();
            body["ticker"] = order.instrument_id().symbol.as_str().into();

            (
                format!(
                    "POST /portfolio/events/orders/native-1/amend?subaccount={subaccount} HTTP/1.1"
                ),
                body,
            )
        };

        assert_eq!(*wire, (path, body.to_string()));
    }
}

fn seed_flat_native_position(peer: &Peer) {
    let fixtures: Value =
        serde_json::from_str(include_str!("../../test_data/rest_responses.json")).unwrap();
    let mut positions = fixtures["positions"].clone();
    positions["market_positions"][0]["ticker"] = bootstrap_instrument().id.symbol.as_str().into();
    positions["market_positions"][0]["position_fp"] = "0.00".into();
    *peer.positions.lock().unwrap() = positions;
}

fn native_fill(peer: &Peer, qty: &str, terminal: bool) -> Decimal {
    let id = peer.orders.lock().unwrap()["orders"][0]["client_order_id"]
        .as_str()
        .unwrap()
        .to_owned();
    native_fill_for_order(peer, &id, qty, terminal)
}

fn native_fill_for_order(peer: &Peer, id: &str, qty: &str, terminal: bool) -> Decimal {
    let fixtures: Value =
        serde_json::from_str(include_str!("../../test_data/rest_responses.json")).unwrap();
    let quantity = dec(qty);
    let now = jiff::Timestamp::now().to_string();
    let mut source = peer.orders.lock().unwrap()["orders"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["client_order_id"] == id)
        .unwrap()
        .clone();
    let remaining = dec(source["remaining_count_fp"].as_str().unwrap());
    source["fill_count_fp"] = qty.into();
    source["remaining_count_fp"] = (remaining - quantity).max(Decimal::ZERO).to_string().into();
    if terminal {
        source["status"] = "executed".into();
    }

    source["last_update_time"] = now.clone().into();
    source["taker_fees_dollars"] = "0.000100".into();
    let mut fill = fixtures["fills"]["fills"][0].clone();
    fill["order_id"] = source["order_id"].clone();
    fill["ticker"] = source["ticker"].clone();
    fill["market_ticker"] = source["ticker"].clone();
    fill["outcome_side"] = source["outcome_side"].clone();
    fill["book_side"] = source["book_side"].clone();
    fill["count_fp"] = qty.into();
    fill["yes_price_dollars"] = "0.600000".into();
    fill["no_price_dollars"] = "0.400000".into();
    fill["fee_cost"] = "0.000100".into();
    fill["created_time"] = now.clone().into();
    let mut position = fixtures["positions"]["market_positions"][0].clone();
    position["ticker"] = source["ticker"].clone();
    let buy = source["book_side"] == "bid";
    position["position_fp"] = if buy { quantity } else { -quantity }.to_string().into();
    position["last_updated_ts"] = now.into();
    *peer.orders.lock().unwrap()["orders"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|row| row["client_order_id"] == id)
        .unwrap() = source;
    *peer.fills.lock().unwrap() = json!({"fills":[fill],"cursor":""});
    *peer.positions.lock().unwrap() =
        json!({"market_positions":[position],"event_positions":[],"cursor":""});
    let cash = dec("1.0001") - quantity * if buy { dec("0.6") } else { dec("0.4") } - dec("0.0001");
    peer.balance.lock().unwrap()["balance_dollars"] = cash.to_string().into();
    cash
}

fn notify_flat_position(peer: &Peer) {
    seed_flat_native_position(peer);
    let positions = peer.positions.lock().unwrap();
    let row = &positions["market_positions"][0];
    let fees = dec(row["fees_paid_dollars"].as_str().unwrap());
    let pnl = dec(row["realized_pnl_dollars"].as_str().unwrap()) - fees;
    *peer.notification.lock().unwrap() = Some(json!({
        "type": "market_position",
        "msg": {
            "market_ticker": bootstrap_instrument().id.symbol.as_str(),
            "exchange_index": 3,
            "subaccount": 0,
            "position_fp": "0.00",
            "volume_fp": "0.00",
            "realized_pnl_dollars": pnl.to_string(),
            "fees_paid_dollars": fees.to_string()
        }
    }));
    peer.notification_ready.notify_one();
}

async fn hold_maker_cutoff(peer: &Peer, harness: &ExecutionHarness) {
    let seen = peer.cutoff_reads.load(Ordering::SeqCst);
    peer.cutoff_gate
        .forget_permits(peer.cutoff_gate.available_permits());
    native_refresh(harness);
    wait_until_cutoff_after(peer, seen).await;
}

async fn finish_gated_recovery(
    peer: &Peer,
    output: &mut tokio::sync::mpsc::UnboundedReceiver<ExecutionEvent>,
) -> Vec<OrderEventAny> {
    let next = peer.cutoff_read.notified();
    let cash_seen = Cell::new(false);
    peer.cutoff_gate.add_permits(1);
    let events = apply_until_observing(output, next, |event| {
        assert_no_maker_order_reports(event);
        cash_seen.set(cash_seen.get() || matches!(event, ExecutionEvent::Account(_)));
    })
    .await;
    assert!(cash_seen.get(), "gated recovery must publish Cash");
    events
}

fn maker_parent_created_at(peer: &Peer, order: &OrderAny) -> jiff::Timestamp {
    let rows = peer.orders.lock().unwrap();
    let parent = rows["orders"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["client_order_id"] == order.client_order_id().as_str())
        .unwrap();
    parent["created_time"].as_str().unwrap().parse().unwrap()
}

fn maker_fill_row(
    peer: &Peer,
    order: &OrderAny,
    trade: &str,
    qty: &str,
    status: &str,
    time: jiff::Timestamp,
) {
    let fixtures: Value =
        serde_json::from_str(include_str!("../../test_data/rest_responses.json")).unwrap();
    let mut rows = peer.orders.lock().unwrap();
    let parent = rows["orders"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|row| row["client_order_id"] == order.client_order_id().as_str())
        .unwrap();
    parent["fill_count_fp"] = qty.into();
    parent["remaining_count_fp"] = if status == "resting" {
        (order.quantity().as_decimal() - dec(qty))
            .to_string()
            .into()
    } else {
        "0.00".into()
    };
    parent["status"] = status.into();
    parent["last_update_time"] = time.to_string().into();
    let mut fill = fixtures["fills"]["fills"][0].clone();
    for key in [
        "order_id",
        "ticker",
        "book_side",
        "outcome_side",
        "yes_price_dollars",
        "no_price_dollars",
    ] {
        fill[key] = parent[key].clone();
    }
    let outcome_price = if parent["outcome_side"] == "yes" {
        &parent["yes_price_dollars"]
    } else {
        &parent["no_price_dollars"]
    };
    parent["maker_fill_cost_dollars"] = (dec(qty) * dec(outcome_price.as_str().unwrap()))
        .to_string()
        .into();
    fill["market_ticker"] = parent["ticker"].clone();
    fill["count_fp"] = qty.into();
    fill["fill_id"] = trade.into();
    fill["trade_id"] = trade.into();
    fill["is_taker"] = false.into();
    fill["fee_cost"] = "0.000000".into();
    fill["created_time"] = time.to_string().into();
    fill["ts"] = time.as_second().into();
    peer.fills.lock().unwrap()["fills"]
        .as_array_mut()
        .unwrap()
        .push(fill);
}

fn maker_snapshot(
    peer: &Peer,
    net: &str,
    cash: &str,
    [traded, exposure, realized]: [&str; 3],
    time: jiff::Timestamp,
) {
    let mut position = scoped_position(bootstrap_instrument().id.symbol.as_str(), net);
    position["last_updated_ts"] = time.to_string().into();
    position["total_traded_dollars"] = traded.into();
    position["market_exposure_dollars"] = exposure.into();
    position["realized_pnl_dollars"] = realized.into();
    *peer.positions.lock().unwrap() = position_page(vec![position], "");
    peer.balance.lock().unwrap()["balance_dollars"] = cash.into();
}

async fn assert_maker_replay(
    peer: &Peer,
    harness: &ExecutionHarness,
    output: &mut tokio::sync::mpsc::UnboundedReceiver<ExecutionEvent>,
    net: &str,
) {
    assert!(drain_maker_events(output).is_empty());
    native_refresh(harness);
    peer.cutoff_gate
        .add_permits(tokio::sync::Semaphore::MAX_PERMITS);
    let mut observed_position = false;
    loop {
        let event = output.recv().await.unwrap();
        assert_no_maker_order_reports(&event);
        let done = observed_position && matches!(&event, ExecutionEvent::Account(_));
        match &event {
            ExecutionEvent::Report(ExecutionReport::Position(report)) => {
                assert_eq!(report.instrument_id, bootstrap_instrument().id);
                assert_eq!(report.account_id, harness.account_id());
                assert_eq!(report.signed_decimal_qty, dec(net));
                observed_position = true;
            }
            ExecutionEvent::Order(order) => panic!("replay emitted an order event: {order:?}"),
            _ => {}
        }
        AsyncRunner::handle_exec_event(event);
        if done {
            break;
        }
    }
    let events = native_wait_observing(output, assert_no_maker_order_reports, || {
        maker_ready(harness)
    })
    .await;
    assert!(events.is_empty());
    assert!(drain_maker_events(output).is_empty());
}

#[rstest]
#[case::buy_insufficient(OrderSide::Buy, "0.400000", "1.000100", "0.400000", "0")]
#[case::buy_exact(OrderSide::Buy, "0.400000", "1.105200", "0.400000", "0.105100")]
#[case::sell_insufficient(OrderSide::Sell, "0.800000", "0.600100", "0.200000", "0")]
#[case::sell_exact(OrderSide::Sell, "0.800000", "0.705200", "0.200000", "0.105100")]
#[tokio::test]
async fn native_amendment_reserves_old_fills_and_new_remaining_quantity(
    #[case] side: OrderSide,
    #[case] price: &str,
    #[case] cash: &str,
    #[case] locked: &str,
    #[case] free: &str,
) {
    tokio::time::timeout(Duration::from_secs(18), async {
        let peer = Peer::with_timeout(None, 10).await;
        peer.balance.lock().unwrap()["balance_dollars"] = cash.into();
        peer.submissions.ack_gate.add_permits(1);
        let (harness, mut output, _data) = native_consumer(&peer).await;
        let order = native_order(&harness, "amend-mixed-hold", side, false);
        let id = order.client_order_id();
        native_submit(&harness, &order, None);
        native_wait(&mut output, || {
            native_status(&harness, id) == OrderStatus::Accepted
                && harness
                    .exec_engine()
                    .borrow()
                    .get_client(&harness.client_id())
                    .unwrap()
                    .is_connected()
        })
        .await;

        let cached = harness.cache().borrow().order(&id).unwrap().clone();
        native_modify(
            &harness,
            &cached,
            Some(Quantity::from("2.00")),
            Some(Price::from(price)),
        );

        // Kalshi decides whether the account funds the amendment; local holds only report it
        loop {
            tokio::select! {
                () = peer.changes.written.notified() => break,
                event = output.recv() => {
                    let event = event.unwrap();
                    if let ExecutionEvent::Order(OrderEventAny::ModifyDenied(denied)) = &event {
                        panic!("amendment was denied: {}", denied.reason);
                    }
                    AsyncRunner::handle_exec_event(event);
                }
            }
        }

        native_fill(&peer, "1.00", false);

        let principal = if side == OrderSide::Buy {
            "0.60"
        } else {
            "0.40"
        };

        let remaining_cash = dec(cash) - dec(principal) - dec("0.000100");
        peer.balance.lock().unwrap()["balance_dollars"] = remaining_cash.to_string().into();
        peer.changes.ack_gate.add_permits(1);
        native_wait(&mut output, || {
            harness.cache().borrow().order(&id).unwrap().filled_qty() == Quantity::from("1.00")
                && harness
                    .exec_engine()
                    .borrow()
                    .get_client(&harness.client_id())
                    .unwrap()
                    .is_connected()
        })
        .await;

        let current = harness.cache().borrow().order(&id).unwrap().clone();
        let balance = native_balance(&harness);
        assert_eq!(current.status(), OrderStatus::PartiallyFilled);
        assert_eq!(current.quantity(), Quantity::from("2.00"));
        assert_eq!(current.filled_qty(), Quantity::from("1.00"));
        assert_eq!(current.leaves_qty(), Quantity::from("1.00"));
        assert_eq!(current.price(), Some(Price::from(price)));
        assert_eq!(balance.total.as_decimal(), dec(cash));
        assert_eq!(
            balance.locked.as_decimal(),
            dec(cash) - remaining_cash + dec(locked)
        );
        assert_eq!(balance.free.as_decimal(), dec(free));
        assert_eq!(peer.changes.writes.lock().unwrap().len(), 1);

        native_disconnect(&harness).await;
    })
    .await
    .unwrap();
}

#[rstest]
#[case::before_amend("amend", true, false, (OrderStatus::PartiallyFilled, "0.50", "0.25", "0.500000"))]
#[case::before_decrease("decrease", true, false, (OrderStatus::PartiallyFilled, "0.50", "0.25", "0.600000"))]
#[case::during_amend("amend", false, false, (OrderStatus::PartiallyFilled, "0.50", "0.25", "0.500000"))]
#[case::during_decrease("decrease", false, false, (OrderStatus::PartiallyFilled, "0.50", "0.25", "0.600000"))]
#[case::partial_cancel("cancel", false, false, (OrderStatus::Canceled, "1.25", "1.00", "0.600000"))]
#[case::full_cancel("cancel", false, true, (OrderStatus::Filled, "1.25", "0.00", "0.600000"))]
#[tokio::test]
async fn native_change_accounts_for_fills(
    #[case] operation: &str,
    #[case] before: bool,
    #[case] full: bool,
    #[case] expected: (OrderStatus, &str, &str, &str),
) {
    tokio::time::timeout(Duration::from_secs(20), async {
        let peer = Peer::with_timeout(None, 10).await;
        peer.submissions.ack_gate.add_permits(1);
        let (harness, mut output, _data) = native_consumer(&peer).await;
        let order = native_order(&harness, "native-change-fill", OrderSide::Buy, false);
        native_submit(&harness, &order, None);
        let id = order.client_order_id();
        native_wait(&mut output, || {
            native_status(&harness, id) == OrderStatus::Accepted
                && harness
                    .exec_engine()
                    .borrow()
                    .get_client(&harness.client_id())
                    .unwrap()
                    .is_connected()
        })
        .await;

        let mut events = Vec::new();

        if before {
            native_fill(&peer, "0.25", false);
            events.extend(
                native_wait(&mut output, || {
                    native_status(&harness, id) == OrderStatus::PartiallyFilled
                        && harness
                            .exec_engine()
                            .borrow()
                            .get_client(&harness.client_id())
                            .unwrap()
                            .is_connected()
                })
                .await,
            );
        }

        if full {
            *peer.changes.mode.lock().unwrap() = "unknown".into();
        }

        let cached = harness.cache().borrow().order(&id).unwrap().clone();
        if operation == "cancel" {
            native_cancel(&harness, &cached);
        } else {
            native_modify(
                &harness,
                &cached,
                Some(Quantity::from("0.50")),
                (operation == "amend").then_some(Price::from("0.500000")),
            );
        }

        peer.changes.written.notified().await;

        let filled = if full { "1.25" } else { "0.25" };

        if !before {
            native_fill(&peer, filled, full);
        }

        peer.changes.ack_gate.add_permits(1);
        events.extend(
            native_wait(&mut output, || {
                let cache = harness.cache().borrow();
                let current = cache.order(&id).unwrap();
                current.filled_qty() == Quantity::from(filled)
                    && current.status() == expected.0
                    && current.quantity() == Quantity::from(expected.1)
                    && current.price() == Some(Price::from(expected.3))
                    && harness
                        .exec_engine()
                        .borrow()
                        .get_client(&harness.client_id())
                        .unwrap()
                        .is_connected()
            })
            .await,
        );

        let cached = harness.cache().borrow().order(&id).unwrap().clone();
        let (status, quantity, leaves, price) = expected;
        assert_eq!(cached.status(), status);
        assert_eq!(cached.quantity(), Quantity::from(quantity));
        assert_eq!(cached.filled_qty(), Quantity::from(filled));
        assert_eq!(cached.leaves_qty(), Quantity::from(leaves));
        assert_eq!(cached.price(), Some(Price::from(price)));
        assert_eq!(
            cached.venue_order_id(),
            Some(VenueOrderId::from("native-1"))
        );
        let balance = native_balance(&harness);
        assert_eq!(balance.total.as_decimal(), dec("1.0001"));
        let unsettled = dec(filled) * dec("0.60") + dec("0.0001");
        let working = if cached.is_closed() {
            Decimal::ZERO
        } else {
            dec(leaves) * dec(price)
        };
        assert_eq!(balance.locked.as_decimal(), working + unsettled);
        assert_eq!(
            balance.free.as_decimal(),
            dec("1.0001") - working - unsettled
        );
        assert_eq!(
            events
                .iter()
                .filter(|event| matches!(event, OrderEventAny::Filled(_)))
                .count(),
            1
        );
        assert_eq!(
            events
                .iter()
                .filter(|event| matches!(event, OrderEventAny::Canceled(_)))
                .count(),
            usize::from(expected.0 == OrderStatus::Canceled)
        );
        assert!(events.iter().all(|event| !matches!(
            event,
            OrderEventAny::ModifyRejected(_) | OrderEventAny::CancelRejected(_)
        )));
        let writes = peer.changes.writes.lock().unwrap().clone();
        assert_eq!(writes.len(), 1);

        if operation == "amend" {
            let body: Value = serde_json::from_str(&writes[0].1).unwrap();
            assert_eq!(body["count"], "0.5");
        }

        if operation == "decrease" {
            let body: Value = serde_json::from_str(&writes[0].1).unwrap();
            assert_eq!(body["reduce_by"], "0.75");
        }

        native_disconnect(&harness).await;
    })
    .await
    .unwrap();
}

#[rstest]
#[case::gtc_amend_cancel(false, false, false)]
#[case::gtd_amend_cancel(true, false, false)]
#[case::fill_during_amend(false, true, false)]
#[case::fill_during_cancel(false, false, true)]
#[tokio::test]
async fn maker_native_change_preserves_identity_and_cash(
    #[case] gtd: bool,
    #[case] fill_amend: bool,
    #[case] fill_cancel: bool,
) {
    use nautilus_model::events::OrderEventType::{Accepted, Canceled, Filled, Submitted, Updated};

    tokio::time::timeout(Duration::from_secs(25), async {
        let peer = Peer::with_timeout(None, 10).await;
        let (harness, mut output, _data) = maker_consumer(&peer).await;
        let mut builder = native_order_builder(&harness, "native-change", OrderSide::Buy);
        builder.post_only(true).time_in_force(TimeInForce::Gtc);
        if gtd {
            builder
                .time_in_force(TimeInForce::Gtd)
                .expire_time(UnixNanos::from(4_102_444_800_000_000_000));
        }
        let order = builder.build();
        let id = order.client_order_id();
        peer.submissions.ack_gate.add_permits(1);
        native_submit(&harness, &order, None);
        let mut events = native_wait_observing(&mut output, assert_no_maker_order_reports, || {
            maker_ready(&harness) && native_status(&harness, id) == OrderStatus::Accepted
        })
        .await;
        assert_maker_order(
            &harness,
            &order,
            "native-1",
            OrderStatus::Accepted,
            ["0.60", "0", "1.25"],
            None,
        );
        assert_maker_cash(
            &harness,
            false,
            ["1.0001", "0.7500", "0.2501"],
            "0.7500",
            "0",
        );

        let filled = fill_amend || fill_cancel;
        if filled {
            hold_maker_cutoff(&peer, &harness).await;
        }
        let cached = harness.cache().borrow().order(&id).unwrap().clone();
        let operation = if fill_cancel {
            native_cancel(&harness, &cached);
            "cancel"
        } else {
            native_modify(&harness, &cached, None, Some(Price::from("0.50")));
            "price"
        };
        peer.changes.written.notified().await;
        let time = jiff::Timestamp::now();
        if filled {
            let (status, total, principal) = if fill_cancel {
                ("canceled", "0.8501", "0.15")
            } else {
                ("resting", "0.8751", "0.125")
            };
            maker_fill_row(&peer, &order, "maker-change-fill", "0.25", status, time);
            maker_snapshot(&peer, "0.25", total, [principal, principal, "0"], time);
        }
        peer.changes.ack_gate.add_permits(1);
        if filled {
            peer.cutoff_gate
                .add_permits(tokio::sync::Semaphore::MAX_PERMITS);
        }

        let (status, terms, cash, expected) = if fill_amend {
            (
                OrderStatus::PartiallyFilled,
                ["0.50", "0.25", "1.00"],
                ["1.0001", "0.6250", "0.3751"],
                [Submitted, Accepted, Updated, Filled],
            )
        } else if fill_cancel {
            (
                OrderStatus::Canceled,
                ["0.60", "0.25", "1.00"],
                ["1.0001", "0.1500", "0.8501"],
                [Submitted, Accepted, Filled, Canceled],
            )
        } else {
            events.extend(
                native_wait_observing(&mut output, assert_no_maker_order_reports, || {
                    maker_ready(&harness)
                        && harness.cache().borrow().order_ref(&id).unwrap().price()
                            == Some(Price::from("0.50"))
                })
                .await,
            );
            assert_maker_order(
                &harness,
                &order,
                "native-1",
                OrderStatus::Accepted,
                ["0.50", "0", "1.25"],
                None,
            );
            assert_maker_cash(
                &harness,
                false,
                ["1.0001", "0.6250", "0.3751"],
                "0.6250",
                "0",
            );
            native_cancel(&harness, &cached);
            peer.changes.ack_gate.add_permits(1);
            (
                OrderStatus::Canceled,
                ["0.50", "0", "1.25"],
                ["1.0001", "0", "1.0001"],
                [Submitted, Accepted, Updated, Canceled],
            )
        };
        let (working, unsettled) = if fill_amend {
            ("0.5000", "0.1250")
        } else if fill_cancel {
            ("0", "0.1500")
        } else {
            ("0", "0")
        };
        events.extend(
            native_wait_observing(&mut output, assert_no_maker_order_reports, || {
                maker_ready(&harness)
                    && native_status(&harness, id) == status
                    && maker_reservations(&harness) == (dec(working), dec(unsettled))
            })
            .await,
        );
        native_disconnect(&harness).await;
        events.extend(drain_maker_events(&mut output));
        assert_maker_events(&harness, &order, "native-1", &events, &expected);
        if filled {
            let fill = &events[if fill_amend { 3 } else { 2 }];
            assert_maker_fill(
                fill,
                OrderSide::Buy,
                "maker-change-fill",
                ["0.25", terms[0]],
                time,
            );
        }
        assert_maker_order(
            &harness,
            &order,
            "native-1",
            status,
            terms,
            filled.then_some("maker-change-fill"),
        );
        assert_maker_cash(&harness, false, cash, working, unsettled);
        assert_maker_position(&harness, &order, if filled { "0.25" } else { "0" });
        assert_maker_creates(&peer, &[&order]);
        let writes = peer.changes.writes.lock().unwrap();
        assert_eq!(writes.len(), if filled { 1 } else { 2 });
        assert_change_wire(&writes[0], operation, &cached, 0);
        if !filled {
            assert_change_wire(&writes[1], "cancel", &cached, 0);
        }
    })
    .await
    .unwrap();
}

#[rstest]
#[case::documented("cancel-bucket")]
#[case::empty("quota-empty")]
#[case::malformed("quota-malformed")]
#[case::unfamiliar("quota-unfamiliar")]
#[case::stalled("quota-stalled")]
#[case::truncated("quota-truncated")]
#[case::invalid_compression("quota-invalid-compression")]
#[tokio::test]
async fn maker_mutation_429_releases_pending_command(
    #[case] mode: &str,
    #[values("price", "decrease", "cancel")] operation: &str,
) {
    use nautilus_model::events::OrderEventType::{
        Accepted, CancelRejected, Canceled, ModifyRejected, Submitted,
    };

    tokio::time::timeout(Duration::from_secs(25), async {
        let peer = Peer::with_timeout(None, 10).await;
        let (harness, mut output, _data) = maker_consumer(&peer).await;
        let (order, mut events) = submit_cancel_outcome_maker(&peer, &harness, &mut output).await;
        let id = order.client_order_id();
        let resting = peer.orders.lock().unwrap().clone();
        *peer.changes.mode.lock().unwrap() = mode.into();
        let command_id = UUID4::new();
        let now = get_atomic_clock_realtime().get_time_ns();

        let (command, pending, pending_status, rejection) = if operation == "cancel" {
            let mut pending = OrderPendingCancel::new(
                order.trader_id(),
                order.strategy_id(),
                order.instrument_id(),
                id,
                Some(harness.account_id()),
                UUID4::new(),
                now,
                now,
                false,
                order.venue_order_id(),
            );
            pending.causation_id = Some(command_id);
            (
                TradingCommand::CancelOrder(CancelOrder::new(
                    order.trader_id(),
                    Some(harness.client_id()),
                    order.strategy_id(),
                    order.instrument_id(),
                    id,
                    order.venue_order_id(),
                    command_id,
                    now,
                    None,
                    None,
                )),
                OrderEventAny::PendingCancel(pending),
                OrderStatus::PendingCancel,
                CancelRejected,
            )
        } else {
            let mut pending = OrderPendingUpdate::new(
                order.trader_id(),
                order.strategy_id(),
                order.instrument_id(),
                id,
                Some(harness.account_id()),
                UUID4::new(),
                now,
                now,
                false,
                order.venue_order_id(),
            );
            pending.causation_id = Some(command_id);
            (
                TradingCommand::ModifyOrder(ModifyOrder::new(
                    order.trader_id(),
                    Some(harness.client_id()),
                    order.strategy_id(),
                    order.instrument_id(),
                    id,
                    order.venue_order_id(),
                    (operation == "decrease").then(|| Quantity::from("0.50")),
                    (operation == "price").then(|| Price::from("0.50")),
                    None,
                    command_id,
                    now,
                    None,
                    None,
                )),
                OrderEventAny::PendingUpdate(pending),
                OrderStatus::PendingUpdate,
                ModifyRejected,
            )
        };

        AsyncRunner::handle_exec_event(ExecutionEvent::Order(pending));
        assert_eq!(native_status(&harness, id), pending_status);

        harness.exec_engine().borrow().execute(command.clone());
        peer.changes.written.notified().await;
        assert!(!maker_ready(&harness));
        peer.changes.ack_gate.add_permits(1);

        events.extend(
            tokio::time::timeout(
                Duration::from_secs(5),
                native_wait_observing(&mut output, assert_no_maker_order_reports, || {
                    maker_ready(&harness) && native_status(&harness, id) == OrderStatus::Accepted
                }),
            )
            .await
            .expect("429 resolves before the ten-second HTTP timeout"),
        );
        events.extend(drain_maker_events(&mut output));
        assert_maker_events(
            &harness,
            &order,
            "native-1",
            &events,
            &[Submitted, Accepted, rejection],
        );
        let event = events.pop().unwrap().into_boxed();
        assert_eq!(event.causation_id(), Some(command_id));
        assert_eq!(event.reason().unwrap().as_str(), "rate limited (HTTP 429)");
        assert_eq!(*peer.orders.lock().unwrap(), resting);
        assert_maker_order(
            &harness,
            &order,
            "native-1",
            OrderStatus::Accepted,
            ["0.60", "0", "1.25"],
            None,
        );
        assert_maker_cash(
            &harness,
            false,
            ["1.0001", "0.7500", "0.2501"],
            "0.7500",
            "0",
        );
        {
            let writes = peer.changes.writes.lock().unwrap();
            assert_eq!(writes.len(), 1);
            assert_change_wire(&writes[0], operation, &order, 0);
        }

        *peer.changes.mode.lock().unwrap() = "success".into();
        harness.exec_engine().borrow().execute(command);
        peer.changes.ack_gate.add_permits(1);
        let fresh = native_cancel(&harness, &order);
        assert_ne!(fresh, command_id);

        let mut events = native_wait_observing(&mut output, assert_no_maker_order_reports, || {
            maker_ready(&harness) && native_status(&harness, id) == OrderStatus::Canceled
        })
        .await;
        native_disconnect(&harness).await;
        events.extend(drain_maker_events(&mut output));
        assert_maker_events(&harness, &order, "native-1", &events, &[Canceled]);
        assert_maker_cash(&harness, false, ["1.0001", "0", "1.0001"], "0", "0");
        let writes = peer.changes.writes.lock().unwrap();
        assert_eq!(writes.len(), 2);
        assert_change_wire(&writes[1], "cancel", &order, 0);
    })
    .await
    .unwrap();
}

#[rstest]
#[case::timeout("cancel-timeout", None)]
#[case::connection_loss("cancel-connection-loss", None)]
#[case::server_503("unknown", Some(503))]
#[tokio::test]
async fn maker_ambiguous_cancel_reconciles_without_replay(
    #[case] mode: &str,
    #[case] status: Option<u16>,
) {
    use nautilus_model::events::OrderEventType::{Accepted, Canceled, Submitted};

    tokio::time::timeout(Duration::from_secs(25), async {
        let peer = Peer::with_timeout(None, 1).await;
        let (harness, mut output, _data) = maker_consumer(&peer).await;
        let (order, mut events) = submit_cancel_outcome_maker(&peer, &harness, &mut output).await;
        let resting = peer.orders.lock().unwrap().clone();
        *peer.changes.mode.lock().unwrap() = mode.into();
        let (response_sent, response_status) = tokio::sync::oneshot::channel();
        *peer.changes.response_status.lock().unwrap() = Some(response_sent);
        native_cancel(&harness, &order);
        peer.changes.written.notified().await;
        peer.changes.ack_gate.add_permits(1);
        assert_eq!(response_status.await.ok(), status);

        // Complete a resting collection and observe the next collection start
        hold_maker_cutoff(&peer, &harness).await;
        let seen = peer.cutoff_reads.load(Ordering::SeqCst);
        let cash_stamp = peer.balance.lock().unwrap()["updated_ts"].as_u64().unwrap();
        let cash_seen = Cell::new(false);
        peer.cutoff_gate.add_permits(1);
        let unchanged = native_wait_observing(
            &mut output,
            |event| {
                assert_no_maker_order_reports(event);
                if matches!(event, ExecutionEvent::Account(cash) if cash.ts_event.as_seconds() == cash_stamp) {
                    cash_seen.set(true);
                }
            },
            || cash_seen.get() && peer.cutoff_reads.load(Ordering::SeqCst) > seen,
        )
        .await;
        assert!(unchanged.is_empty());
        assert!(drain_maker_events(&mut output).is_empty());
        assert!(
            !maker_ready(&harness),
            "resting evidence must leave the cancel unresolved"
        );
        assert_eq!(*peer.orders.lock().unwrap(), resting);
        assert_maker_order(
            &harness,
            &order,
            "native-1",
            OrderStatus::Accepted,
            ["0.60", "0", "1.25"],
            None,
        );
        assert_maker_cash(&harness, false, ["1.0001", "0.7500", "0.2501"], "0.7500", "0");
        assert_eq!(peer.changes.writes.lock().unwrap().len(), 1);

        {
            let mut rows = peer.orders.lock().unwrap();
            let row = &mut rows["orders"][0];
            let now = jiff::Timestamp::now();
            assert!(now > row["last_update_time"].as_str().unwrap().parse().unwrap());
            row["status"] = "canceled".into();
            row["remaining_count_fp"] = "0.00".into();
            row["last_update_time"] = now.to_string().into();
        }
        peer.cutoff_gate
            .add_permits(tokio::sync::Semaphore::MAX_PERMITS);
        events.extend(
            native_wait_observing(&mut output, assert_no_maker_order_reports, || {
                maker_ready(&harness)
                    && native_status(&harness, order.client_order_id()) == OrderStatus::Canceled
            })
            .await,
        );
        native_disconnect(&harness).await;
        events.extend(drain_maker_events(&mut output));
        assert_maker_events(
            &harness,
            &order,
            "native-1",
            &events,
            &[Submitted, Accepted, Canceled],
        );
        assert_maker_order(
            &harness,
            &order,
            "native-1",
            OrderStatus::Canceled,
            ["0.60", "0", "1.25"],
            None,
        );
        assert_maker_cash(&harness, false, ["1.0001", "0", "1.0001"], "0", "0");
        let writes = peer.changes.writes.lock().unwrap();
        assert_eq!(writes.len(), 1);
        assert_change_wire(&writes[0], "cancel", &order, 0);
    })
    .await
    .unwrap();
}

async fn submit_cancel_outcome_maker(
    peer: &Peer,
    harness: &ExecutionHarness,
    output: &mut tokio::sync::mpsc::UnboundedReceiver<ExecutionEvent>,
) -> (OrderAny, Vec<OrderEventAny>) {
    let order = native_order_builder(harness, "native-change", OrderSide::Buy)
        .post_only(true)
        .time_in_force(TimeInForce::Gtc)
        .build();
    let id = order.client_order_id();
    peer.submissions.ack_gate.add_permits(1);
    native_submit(harness, &order, None);
    let events = native_wait_observing(output, assert_no_maker_order_reports, || {
        maker_ready(harness) && native_status(harness, id) == OrderStatus::Accepted
    })
    .await;
    assert_maker_order(
        harness,
        &order,
        "native-1",
        OrderStatus::Accepted,
        ["0.60", "0", "1.25"],
        None,
    );
    assert_maker_cash(
        harness,
        false,
        ["1.0001", "0.7500", "0.2501"],
        "0.7500",
        "0",
    );
    (harness.cache().borrow().order(&id).unwrap().clone(), events)
}

#[rstest]
#[case("unknown")]
#[case("not-found")]
#[case("malformed")]
#[case("identity")]
#[case("stale")]
#[case("lost")]
#[case("future")]
#[tokio::test]
async fn native_change_ambiguity_reconciles_without_replay(
    #[case] mode: &str,
    #[values(false, true)] cancel: bool,
) {
    tokio::time::timeout(Duration::from_secs(78), async {
        let peer = Peer::with_timeout(None, 1).await;
        peer.submissions.ack_gate.add_permits(1);
        let (harness, mut output, _data) = native_consumer(&peer).await;
        let order = native_order(&harness, "native-change-unknown", OrderSide::Buy, false);
        native_submit(&harness, &order, None);
        let id = order.client_order_id();
        native_wait(&mut output, || {
            native_status(&harness, id) == OrderStatus::Accepted
                && harness
                    .exec_engine()
                    .borrow()
                    .get_client(&harness.client_id())
                    .unwrap()
                    .is_connected()
        })
        .await;

        *peer.changes.mode.lock().unwrap() = mode.into();
        let cached = harness.cache().borrow().order(&id).unwrap().clone();
        let (response_sent, response_status) = tokio::sync::oneshot::channel();
        if cancel {
            native_cancel(&harness, &cached);
        } else {
            *peer.changes.response_status.lock().unwrap() = Some(response_sent);
            native_modify(&harness, &cached, None, Some(Price::from("0.500000")));
        }

        peer.changes.written.notified().await;
        peer.changes.ack_gate.add_permits(1);
        let mut events = if cancel {
            native_disconnect(&harness).await;
            native_dispatch(std::iter::from_fn(|| output.try_recv().ok()))
        } else {
            response_status.await.unwrap();
            hold_maker_cutoff(&peer, &harness).await;
            finish_gated_recovery(&peer, &mut output).await
        };

        if !matches!(mode, "lost" | "future") {
            assert_eq!(native_status(&harness, id), OrderStatus::Accepted);
            assert_eq!(
                harness.cache().borrow().order(&id).unwrap().price(),
                Some(Price::from("0.600000"))
            );
            assert!(events.is_empty());
        }

        let mut evidence = peer.orders.lock().unwrap()["orders"][0].clone();
        if cancel {
            evidence["status"] = "canceled".into();
            evidence["remaining_count_fp"] = "0.00".into();
        } else {
            evidence["yes_price_dollars"] = "0.5000".into();
            evidence["no_price_dollars"] = "0.5000".into();
        }

        evidence["last_update_time"] = jiff::Timestamp::now().to_string().into();
        *peer.orders.lock().unwrap() = json!({"orders":[evidence],"cursor":""});

        if cancel {
            events.extend(native_dispatch(
                native_reconnect(&harness, &mut output).await,
            ));
        } else {
            events.extend(finish_gated_recovery(&peer, &mut output).await);
            assert!(matches!(events.as_slice(), [OrderEventAny::Updated(_)]));
            let current = harness.cache().borrow().order(&id).unwrap().clone();
            assert_eq!(current.price(), Some(Price::from("0.500000")));
            assert_eq!(current.venue_order_id(), cached.venue_order_id());
            assert!(!maker_ready(&harness));
            {
                let mut rows = peer.orders.lock().unwrap();
                rows["orders"][0]["status"] = "canceled".into();
                rows["orders"][0]["remaining_count_fp"] = "0.00".into();
                rows["orders"][0]["last_update_time"] = jiff::Timestamp::now().to_string().into();
            }
            peer.cutoff_gate
                .add_permits(tokio::sync::Semaphore::MAX_PERMITS);
        }

        events.extend(
            native_wait(&mut output, || {
                native_status(&harness, id) == OrderStatus::Canceled
                    && harness
                        .exec_engine()
                        .borrow()
                        .get_client(&harness.client_id())
                        .unwrap()
                        .is_connected()
            })
            .await,
        );

        assert_eq!(
            events
                .iter()
                .filter(|event| matches!(event, OrderEventAny::Updated(_)))
                .count(),
            usize::from(!cancel)
        );
        assert_eq!(
            events
                .iter()
                .filter(|event| matches!(event, OrderEventAny::Canceled(_)))
                .count(),
            1
        );
        assert_eq!(events.len(), if cancel { 1 } else { 2 });
        assert_eq!(native_status(&harness, id), OrderStatus::Canceled);
        if !cancel {
            replay_native_terminal(&harness, &mut output, &cached).await;
        }
        assert_eq!(peer.changes.writes.lock().unwrap().len(), 1);
        native_disconnect(&harness).await;
    })
    .await
    .unwrap();
}

#[rstest]
#[case::venue_reject("reject", "Invalid parameters", true)]
#[case::off_grid(
    "off-grid",
    "VALIDATION_FAILED: Kalshi price is off the market grid",
    false
)]
#[case::unchanged(
    "unchanged",
    "VALIDATION_FAILED: Kalshi amendment does not change order terms",
    false
)]
#[tokio::test]
async fn native_modify_rejection_is_scoped_and_clean(
    #[case] mode: &str,
    #[case] reason: &str,
    #[case] sent: bool,
) {
    tokio::time::timeout(Duration::from_secs(18), async {
        let peer = Peer::with_timeout(None, 10).await;
        peer.submissions.ack_gate.add_permits(1);
        peer.changes.ack_gate.add_permits(1);
        let (harness, mut output, _data) = native_consumer(&peer).await;
        let order = native_order(&harness, "native-change-reject", OrderSide::Buy, false);
        native_submit(&harness, &order, None);
        let id = order.client_order_id();
        native_wait(&mut output, || {
            native_status(&harness, id) == OrderStatus::Accepted
                && harness
                    .exec_engine()
                    .borrow()
                    .get_client(&harness.client_id())
                    .unwrap()
                    .is_connected()
        })
        .await;

        *peer.changes.mode.lock().unwrap() = mode.into();
        let cached = harness.cache().borrow().order(&id).unwrap().clone();

        let command_id = native_modify(
            &harness,
            &cached,
            None,
            Some(Price::from(match mode {
                "off-grid" => "0.500100",
                "unchanged" => "0.600000",
                _ => "0.500000",
            })),
        );

        let event = loop {
            let event = output.recv().await.unwrap();
            if let ExecutionEvent::Order(outcome) = &event
                && matches!(
                    outcome,
                    OrderEventAny::ModifyDenied(_) | OrderEventAny::ModifyRejected(_)
                )
            {
                let outcome = outcome.clone();
                AsyncRunner::handle_exec_event(event);
                break outcome;
            }

            AsyncRunner::handle_exec_event(event);
        };

        assert_eq!(matches!(event, OrderEventAny::ModifyRejected(_)), sent);
        assert_eq!(matches!(event, OrderEventAny::ModifyDenied(_)), !sent);
        let event = event.into_boxed();
        assert_eq!(event.trader_id(), order.trader_id());
        assert_eq!(event.strategy_id(), order.strategy_id());
        assert_eq!(event.instrument_id(), order.instrument_id());
        assert_eq!(event.client_order_id(), id);
        assert_eq!(event.venue_order_id(), cached.venue_order_id());
        assert_eq!(event.account_id(), Some(harness.account_id()));
        assert_eq!(event.causation_id(), Some(command_id));
        assert_eq!(event.reason().unwrap().as_str(), reason);
        assert!(!event.reconciliation());
        assert_eq!(event.ts_event(), cached.ts_last());
        assert!(event.ts_init() >= event.ts_event());
        assert_eq!(native_status(&harness, id), OrderStatus::Accepted);
        assert_eq!(peer.changes.writes.lock().unwrap().len(), usize::from(sent));
        native_disconnect(&harness).await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn native_change_rejection_preserves_recovered_terms() {
    tokio::time::timeout(Duration::from_secs(35), async {
        let peer = Peer::with_timeout(None, 10).await;
        peer.submissions.ack_gate.add_permits(1);
        let (harness, mut output, _data) = native_consumer(&peer).await;
        let order = native_order(&harness, "native-change-late", OrderSide::Buy, false);
        let id = order.client_order_id();
        native_submit(&harness, &order, None);
        native_wait(&mut output, || {
            native_status(&harness, id) == OrderStatus::Accepted
                && harness
                    .exec_engine()
                    .borrow()
                    .get_client(&harness.client_id())
                    .unwrap()
                    .is_connected()
        })
        .await;

        *peer.changes.mode.lock().unwrap() = "late-reject".into();
        let cached = harness.cache().borrow().order(&id).unwrap().clone();
        let command_id = native_modify(&harness, &cached, None, Some(Price::from("0.500000")));
        peer.changes.written.notified().await;

        let first = native_wait(&mut output, || {
            harness.cache().borrow().order(&id).unwrap().price() == Some(Price::from("0.500000"))
        })
        .await;

        assert_eq!(first.len(), 1);
        assert!(matches!(first[0], OrderEventAny::Updated(_)));
        assert!(
            !harness
                .exec_engine()
                .borrow()
                .get_client(&harness.client_id())
                .unwrap()
                .is_connected()
        );
        peer.changes.ack_gate.add_permits(1);

        let rejected = loop {
            let event = output.recv().await.unwrap();
            if let ExecutionEvent::Order(OrderEventAny::ModifyRejected(rejected)) = &event {
                let rejected = *rejected;
                AsyncRunner::handle_exec_event(event);
                break rejected;
            }

            AsyncRunner::handle_exec_event(event);
        };

        native_wait(&mut output, || {
            harness
                .exec_engine()
                .borrow()
                .get_client(&harness.client_id())
                .unwrap()
                .is_connected()
        })
        .await;

        assert_eq!(rejected.causation_id, Some(command_id));
        assert_eq!(rejected.reason.as_str(), "Invalid parameters");
        assert_eq!(
            harness.cache().borrow().order(&id).unwrap().price(),
            Some(Price::from("0.500000"))
        );
        *peer.changes.mode.lock().unwrap() = "success".into();
        peer.changes.ack_gate.add_permits(1);
        let current = harness.cache().borrow().order(&id).unwrap().clone();
        native_modify(&harness, &current, None, Some(Price::from("0.400000")));
        let second = native_wait(&mut output, || {
            harness.cache().borrow().order(&id).unwrap().price() == Some(Price::from("0.400000"))
                && harness
                    .exec_engine()
                    .borrow()
                    .get_client(&harness.client_id())
                    .unwrap()
                    .is_connected()
        })
        .await;

        assert_eq!(second.len(), 1);
        assert!(matches!(second[0], OrderEventAny::Updated(_)));
        assert_eq!(peer.changes.writes.lock().unwrap().len(), 2);
        assert_eq!(native_status(&harness, id), OrderStatus::Accepted);
        native_disconnect(&harness).await;
    })
    .await
    .unwrap();
}

#[rstest]
#[case::busy(false)]
#[case::stale_identity(true)]
#[tokio::test]
async fn native_cancel_local_rejection_preserves_the_inflight_amendment(#[case] stale: bool) {
    tokio::time::timeout(Duration::from_secs(18), async {
        let peer = Peer::with_timeout(None, 10).await;
        peer.submissions.ack_gate.add_permits(1);
        let (harness, mut output, _data) = native_consumer(&peer).await;
        let order = native_order(&harness, "native-change-local", OrderSide::Buy, false);
        native_submit(&harness, &order, None);
        let id = order.client_order_id();
        native_wait(&mut output, || {
            native_status(&harness, id) == OrderStatus::Accepted
                && harness
                    .exec_engine()
                    .borrow()
                    .get_client(&harness.client_id())
                    .unwrap()
                    .is_connected()
        })
        .await;

        let cached = harness.cache().borrow().order(&id).unwrap().clone();

        let command = ModifyOrder::new(
            cached.trader_id(),
            Some(harness.client_id()),
            cached.strategy_id(),
            cached.instrument_id(),
            id,
            cached.venue_order_id(),
            None,
            Some(Price::from("0.500000")),
            None,
            UUID4::new(),
            UnixNanos::default(),
            None,
            None,
        );

        *peer.changes.mode.lock().unwrap() = "success".into();
        let now = nautilus_core::time::get_atomic_clock_realtime().get_time_ns();

        if !stale {
            let mut pending = OrderPendingUpdate::new(
                cached.trader_id(),
                cached.strategy_id(),
                cached.instrument_id(),
                id,
                Some(harness.account_id()),
                UUID4::new(),
                now,
                now,
                false,
                cached.venue_order_id(),
            );

            pending.causation_id = Some(command.command_id);
            AsyncRunner::handle_exec_event(ExecutionEvent::Order(OrderEventAny::PendingUpdate(
                pending,
            )));
            harness
                .exec_engine()
                .borrow()
                .get_client(&harness.client_id())
                .unwrap()
                .modify_order(command.clone())
                .unwrap();
            peer.changes.written.notified().await;
            harness
                .exec_engine()
                .borrow()
                .get_client(&harness.client_id())
                .unwrap()
                .modify_order(command.clone())
                .unwrap();
        }

        let command_id = UUID4::new();

        let mut pending = OrderPendingCancel::new(
            cached.trader_id(),
            cached.strategy_id(),
            cached.instrument_id(),
            id,
            Some(harness.account_id()),
            UUID4::new(),
            now,
            now,
            false,
            cached.venue_order_id(),
        );

        pending.causation_id = Some(command_id);
        AsyncRunner::handle_exec_event(ExecutionEvent::Order(OrderEventAny::PendingCancel(
            pending,
        )));

        let cancel = CancelOrder::new(
            cached.trader_id(),
            Some(harness.client_id()),
            cached.strategy_id(),
            cached.instrument_id(),
            id,
            if stale {
                Some("old-leg".into())
            } else {
                cached.venue_order_id()
            },
            command_id,
            UnixNanos::default(),
            None,
            None,
        );

        harness
            .exec_engine()
            .borrow()
            .get_client(&harness.client_id())
            .unwrap()
            .cancel_order(cancel)
            .unwrap();

        let mut updates = Vec::new();

        let rejected = loop {
            let event = output.recv().await.unwrap();
            if let ExecutionEvent::Order(OrderEventAny::CancelDenied(rejected)) = event {
                break rejected;
            }

            if let ExecutionEvent::Order(OrderEventAny::Updated(updated)) = &event {
                updates.push(OrderEventAny::Updated(*updated));
            }

            AsyncRunner::handle_exec_event(event);
        };

        assert_eq!(rejected.causation_id, Some(command_id));
        assert_eq!(rejected.client_order_id, id);
        assert_eq!(rejected.venue_order_id, cached.venue_order_id());
        assert_eq!(rejected.account_id, Some(harness.account_id()));
        assert_eq!(
            rejected.reason.as_str(),
            if stale {
                "VALIDATION_FAILED: Kalshi change venue identity mismatch"
            } else {
                "VALIDATION_FAILED: Kalshi order change is already in flight"
            }
        );
        AsyncRunner::handle_exec_event(ExecutionEvent::Order(OrderEventAny::CancelDenied(
            rejected,
        )));
        assert_eq!(
            native_status(&harness, id),
            if stale {
                OrderStatus::Accepted
            } else {
                OrderStatus::PendingUpdate
            }
        );

        if stale {
            harness
                .exec_engine()
                .borrow()
                .get_client(&harness.client_id())
                .unwrap()
                .modify_order(command.clone())
                .unwrap();
            peer.changes.written.notified().await;
            harness
                .exec_engine()
                .borrow()
                .get_client(&harness.client_id())
                .unwrap()
                .modify_order(command.clone())
                .unwrap();
        }

        let mut source = peer.orders.lock().unwrap()["orders"][0].clone();
        source["yes_price_dollars"] = "0.5000".into();
        source["no_price_dollars"] = "0.5000".into();
        source["last_update_time"] = jiff::Timestamp::now().to_string().into();
        *peer.orders.lock().unwrap() = json!({"orders":[source],"cursor":""});
        peer.changes.ack_gate.add_permits(1);

        let events = native_wait(&mut output, || {
            harness.cache().borrow().order(&id).unwrap().price() == Some(Price::from("0.500000"))
                && harness
                    .exec_engine()
                    .borrow()
                    .get_client(&harness.client_id())
                    .unwrap()
                    .is_connected()
        })
        .await;

        updates.extend(events);
        assert_eq!(updates.len(), 1);
        assert!(matches!(updates[0], OrderEventAny::Updated(_)));
        assert_eq!(peer.changes.writes.lock().unwrap().len(), 1);
        assert_eq!(native_status(&harness, id), OrderStatus::Accepted);
        native_disconnect(&harness).await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn cash_observation_does_not_recollect_stale_amendment() {
    let peer = Peer::with_timeout(None, 10).await;
    {
        let mut limits = peer.limits.lock().unwrap();
        limits["usage_tier"] = "expert".into();
        limits["read"] = json!({"refill_rate": 1000, "bucket_capacity": 3000});
    }
    peer.balance.lock().unwrap()["balance_dollars"] = "10.0000".into();
    peer.submissions.ack_gate.add_permits(1);

    peer.cutoff_gate
        .forget_permits(peer.cutoff_gate.available_permits());
    peer.cutoff_gate.add_permits(1);
    let (harness, mut output, _data) =
        tokio::time::timeout(Duration::from_secs(10), native_consumer(&peer))
            .await
            .expect("opening collection completes");
    let connected = || {
        harness
            .exec_engine()
            .borrow()
            .get_client(&harness.client_id())
            .unwrap()
            .is_connected()
    };

    let order = native_order(&harness, "cash-stale-amend", OrderSide::Buy, true);
    let id = order.client_order_id();
    native_submit(&harness, &order, None);
    tokio::time::timeout(
        Duration::from_secs(8),
        native_wait(&mut output, || {
            native_status(&harness, id) == OrderStatus::Accepted
        }),
    )
    .await
    .expect("accepted maker order");
    peer.submissions.written.notified().await;
    cash_matrix_cutoff(&peer, "submission coverage", 2).await;
    let _submission = cash_matrix_release(&peer, &mut output, "submission coverage", 2).await;

    let cached = harness.cache().borrow().order(&id).unwrap().clone();
    let preceding = peer.orders.lock().unwrap().clone();
    let amended_price = Price::from("0.500000");
    *peer.changes.mode.lock().unwrap() = "success".into();
    native_modify(&harness, &cached, None, Some(amended_price));
    tokio::time::timeout(Duration::from_secs(8), peer.changes.written.notified())
        .await
        .expect("amendment reached the venue");
    let amended = std::mem::replace(&mut *peer.orders.lock().unwrap(), preceding);
    assert_eq!(amended["orders"][0]["yes_price_dollars"], "0.5000");
    peer.changes.ack_gate.add_permits(1);

    cash_matrix_cutoff(&peer, "amendment coverage", 3).await;
    let earlier = cash_matrix_release(&peer, &mut output, "amendment coverage", 3).await;
    // Keep both publications off the owner until the outstanding amendment retry returns
    cash_matrix_cutoff(&peer, "independent stale reread", 4).await;
    let due = cash_matrix_release(&peer, &mut output, "independent stale reread", 4).await;
    let ExecutionEvent::Account(observed) = &due else {
        unreachable!()
    };
    let cash_id = observed.event_id;
    let start = peer.scoped_positions.request_lines.lock().unwrap().len();
    let reads = peer.cutoff_reads.load(Ordering::SeqCst);

    // The superseded event can return after the current commit. The worker
    // consumes the exact account observation asynchronously.
    AsyncRunner::handle_exec_event(earlier);
    AsyncRunner::handle_exec_event(due);
    assert_eq!(
        harness
            .cache()
            .borrow()
            .account(&harness.account_id())
            .unwrap()
            .last_event()
            .unwrap()
            .event_id,
        cash_id
    );
    assert!(!connected());
    assert_eq!(
        harness.cache().borrow().order(&id).unwrap().price(),
        cached.price()
    );

    // If Cash started a collection, the closed cutoff keeps it alive until
    // this independent refresh is queued. It must then do a second collection.
    native_refresh(&harness);
    cash_matrix_cutoff(&peer, "refresh after Cash", 5).await;
    let next_order = native_order(
        &harness,
        "cash-stale-amend-independent",
        OrderSide::Buy,
        true,
    );
    let next_id = next_order.client_order_id();
    native_submit(&harness, &next_order, None);
    tokio::time::timeout(Duration::from_secs(8), peer.submissions.written.notified())
        .await
        .expect("the second order reached the venue while recovery is unresolved");
    assert_eq!(peer.submissions.writes.lock().unwrap().len(), 2);
    assert!(!connected());
    tokio::time::timeout(
        Duration::from_secs(8),
        native_wait(&mut output, || {
            native_status(&harness, next_id) == OrderStatus::Submitted
        }),
    )
    .await
    .expect("the second order and its reservation reached the owner");

    peer.orders.lock().unwrap()["orders"][0] = amended["orders"][0].clone();
    let balance_stamp = peer.balance.lock().unwrap()["updated_ts"].as_u64().unwrap();
    peer.cutoff_gate.add_permits(1);
    let covering = tokio::time::timeout(Duration::from_secs(8), async {
        loop {
            match output.recv().await.unwrap() {
                event @ ExecutionEvent::Order(_) => AsyncRunner::handle_exec_event(event),
                event @ ExecutionEvent::Account(_) => break event,
                other => panic!("unexpected authoritative coverage event {other:?}"),
            }
        }
    })
    .await
    .expect("authoritative collection publishes Cash");
    assert!(
        matches!(&covering, ExecutionEvent::Account(cash) if cash.ts_event.as_seconds() == balance_stamp),
        "collection 5, expected Cash at {balance_stamp}, received {covering:?}"
    );
    assert_eq!(
        harness.cache().borrow().order(&id).unwrap().price(),
        Some(amended_price)
    );
    assert!(!connected());

    // The covering pass waits for its own Cash and the create ack is still
    // gated. A further cutoff even across a timer tick exposes queued feedback.
    let feedback = tokio::time::timeout(
        Duration::from_millis(1250),
        wait_until_cutoff_after(&peer, reads + 1),
    )
    .await;
    let trace = peer.scoped_positions.request_lines.lock().unwrap()[start..].to_vec();
    let collections = peer.cutoff_reads.load(Ordering::SeqCst) - reads;
    let gets = trace.iter().filter(|line| line.starts_with("GET ")).count();
    let balances = trace
        .iter()
        .filter(|line| line.starts_with("GET /portfolio/balance?subaccount=0&exchange_index=3 "))
        .count();
    let writes: Vec<_> = trace
        .iter()
        .filter(|line| !line.starts_with("GET "))
        .collect();
    let amendments = peer.changes.writes.lock().unwrap().len();
    eprintln!(
        "REST delayed amendment, Cash {cash_id} after independent collection 4, \
         {collections} incremental collections, {gets} GETs, {balances} balance GETs, \
         {amendments} total amendment writes, trace {trace:?}",
    );
    assert!(
        feedback.is_err() && (collections, gets, balances) == (1, 7, 0),
        "Cash {cash_id}, expected only the independent refresh, \
         received {collections} collections, {gets} GETs, {balances} balance GETs, {trace:?}"
    );
    assert_eq!(amendments, 1);
    assert_eq!(writes, ["POST /portfolio/events/orders HTTP/1.1"]);
    assert!(output.is_empty(), "Cash emitted a replacement publication");

    AsyncRunner::handle_exec_event(covering);
    peer.submissions.ack_gate.add_permits(1);
    peer.cutoff_gate
        .add_permits(tokio::sync::Semaphore::MAX_PERMITS);
    tokio::time::timeout(
        Duration::from_secs(8),
        native_wait(&mut output, || {
            connected() && native_status(&harness, next_id) == OrderStatus::Accepted
        }),
    )
    .await
    .expect("independent submission and authoritative amendment resolve");
    assert_eq!(peer.changes.writes.lock().unwrap().len(), 1);
    native_disconnect(&harness).await;
}

async fn cash_matrix_cutoff(peer: &Peer, phase: &str, iteration: usize) {
    let result = tokio::time::timeout(
        Duration::from_secs(8),
        wait_until_cutoff_after(peer, iteration - 1),
    )
    .await;
    assert!(
        result.is_ok() && peer.cutoff_reads.load(Ordering::SeqCst) == iteration,
        "{phase}, collection {iteration} cutoff: {:?}",
        peer.scoped_positions.request_lines.lock().unwrap(),
    );
}

async fn cash_matrix_release(
    peer: &Peer,
    output: &mut tokio::sync::mpsc::UnboundedReceiver<ExecutionEvent>,
    phase: &str,
    iteration: usize,
) -> ExecutionEvent {
    let stamp = peer.balance.lock().unwrap()["updated_ts"].as_u64().unwrap();
    peer.cutoff_gate.add_permits(1);
    let event = tokio::time::timeout(Duration::from_secs(8), output.recv()).await;
    assert!(
        matches!(&event, Ok(Some(ExecutionEvent::Account(cash))) if cash.ts_event.as_seconds() == stamp),
        "{phase}, collection {iteration} account for timestamp {stamp}: {event:?}, {:?}",
        peer.scoped_positions.request_lines.lock().unwrap(),
    );
    event.unwrap().unwrap()
}

async fn cash_matrix_submission_refresh(
    peer: &Peer,
    harness: &ExecutionHarness,
    output: &mut tokio::sync::mpsc::UnboundedReceiver<ExecutionEvent>,
    client_order_id: &str,
) {
    // A definitive rejection requests execution recovery and restores its own hold
    *peer.submissions.outcome.lock().unwrap() = "reject".into();
    let order = native_order(harness, client_order_id, OrderSide::Buy, true);
    peer.submissions.ack_gate.add_permits(1);
    native_submit(harness, &order, None);
    tokio::time::timeout(Duration::from_secs(8), async {
        native_wait(output, || {
            native_status(harness, order.client_order_id()) == OrderStatus::Rejected
        })
        .await;
        let cash = output.recv().await.unwrap();
        assert!(matches!(&cash, ExecutionEvent::Account(state) if !state.is_reported));
        AsyncRunner::handle_exec_event(cash);
    })
    .await
    .expect("rejected order and released hold reached the owner");
}

#[rstest]
#[case::cash_only("cash", false, 0)]
#[case::refresh_only("refresh", false, 1)]
#[case::cash_then_refresh("cash-first", false, 1)]
#[case::refresh_then_cash("refresh-first", false, 1)]
#[case::new_order_notice("notice", false, 1)]
#[case::parked_cash("cash", true, 0)]
#[case::parked_refresh("refresh", true, 1)]
#[case::parked_cash_and_refresh("refresh-first", true, 1)]
#[tokio::test]
async fn cash_recovery_counts_follow_the_independent_trigger(
    #[case] trigger: &str,
    #[case] park: bool,
    #[case] expected_additional: usize,
) {
    let peer = Peer::with_timeout(None, 10).await;
    {
        let mut limits = peer.limits.lock().unwrap();
        limits["usage_tier"] = "expert".into();
        limits["read"] = json!({"refill_rate": 1000, "bucket_capacity": 3000});
    }
    peer.cutoff_gate
        .forget_permits(peer.cutoff_gate.available_permits());
    peer.cutoff_gate.add_permits(1);
    let (harness, mut output, _data) =
        tokio::time::timeout(Duration::from_secs(10), native_consumer(&peer))
            .await
            .unwrap_or_else(|_| {
                panic!(
                    "opening, collection 1: {:?}",
                    peer.scoped_positions.request_lines.lock().unwrap()
                )
            });

    let earlier = ExecutionEvent::Account(
        harness
            .cache()
            .borrow()
            .account(&harness.account_id())
            .unwrap()
            .last_event()
            .unwrap(),
    );
    let order = native_order(&harness, "cash-ordinary", OrderSide::Buy, true);
    let id = order.client_order_id();
    peer.submissions.ack_gate.add_permits(1);
    native_submit(&harness, &order, None);
    tokio::time::timeout(
        Duration::from_secs(8),
        native_wait(&mut output, || {
            native_status(&harness, id) == OrderStatus::Accepted
        }),
    )
    .await
    .unwrap_or_else(|_| {
        panic!(
            "submission, collection 2: {:?}",
            peer.scoped_positions.request_lines.lock().unwrap()
        )
    });
    cash_matrix_cutoff(&peer, "submission coverage", 2).await;
    let due = cash_matrix_release(&peer, &mut output, "submission coverage", 2).await;
    let requests = peer.scoped_positions.request_lines.lock().unwrap().len();
    let refresh = || native_refresh(&harness);
    query_native_account(&harness);
    let connected = || {
        harness
            .exec_engine()
            .borrow()
            .get_client(&harness.client_id())
            .unwrap()
            .is_connected()
    };
    assert!(!connected());

    let mut iteration = 2;
    let mut extra_submissions = 0;
    if park {
        iteration += 1;
        cash_matrix_submission_refresh(&peer, &harness, &mut output, "cash-park-original").await;
        extra_submissions += 1;
        cash_matrix_cutoff(&peer, "park original", iteration).await;
    }
    // On the ordinary path, the older publication is observed while the exact
    // replacement remains due. On the parked path, Cash can finish the old pass.
    let cash = if park { due } else { earlier };
    match trigger {
        "cash" => AsyncRunner::handle_exec_event(cash),
        "refresh" => {
            if park {
                cash_matrix_submission_refresh(&peer, &harness, &mut output, "cash-park-follow-up")
                    .await;
                extra_submissions += 1;
            } else {
                refresh();
            }
        }
        "cash-first" => {
            AsyncRunner::handle_exec_event(cash);
            refresh();
        }
        "refresh-first" => {
            if park {
                cash_matrix_submission_refresh(&peer, &harness, &mut output, "cash-park-follow-up")
                    .await;
                extra_submissions += 1;
            } else {
                refresh();
            }
            AsyncRunner::handle_exec_event(cash);
        }
        "notice" => {
            AsyncRunner::handle_exec_event(cash);
            let mut notice = peer.orders.lock().unwrap()["orders"][0].clone();
            let updated: jiff::Timestamp = notice["last_update_time"]
                .as_str()
                .unwrap()
                .parse()
                .unwrap();
            notice["last_updated_ts_ms"] = updated.as_millisecond().into();
            *peer.notification.lock().unwrap() = Some(json!({"type": "user_order", "msg": notice}));
            peer.notification_ready.notify_one();
        }
        _ => unreachable!(),
    }
    if park && trigger != "refresh" {
        wait_until_async(|| async { connected() }, Duration::from_secs(5)).await;
    }
    let phase = [trigger, if park { "parked" } else { "ordinary" }].join(" ");
    if park {
        let _replacement =
            cash_matrix_release(&peer, &mut output, "original parked read", iteration).await;
    }
    for _ in 0..expected_additional {
        iteration += 1;
        cash_matrix_cutoff(&peer, &phase, iteration).await;
        let _replacement = cash_matrix_release(&peer, &mut output, &phase, iteration).await;
    }

    // Leave replacement Cash pending so the closed cutoff gate exposes any extra request.
    let extra = tokio::time::timeout(
        Duration::from_millis(1250),
        wait_until_cutoff_after(&peer, iteration),
    )
    .await;
    let full_trace = peer.scoped_positions.request_lines.lock().unwrap().clone();
    assert!(
        extra.is_err() && output.is_empty(),
        "{phase}, after collection {iteration}: {full_trace:?}"
    );
    let lines = &full_trace[requests..];
    let expected_collections = usize::from(park) + expected_additional;
    assert_eq!(
        lines
            .iter()
            .filter(|line| line.starts_with("GET /historical/cutoff "))
            .count(),
        expected_collections,
        "{phase}, collection {iteration}: {lines:?}"
    );
    assert_eq!(
        lines.iter().filter(|line| line.starts_with("GET /portfolio/balance?subaccount=0&exchange_index=3 ")).count(),
        0,
        "{phase}, collection {iteration}: {lines:?}"
    );
    let (gets, writes): (Vec<_>, Vec<_>) = lines.iter().partition(|line| line.starts_with("GET "));
    assert_eq!(gets.len(), expected_collections * 7, "{phase}: {gets:?}");
    assert_eq!(writes.len(), extra_submissions, "{phase}: {writes:?}");
    assert!(
        writes
            .iter()
            .all(|line| *line == "POST /portfolio/events/orders HTTP/1.1")
    );
    assert_eq!(
        peer.submissions.writes.lock().unwrap().len(),
        1 + extra_submissions
    );
    assert!(peer.changes.writes.lock().unwrap().is_empty());
    native_disconnect(&harness).await;
}

#[rstest]
#[case("partial")]
#[case("partial-ahead")]
#[case("partial-behind")]
#[tokio::test]
async fn native_decrease_partial_result_uses_acknowledged_authoritative_terms(#[case] mode: &str) {
    tokio::time::timeout(Duration::from_secs(78), async {
        let peer = Peer::with_timeout(None, 10).await;
        peer.submissions.ack_gate.add_permits(1);
        let (harness, mut output, _data) = native_consumer(&peer).await;
        let order = native_order(&harness, "native-partial-decrease", OrderSide::Buy, false);
        native_submit(&harness, &order, None);
        let id = order.client_order_id();
        native_wait(&mut output, || {
            native_status(&harness, id) == OrderStatus::Accepted
                && harness
                    .exec_engine()
                    .borrow()
                    .get_client(&harness.client_id())
                    .unwrap()
                    .is_connected()
        })
        .await;

        native_dispatch(native_reconnect(&harness, &mut output).await);
        native_wait(&mut output, || {
            let last = harness
                .cache()
                .borrow()
                .order(&id)
                .unwrap()
                .ts_last()
                .as_u64();
            nautilus_core::time::get_atomic_clock_realtime()
                .get_time_ns()
                .as_u64()
                > last + 2_000_000
        })
        .await;

        *peer.changes.mode.lock().unwrap() = mode.into();
        let cached = harness.cache().borrow().order(&id).unwrap().clone();
        native_modify(&harness, &cached, Some(Quantity::from("0.50")), None);
        peer.changes.written.notified().await;
        peer.changes.ack_gate.add_permits(1);

        let events = native_wait(&mut output, || {
            harness.cache().borrow().order(&id).unwrap().quantity() == Quantity::from("1.00")
                && harness
                    .exec_engine()
                    .borrow()
                    .get_client(&harness.client_id())
                    .unwrap()
                    .is_connected()
        })
        .await;

        assert_eq!(events.len(), 1);

        let OrderEventAny::Updated(updated) = &events[0] else {
            panic!("expected the actual decrease")
        };

        assert_eq!(updated.quantity, Quantity::from("1.00"));
        assert_eq!(updated.price, Some(Price::from("0.600000")));
        assert_eq!(updated.client_order_id, id);
        assert_eq!(updated.venue_order_id, Some(VenueOrderId::from("native-1")));
        assert_eq!(updated.account_id, Some(harness.account_id()));
        assert_eq!(native_status(&harness, id), OrderStatus::Accepted);
        assert_eq!(peer.changes.writes.lock().unwrap().len(), 1);
        native_disconnect(&harness).await;
    })
    .await
    .unwrap();
}

#[rstest]
#[case::amend(false)]
#[case::batch_cancel(true)]
#[tokio::test]
async fn native_change_dispatches_while_recovery_is_pending(#[case] batch: bool) {
    tokio::time::timeout(Duration::from_secs(95), async {
        let peer = Peer::with_timeout(None, 10).await;
        peer.submissions.ack_gate.add_permits(1);
        if batch {
            peer.batches.ack_gate.add_permits(1);
        } else {
            peer.changes.ack_gate.add_permits(1);
        }

        let (harness, mut output, _data) = native_consumer(&peer).await;
        let order = native_order(&harness, "preparation-recovery", OrderSide::Buy, false);
        let id = order.client_order_id();

        let connected = || {
            harness
                .exec_engine()
                .borrow()
                .get_client(&harness.client_id())
                .unwrap()
                .is_connected()
        };

        native_submit(&harness, &order, None);
        native_wait(&mut output, || {
            native_status(&harness, id) == OrderStatus::Accepted && connected()
        })
        .await;

        native_disconnect(&harness).await;
        native_dispatch(native_reconnect(&harness, &mut output).await);
        let cached = harness.cache().borrow().order(&id).unwrap().clone();
        let started = peer.cutoff_read.notified();
        peer.cutoff_gate
            .forget_permits(peer.cutoff_gate.available_permits());
        let mut notification =
            serde_json::from_str::<Value>(include_str!("../../test_data/websocket_messages.json"))
                .unwrap()["order_native"]
                .clone();
        notification["msg"]["ticker"] = bootstrap_instrument().id.symbol.as_str().into();
        *peer.notification.lock().unwrap() = Some(notification);
        peer.notification_ready.notify_one();
        started.await;
        wait_until_async(|| async { !connected() }, Duration::from_secs(5)).await;

        if batch {
            let written = peer.batches.written.notified();
            native_cancel_batch(&harness, std::slice::from_ref(&cached));
            written.await;
            assert_eq!(peer.batches.writes.lock().unwrap().len(), 1);
        } else {
            let written = peer.changes.written.notified();
            native_modify(&harness, &cached, None, Some(Price::from("0.500000")));
            written.await;
            assert_eq!(peer.changes.writes.lock().unwrap().len(), 1);
        }

        peer.cutoff_gate
            .add_permits(tokio::sync::Semaphore::MAX_PERMITS);

        let events = native_wait(&mut output, || {
            let current = harness.cache().borrow().order(&id).unwrap().clone();
            let changed = if batch {
                current.status() == OrderStatus::Canceled
            } else {
                current.price() == Some(Price::from("0.500000"))
            };

            changed && connected()
        })
        .await;

        assert_eq!(events.len(), 1);
        assert!(
            matches!(&events[0], OrderEventAny::Canceled(_) if batch)
                || matches!(&events[0], OrderEventAny::Updated(_) if !batch)
        );
        let current = harness.cache().borrow().order(&id).unwrap().clone();
        assert_eq!(current.quantity(), cached.quantity());
        assert_eq!(current.filled_qty(), cached.filled_qty());
        assert_eq!(current.venue_order_id(), cached.venue_order_id());
        native_disconnect(&harness).await;
    })
    .await
    .unwrap();
}

#[rstest]
#[case::success(false)]
#[case::venue_rejection(true)]
#[tokio::test]
async fn native_change_completed_commands_do_not_replay(#[case] rejected: bool) {
    tokio::time::timeout(Duration::from_secs(100), async {
        let peer = Peer::with_timeout(None, 10).await;
        peer.submissions.ack_gate.add_permits(1);
        let (harness, mut output, _data) = native_consumer(&peer).await;
        let order = native_order(&harness, "change-replay", OrderSide::Buy, false);
        let id = order.client_order_id();
        native_submit(&harness, &order, None);
        native_wait(&mut output, || {
            native_status(&harness, id) == OrderStatus::Accepted
                && harness
                    .exec_engine()
                    .borrow()
                    .get_client(&harness.client_id())
                    .unwrap()
                    .is_connected()
        })
        .await;

        let cached = harness.cache().borrow().order(&id).unwrap().clone();

        let command = ModifyOrder::new(
            cached.trader_id(),
            Some(harness.client_id()),
            cached.strategy_id(),
            cached.instrument_id(),
            id,
            cached.venue_order_id(),
            None,
            Some(Price::from("0.500000")),
            None,
            UUID4::new(),
            UnixNanos::default(),
            None,
            None,
        );

        if rejected {
            *peer.changes.mode.lock().unwrap() = "reject".into();
        }

        peer.changes.ack_gate.add_permits(1);
        harness
            .exec_engine()
            .borrow()
            .get_client(&harness.client_id())
            .unwrap()
            .modify_order(command.clone())
            .unwrap();
        peer.changes.written.notified().await;

        if rejected {
            loop {
                let event = output.recv().await.unwrap();
                let done = matches!(
                    &event,
                    ExecutionEvent::Order(OrderEventAny::ModifyRejected(_))
                );
                AsyncRunner::handle_exec_event(event);

                if done {
                    break;
                }
            }
        }

        native_wait(&mut output, || {
            harness.cache().borrow().order(&id).unwrap().price()
                == Some(Price::from(if rejected { "0.600000" } else { "0.500000" }))
                && harness
                    .exec_engine()
                    .borrow()
                    .get_client(&harness.client_id())
                    .unwrap()
                    .is_connected()
        })
        .await;

        native_disconnect(&harness).await;
        native_dispatch(native_reconnect(&harness, &mut output).await);
        *peer.changes.mode.lock().unwrap() = "success".into();
        peer.changes.ack_gate.add_permits(2);
        native_modify(&harness, &cached, None, Some(Price::from("0.400000")));
        native_wait(&mut output, || {
            harness.cache().borrow().order(&id).unwrap().price() == Some(Price::from("0.400000"))
                && harness
                    .exec_engine()
                    .borrow()
                    .get_client(&harness.client_id())
                    .unwrap()
                    .is_connected()
        })
        .await;

        harness
            .exec_engine()
            .borrow()
            .get_client(&harness.client_id())
            .unwrap()
            .modify_order(command)
            .unwrap();
        native_modify(&harness, &cached, None, Some(Price::from("0.300000")));
        let events = native_wait(&mut output, || {
            harness.cache().borrow().order(&id).unwrap().price() == Some(Price::from("0.300000"))
                && harness
                    .exec_engine()
                    .borrow()
                    .get_client(&harness.client_id())
                    .unwrap()
                    .is_connected()
        })
        .await;

        assert_eq!(events.len(), 1);
        assert!(matches!(events[0], OrderEventAny::Updated(_)));
        assert_eq!(peer.changes.writes.lock().unwrap().len(), 3);
        assert_eq!(native_status(&harness, id), OrderStatus::Accepted);
        native_disconnect(&harness).await;
    })
    .await
    .unwrap();
}

#[tokio::test]
#[allow(
    clippy::await_holding_refcell_ref,
    reason = "connect consumes accounts and queues order events until the client borrow ends"
)]
async fn native_connect_preserves_an_active_mutation() {
    tokio::time::timeout(Duration::from_secs(18), async {
        let peer = Peer::with_timeout(None, 10).await;
        peer.submissions.ack_gate.add_permits(1);
        let (harness, mut output, _data) = native_consumer(&peer).await;
        let order = native_order(&harness, "connect-mutation", OrderSide::Buy, false);
        let id = order.client_order_id();
        native_submit(&harness, &order, None);
        native_wait(&mut output, || {
            native_status(&harness, id) == OrderStatus::Accepted
                && harness
                    .exec_engine()
                    .borrow()
                    .get_client(&harness.client_id())
                    .unwrap()
                    .is_connected()
        })
        .await;

        let subscriptions = peer.subscriptions.lock().unwrap().clone();
        let cached = harness.cache().borrow().order(&id).unwrap().clone();
        native_modify(&harness, &cached, None, Some(Price::from("0.500000")));
        peer.changes.written.notified().await;
        assert!(
            !harness
                .exec_engine()
                .borrow()
                .get_client(&harness.client_id())
                .unwrap()
                .is_connected()
        );

        let queued = {
            let mut engine = harness.exec_engine().borrow_mut();
            let client = engine.get_client_adapter_mut(&harness.client_id()).unwrap();
            connect_consuming_accounts(client.as_mut(), &mut output).await
        };

        native_dispatch(queued);
        assert_eq!(*peer.subscriptions.lock().unwrap(), subscriptions);

        peer.changes.ack_gate.add_permits(1);
        native_wait(&mut output, || {
            harness.cache().borrow().order(&id).unwrap().price() == Some(Price::from("0.500000"))
                && harness
                    .exec_engine()
                    .borrow()
                    .get_client(&harness.client_id())
                    .unwrap()
                    .is_connected()
        })
        .await;

        assert_eq!(peer.changes.writes.lock().unwrap().len(), 1);
        assert_eq!(native_status(&harness, id), OrderStatus::Accepted);
        native_disconnect(&harness).await;
    })
    .await
    .unwrap();
}

#[rstest]
#[case::mapped("mapped", false)]
#[case::unknown_status("status", false)]
#[case::unknown_type("type", false)]
#[case::unknown_both("both", false)]
#[case::unknown_canceled_status("status", true)]
#[tokio::test]
async fn native_unknown_cancel_publishes_fills_before_resolution(
    #[case] classification: &str,
    #[case] zero_leaves: bool,
    #[values(OrderSide::Buy, OrderSide::Sell)] side: OrderSide,
) {
    tokio::time::timeout(Duration::from_secs(90), async {
        let peer = Peer::with_timeout(None, 10).await;
        peer.submissions.ack_gate.add_permits(1);
        let (harness, mut output, _data) = native_consumer(&peer).await;
        let order = native_order(&harness, "unknown-cancel-fill", side, false);
        let id = order.client_order_id();
        native_submit(&harness, &order, None);
        native_wait(&mut output, || {
            native_status(&harness, id) == OrderStatus::Accepted
                && harness
                    .exec_engine()
                    .borrow()
                    .get_client(&harness.client_id())
                    .unwrap()
                    .is_connected()
        })
        .await;

        *peer.changes.mode.lock().unwrap() = "unknown".into();
        let cached = harness.cache().borrow().order(&id).unwrap().clone();
        let original_balance = peer.balance.lock().unwrap().clone();
        let (response_sent, response_status) = tokio::sync::oneshot::channel();
        *peer.changes.response_status.lock().unwrap() = Some(response_sent);
        native_cancel(&harness, &cached);
        peer.changes.written.notified().await;
        peer.changes.ack_gate.add_permits(1);
        assert_eq!(response_status.await.unwrap(), 503);
        hold_maker_cutoff(&peer, &harness).await;
        let unresolved = finish_gated_recovery(&peer, &mut output).await;
        assert!(unresolved.is_empty());
        assert_eq!(native_status(&harness, id), OrderStatus::Accepted);
        assert!(!maker_ready(&harness));
        let cash = native_fill(&peer, "1.00", false);

        {
            let mut rows = peer.orders.lock().unwrap();
            let source = &mut rows["orders"][0];
            if matches!(classification, "status" | "both") {
                source["status"] = "new_status".into();
            }

            if matches!(classification, "type" | "both") {
                source["type"] = "new_type".into();
            }

            if zero_leaves {
                source["remaining_count_fp"] = "0.00".into();
            }
        }

        let events = finish_gated_recovery(&peer, &mut output).await;
        assert_eq!(maker_reservations(&harness).1, dec("1.0001") - cash);

        let current = harness.cache().borrow().order(&id).unwrap().clone();
        assert_eq!(current.status(), OrderStatus::PartiallyFilled);
        assert_eq!(current.quantity(), Quantity::from("1.25"));
        assert_eq!(current.leaves_qty(), Quantity::from("0.25"));
        assert_eq!(current.price(), Some(Price::from("0.600000")));
        let unsettled = if side == OrderSide::Buy {
            "0.6001"
        } else {
            "0.4001"
        };
        let working = if side == OrderSide::Buy {
            "0.1500"
        } else {
            "0.1000"
        };
        let balance = native_balance(&harness);
        assert_eq!(maker_reservations(&harness), (dec(working), dec(unsettled)));
        assert_eq!(balance.total.as_decimal(), dec("1.0001"));
        assert_eq!(balance.locked.as_decimal(), dec(working) + dec(unsettled));
        assert_eq!(
            balance.free.as_decimal(),
            dec("1.0001") - dec(working) - dec(unsettled)
        );
        assert_eq!(events.len(), 1);

        let OrderEventAny::Filled(fill) = &events[0] else {
            panic!("expected owned fill");
        };

        assert_eq!(fill.trader_id, cached.trader_id());
        assert_eq!(fill.strategy_id, cached.strategy_id());
        assert_eq!(fill.instrument_id, order.instrument_id());
        assert_eq!(fill.client_order_id, id);
        assert_eq!(Some(fill.venue_order_id), cached.venue_order_id());
        assert_eq!(fill.account_id, harness.account_id());
        assert_eq!(
            fill.trade_id,
            TradeId::from(
                peer.fills.lock().unwrap()["fills"][0]["fill_id"]
                    .as_str()
                    .unwrap()
            )
        );
        assert_eq!(fill.order_type, OrderType::Limit);
        assert_eq!(fill.order_side, side);
        assert_eq!(fill.last_qty, Quantity::from("1.00"));
        assert_eq!(fill.last_px, Price::from("0.600000"));
        assert_eq!(fill.currency, Currency::USD());
        assert_eq!(
            fill.commission,
            Some(Money::from_decimal_exact(dec("0.000100"), Currency::USD()).unwrap())
        );
        assert_eq!(fill.liquidity_side, LiquiditySide::Taker);
        assert_eq!(fill.position_id, None);
        assert!(!fill.reconciliation);
        assert!(!maker_ready(&harness));
        for _ in 0..2 {
            let replay = finish_gated_recovery(&peer, &mut output).await;
            assert!(replay.is_empty());
            assert_eq!(native_balance(&harness), balance);
            assert!(!maker_ready(&harness));
        }
        let signed = if side == OrderSide::Buy {
            "1.00"
        } else {
            "-1.00"
        };
        assert_maker_position(&harness, &order, signed);
        {
            let mut rows = peer.orders.lock().unwrap();
            rows["orders"][0]["type"] = "limit".into();
            rows["orders"][0]["status"] = "canceled".into();
            rows["orders"][0]["remaining_count_fp"] = "0.00".into();
            rows["orders"][0]["last_update_time"] = jiff::Timestamp::now().to_string().into();
        }

        peer.cutoff_gate
            .add_permits(tokio::sync::Semaphore::MAX_PERMITS);
        let terminal = native_wait(&mut output, || {
            native_status(&harness, id) == OrderStatus::Canceled
                && harness
                    .exec_engine()
                    .borrow()
                    .get_client(&harness.client_id())
                    .unwrap()
                    .is_connected()
        })
        .await;

        assert_eq!(terminal.len(), 1);
        assert!(matches!(terminal[0], OrderEventAny::Canceled(_)));
        assert_eq!(native_balance(&harness).total.as_decimal(), dec("1.0001"));
        assert_eq!(native_balance(&harness).locked.as_decimal(), dec(unsettled));
        let terminal_balance = native_balance(&harness);
        *peer.balance.lock().unwrap() = original_balance;
        replay_native_terminal(&harness, &mut output, &cached).await;
        assert_eq!(
            harness.cache().borrow().order(&id).unwrap().trade_ids(),
            vec![&fill.trade_id]
        );
        assert_maker_position(&harness, &order, signed);
        assert_eq!(native_balance(&harness), terminal_balance);
        assert_eq!(peer.changes.writes.lock().unwrap().len(), 1);
        native_disconnect(&harness).await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn native_cancel_not_found_recovers_first_fill_with_another_order_resting() {
    cancel_not_found_recovers_first_fill_with_another_order_resting(false).await;
}

#[rstest]
#[tokio::test]
async fn maker_cancel_404_recovers_fill_and_preserves_resting_order() {
    cancel_not_found_recovers_first_fill_with_another_order_resting(true).await;
}

async fn cancel_not_found_recovers_first_fill_with_another_order_resting(maker: bool) {
    use nautilus_model::events::OrderEventType::{Accepted, Filled, Submitted};

    tokio::time::timeout(Duration::from_secs(25), async {
        let peer = Peer::with_timeout(None, 10).await;
        peer.submissions.ack_gate.add_permits(2);
        let (harness, mut output, _data) = if maker {
            maker_consumer(&peer).await
        } else {
            native_consumer(&peer).await
        };

        let connected = || {
            harness
                .exec_engine()
                .borrow()
                .get_client(&harness.client_id())
                .unwrap()
                .is_connected()
        };

        let order = native_order_builder(&harness, "cancel-not-found", OrderSide::Buy)
            .quantity(Quantity::from("0.10"))
            .time_in_force(TimeInForce::Gtc)
            .post_only(maker)
            .build();
        let resting = native_order_builder(&harness, "still-resting", OrderSide::Buy)
            .quantity(Quantity::from("0.20"))
            .time_in_force(TimeInForce::Gtc)
            .post_only(maker)
            .build();
        let id = order.client_order_id();
        let resting_id = resting.client_order_id();
        let venue_id = VenueOrderId::from("native-1");
        let resting_venue_id = VenueOrderId::from("native-2");

        let observe = |event: &ExecutionEvent| {
            if maker {
                assert_no_maker_order_reports(event);
            }
        };
        let mut accepted_events = Vec::new();
        for order in [&order, &resting] {
            let id = order.client_order_id();
            native_submit(&harness, order, None);
            accepted_events.push(
                native_wait_observing(&mut output, observe, || {
                    native_status(&harness, id) == OrderStatus::Accepted && connected()
                })
                .await,
            );
        }

        // Hold a recovery collection while the cancel is dispatched
        let started = peer.cutoff_read.notified();
        peer.cutoff_gate
            .forget_permits(peer.cutoff_gate.available_permits());
        native_refresh(&harness);
        started.await;
        assert!(
            native_dispatch(std::iter::from_fn(|| output.try_recv().ok()).inspect(observe))
                .is_empty()
        );
        let held = native_balance(&harness);
        assert_eq!(held.locked.as_decimal(), dec("0.18"));
        if maker {
            assert_maker_cash(&harness, false, ["1.0001", "0.18", "0.8201"], "0.18", "0");
        }

        // With no prior position row, REST must supply opening authority for the first fill
        if !maker {
            native_fill_for_order(&peer, id.as_str(), "0.10", true);
        }
        *peer.changes.mode.lock().unwrap() = "not-found".into();
        let (response_sent, response_status) = tokio::sync::oneshot::channel();
        *peer.changes.response_status.lock().unwrap() = Some(response_sent);
        let cached = harness.cache().borrow().order(&id).unwrap().clone();
        native_cancel(&harness, &cached);
        peer.changes.written.notified().await;
        assert_change_wire(
            &peer.changes.writes.lock().unwrap()[0],
            "cancel",
            &cached,
            0,
        );
        assert!(!connected());
        let time = jiff::Timestamp::now();
        if maker {
            maker_fill_row(&peer, &order, "fill-a", "0.10", "executed", time);
            maker_snapshot(&peer, "0.10", "0.9401", ["0.06", "0.06", "0"], time);
        }
        peer.changes.ack_gate.add_permits(1);
        assert_eq!(response_status.await.unwrap(), 404);

        // The dispatched cancel does not discard the held pass that collected the fill
        let replay = peer.cutoff_read.notified();
        peer.cutoff_gate.add_permits(1);
        replay.await;
        let events =
            native_dispatch(std::iter::from_fn(|| output.try_recv().ok()).inspect(observe));

        let [OrderEventAny::Filled(fill)] = events.as_slice() else {
            panic!("expected one owned fill, received {events:?}");
        };

        assert_eq!(fill.trader_id, order.trader_id());
        assert_eq!(fill.strategy_id, order.strategy_id());
        assert_eq!(fill.instrument_id, order.instrument_id());
        assert_eq!(fill.client_order_id, id);
        assert_eq!(fill.venue_order_id, venue_id);
        assert_eq!(fill.account_id, harness.account_id());
        assert_eq!(fill.trade_id, TradeId::from("fill-a"));
        assert_eq!(fill.order_type, OrderType::Limit);
        assert_eq!(fill.order_side, OrderSide::Buy);
        assert_eq!(fill.last_qty, Quantity::from("0.10"));
        assert_eq!(fill.last_px, Price::from("0.600000"));
        assert_eq!(fill.currency, Currency::USD());
        if maker {
            assert_maker_fill(
                &events[0],
                OrderSide::Buy,
                "fill-a",
                ["0.10", "0.600000"],
                time,
            );
            accepted_events[0].extend(events.iter().cloned());
            assert_maker_events(
                &harness,
                &order,
                "native-1",
                &accepted_events[0],
                &[Submitted, Accepted, Filled],
            );
            assert_maker_events(
                &harness,
                &resting,
                "native-2",
                &accepted_events[1],
                &[Submitted, Accepted],
            );
        } else {
            assert_eq!(
                fill.commission,
                Some(Money::from_decimal_exact(dec("0.0001"), Currency::USD()).unwrap())
            );
            assert_eq!(fill.liquidity_side, LiquiditySide::Taker);
        }
        assert_eq!(fill.position_id, None);
        assert!(!fill.reconciliation);
        wait_until_async(|| async { connected() }, Duration::from_secs(5)).await;
        let balance = native_balance(&harness);
        if maker {
            assert_maker_cash(
                &harness,
                false,
                ["1.0001", "0.1800", "0.8201"],
                "0.1200",
                "0.0600",
            );
        } else {
            assert_maker_cash(
                &harness,
                false,
                ["1.0001", "0.1801", "0.8200"],
                "0.1200",
                "0.0601",
            );
        }

        {
            let cache = harness.cache().borrow();
            let filled = cache.order(&id).unwrap();
            assert_eq!(filled.status(), OrderStatus::Filled);
            assert_eq!(filled.filled_qty(), Quantity::from("0.10"));
            assert_eq!(filled.leaves_qty(), Quantity::from("0.00"));
            assert_eq!(filled.venue_order_id(), Some(venue_id));
            let resting = cache.order(&resting_id).unwrap();
            assert_eq!(resting.status(), OrderStatus::Accepted);
            assert_eq!(resting.leaves_qty(), Quantity::from("0.20"));
            assert_eq!(resting.venue_order_id(), Some(resting_venue_id));
            let positions = cache.positions_open_refs(
                None,
                Some(&order.instrument_id()),
                None,
                Some(&harness.account_id()),
                None,
            );
            assert_eq!(positions.len(), 1);
            assert_eq!(positions[0].strategy_id, order.strategy_id());
            assert_eq!(positions[0].signed_decimal_qty(), dec("0.10"));
        }

        // The position and account events fence the replay of the same REST snapshot
        peer.cutoff_gate.add_permits(1);
        let position = output.recv().await.unwrap();
        assert!(
            matches!(
                &position,
                ExecutionEvent::Report(ExecutionReport::Position(_))
            ),
            "{position:?}"
        );
        AsyncRunner::handle_exec_event(position);
        let account = output.recv().await.unwrap();
        assert!(
            matches!(&account, ExecutionEvent::Account(_)),
            "{account:?}"
        );
        AsyncRunner::handle_exec_event(account);
        wait_until_async(|| async { connected() }, Duration::from_secs(5)).await;
        assert_eq!(native_balance(&harness), balance);
        if maker {
            assert_maker_order(
                &harness,
                &order,
                "native-1",
                OrderStatus::Filled,
                ["0.60", "0.10", "0"],
                Some("fill-a"),
            );
            assert_maker_order(
                &harness,
                &resting,
                "native-2",
                OrderStatus::Accepted,
                ["0.60", "0", "0.20"],
                None,
            );
            assert_maker_position(&harness, &order, "0.10");
            assert_maker_cash(
                &harness,
                false,
                ["1.0001", "0.1800", "0.8201"],
                "0.1200",
                "0.0600",
            );
        }
        native_disconnect(&harness).await;
        assert!(output.is_empty());
        assert_eq!(peer.changes.writes.lock().unwrap().len(), 1);
        if maker {
            assert_maker_creates(&peer, &[&order, &resting]);
        }
    })
    .await
    .unwrap();
}

#[rstest]
#[case::submit("submit")]
#[case::amend("amend")]
#[case::decrease("decrease")]
#[case::cancel("cancel")]
#[tokio::test]
async fn single_write_rechecks_connection_after_admitted_discovery(#[case] operation: &str) {
    tokio::time::timeout(Duration::from_secs(105), async {
        let peer = Peer::with_timeout(None, 15).await;
        peer.balance.lock().unwrap()["balance_dollars"] = "3.0001".into();
        peer.limits.lock().unwrap()["read"]["refill_rate"] = 10000.into();
        peer.limits.lock().unwrap()["read"]["bucket_capacity"] = 20000.into();
        peer.costs.lock().unwrap()["default_cost"] = 23.into();
        peer.limits.lock().unwrap()["write"]["refill_rate"] = 1.into();
        peer.limits.lock().unwrap()["write"]["bucket_capacity"] = 23.into();
        peer.submissions.ack_gate.add_permits(2);
        peer.changes.ack_gate.add_permits(1);
        let (harness, mut output, _data) = native_consumer(&peer).await;
        let order = native_order(&harness, "dispatch-original", OrderSide::Buy, false);
        native_submit(&harness, &order, None);
        native_wait(&mut output, || {
            native_status(&harness, order.client_order_id()) == OrderStatus::Accepted
                && harness.exec_engine().borrow().get_client(&harness.client_id()).unwrap().is_connected()
        }).await;

        let cached = harness.cache().borrow().order(&order.client_order_id()).unwrap().clone();
        let _ = peer.submissions.written.notified().now_or_never();

        let transport = KalshiDataClientConfig {
            api_key_id: peer.config.api_key_id.clone(),
            private_key: peer.config.private_key.clone(),
            base_url_http: peer.config.base_url_http.clone(),
            http_timeout_secs: 15,
            ..Default::default()
        };

        let http = KalshiHttpClient::new_authenticated(&transport).unwrap();
        peer.limits.lock().unwrap()["grants"][0]["expires_ts"] =
            (jiff::Timestamp::now().as_second() + 3).into();
        http.get_account_limits().await.unwrap();
        peer.limits.lock().unwrap()["grants"][0]["expires_ts"] = Value::Null;
        let _ = peer.limits_read.notified().now_or_never();
        let discovery = Arc::clone(&peer.limits_gate).acquire_owned().await.unwrap();
        let probe = native_order(&harness, "dispatch-probe", OrderSide::Buy, false);
        let mut command_id = None;

        if operation == "submit" {
            native_submit(&harness, &probe, None);
        } else if operation == "amend" {
            command_id = Some(native_modify(&harness, &cached, None, Some(Price::from("0.500000"))));
        }

        if operation == "decrease" {
            command_id = Some(native_modify(&harness, &cached, Some(Quantity::from("1.00")), None));
        } else if operation == "cancel" {
            command_id = Some(native_cancel(&harness, &cached));
        }

        if operation == "submit" {
            native_wait(&mut output, || native_status(&harness, probe.client_order_id()) == OrderStatus::Submitted).await;
        } else {
            wait_until_async(|| async {
                !harness.exec_engine().borrow().get_client(&harness.client_id()).unwrap().is_connected()
            }, Duration::from_secs(10)).await;
        }

        peer.limits_read.notified().await;
        assert_eq!(peer.submissions.writes.lock().unwrap().len(), 1);
        assert_eq!(peer.changes.writes.lock().unwrap().len(), 0);
        let subscriptions = peer.subscriptions.lock().unwrap().len();
        *peer.notification.lock().unwrap() = Some(json!({"type":"disconnect"}));
        peer.notification_ready.notify_one();
        wait_until_async(
            || async { peer.notification.lock().unwrap().is_none() },
            Duration::from_secs(10),
        )
        .await;
        {
            let mut engine = harness.exec_engine().borrow_mut();
            let client = engine.get_client_adapter_mut(&harness.client_id()).unwrap();
            client.stop().unwrap();
        }

        drop(discovery);
        let mut recovery = native_reconnect(&harness, &mut output).await.into_iter();
        assert!(peer.subscriptions.lock().unwrap().len() > subscriptions);

        let outcome = loop {
            let event = if let Some(event) = recovery.next() {
                event
            } else {
                tokio::select! {
                    () = peer.submissions.written.notified() => panic!("Invalidated submission reached the venue"),
                    () = peer.changes.written.notified() => panic!("Invalidated change reached the venue"),
                    event = output.recv() => event.unwrap(),
                }
            };

            let outcome = match &event {
                ExecutionEvent::Order(event) => match event {
                    OrderEventAny::Rejected(_) if operation == "submit" => Some(event.clone()),
                    OrderEventAny::ModifyDenied(_) if matches!(operation, "amend" | "decrease") => Some(event.clone()),
                    OrderEventAny::CancelDenied(_) if operation == "cancel" => Some(event.clone()),
                    _ => None,
                },
                _ => None,
            };

            AsyncRunner::handle_exec_event(event);

            if let Some(outcome) = outcome { break outcome; }
        };

        assert_eq!(outcome.client_order_id(), if operation == "submit" { probe.client_order_id() } else { cached.client_order_id() });

        let outcome = outcome.into_boxed();
        assert_eq!(outcome.reason().unwrap().as_str(), if operation == "submit" { "Order was not sent" } else { "VALIDATION_FAILED: Order was not sent" });

        if let Some(command_id) = command_id {
            assert_eq!(outcome.causation_id(), Some(command_id));
        }

        assert_eq!(peer.submissions.writes.lock().unwrap().len(), 1);
        assert_eq!(peer.changes.writes.lock().unwrap().len(), 0);
        native_disconnect(&harness).await;
    }).await.unwrap();
}

struct BatchPeer {
    writes: Mutex<Vec<(String, Value)>>,
    mode: Mutex<String>,
    written: tokio::sync::Notify,
    ack_gate: Arc<tokio::sync::Semaphore>,
    body_gate: Arc<tokio::sync::Semaphore>,
}

impl BatchPeer {
    async fn respond(
        &self,
        mut stream: tokio::net::TcpStream,
        headers: &str,
        fixtures: &Value,
        orders: &Mutex<Value>,
        subaccount: u32,
    ) {
        let target = headers.lines().next().unwrap().to_owned();

        let length = headers
            .lines()
            .find_map(|line| {
                line.to_ascii_lowercase()
                    .strip_prefix("content-length:")
                    .map(|value| value.trim().parse::<usize>().unwrap())
            })
            .unwrap();

        let mut body = vec![0; length];
        stream.read_exact(&mut body).await.unwrap();
        let request: Value = serde_json::from_slice(&body).unwrap();

        let sequence = {
            let mut writes = self.writes.lock().unwrap();
            writes.push((target.clone(), request.clone()));
            writes.len()
        };

        let mode = self.mode.lock().unwrap().clone();
        let mut results = Vec::new();

        for (index, child) in request["orders"].as_array().unwrap().iter().enumerate() {
            assert_eq!(child["exchange_index"], 3);
            assert_eq!(child["subaccount"], subaccount);

            let result = if target.starts_with("POST ") {
                Self::create(child, fixtures, orders, &mode, sequence, index)
            } else {
                assert!(target.starts_with("DELETE "));
                Self::cancel(child, orders, &mode, index)
            };

            results.push(result);
        }

        match mode.as_str() {
            "reordered" => results.reverse(),
            "missing" => {
                results.pop();
            }
            "duplicate" => {
                results[1] = results[0].clone();
            }
            "venue-duplicate" => {
                results[0]["order_id"] = results[1]["order_id"].clone();
            }
            _ => {}
        }

        let (status, body) = if mode == "whole-reject" {
            (400, fixtures["reject_batch"].to_string())
        } else if mode == "rate-limited-delayed" {
            (429, "{}".to_string())
        } else if matches!(mode.as_str(), "lost" | "unknown" | "partial-unknown") {
            (503, fixtures["error"].to_string())
        } else {
            (200, json!({"orders":results}).to_string())
        };

        self.written.notify_one();
        let gate = Arc::clone(&self.ack_gate);
        let body_gate = Arc::clone(&self.body_gate);
        let delayed = mode == "rate-limited-delayed";

        tokio::spawn(async move {
            let permit = gate.acquire().await.unwrap();
            permit.forget();
            let headers = format!(
                "HTTP/1.1 {status} Response\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            );

            if delayed {
                // Send the 429 headers, then hold the body back until the test
                // releases it: both rejections must come from the headers alone.
                let _ = stream.write_all(headers.as_bytes()).await;
                let _body_permit = body_gate.acquire().await.unwrap();
                let _ = stream.write_all(body.as_bytes()).await;
                return;
            }

            let response = headers + &body;
            let _ = stream.write_all(response.as_bytes()).await;
        });
    }

    fn create(
        child: &Value,
        fixtures: &Value,
        orders: &Mutex<Value>,
        mode: &str,
        sequence: usize,
        index: usize,
    ) -> Value {
        if matches!(
            mode,
            "permission_denied" | "duplicate_client_order_id" | "not_found" | "error-identity"
        ) {
            let code = if mode == "error-identity" {
                "post_only_cross"
            } else {
                mode
            };

            let mut result =
                json!({"client_order_id":child["client_order_id"], "error":{"code":code}});

            if mode == "error-identity" {
                result["order_id"] = "unconfirmed-order".into();
            }

            return result;
        }

        if index == 1 {
            match mode {
                "reject" => {
                    return json!({"client_order_id":child["client_order_id"],"error":{"code":"post_only_cross","message":"Would cross"}});
                }
                "reject-details" => {
                    return json!({"client_order_id":child["client_order_id"],"error":fixtures["reject_post_only"],"ts_ms":null});
                }
                "reject-invalid" => {
                    let mut error = fixtures["reject_post_only"].clone();
                    error["details"] = "invalid quantity".into();
                    return json!({"client_order_id":child["client_order_id"],"error":error,"ts_ms":null});
                }
                _ => {}
            }
        }

        SubmissionPeer::create(
            child,
            fixtures,
            orders,
            if matches!(mode, "unknown" | "whole-reject" | "rate-limited-delayed")
                || mode == "partial-unknown" && index > 0
            {
                "unknown"
            } else {
                "resting"
            },
            &format!("batch-{sequence}-{index}"),
        )
    }

    fn cancel(child: &Value, orders: &Mutex<Value>, mode: &str, index: usize) -> Value {
        let mut rows = orders.lock().unwrap();
        let source = rows["orders"]
            .as_array_mut()
            .unwrap()
            .iter_mut()
            .find(|row| row["order_id"] == child["order_id"])
            .unwrap();
        let now = MutationPeer::timestamp(source, "success");
        let mut result = json!({"order_id":child["order_id"],"client_order_id":source["client_order_id"],"reduced_by":source["remaining_count_fp"],"ts_ms":now.as_millisecond()});

        if matches!(
            mode,
            "permission_denied" | "duplicate_client_order_id" | "not_found"
        ) {
            return json!({"order_id":child["order_id"], "client_order_id":null, "ts_ms":null, "reduced_by":"0.00", "error":{"code":mode}});
        }

        if matches!(mode, "reject" | "reject-null") && index == 1 {
            if mode == "reject-null" {
                result["client_order_id"] = Value::Null;
            }

            result["reduced_by"] = "0.00".into();
            result.as_object_mut().unwrap().remove("ts_ms");
            result["error"] =
                serde_json::from_str::<Value>(include_str!("../../test_data/rest_responses.json"))
                    .unwrap()["reject_cancel"]
                    .clone();
        } else if !matches!(mode, "unknown" | "whole-reject")
            && (mode != "partial-unknown" || index == 0)
        {
            source["remaining_count_fp"] = "0.00".into();
            source["status"] = "canceled".into();
            source["last_update_time"] = now.to_string().into();
        }

        result
    }
}

fn native_list(harness: &ExecutionHarness, orders: &[OrderAny]) {
    use nautilus_common::messages::execution::SubmitOrderList;
    use nautilus_model::{events::OrderInitialized, orders::OrderList};

    let mut children = orders.to_vec();
    for child in &mut children {
        child.set_order_list_id("BATCH-LIST".into());
    }

    let orders = children.as_slice();

    let list = OrderList::new(
        "BATCH-LIST".into(),
        orders[0].instrument_id(),
        orders[0].strategy_id(),
        orders.iter().map(Order::client_order_id).collect(),
        UnixNanos::default(),
    );

    let cmd = SubmitOrderList::new(
        harness.trader_id(),
        Some(harness.client_id()),
        orders[0].strategy_id(),
        list,
        orders.iter().map(OrderInitialized::from).collect(),
        None,
        None,
        None,
        UUID4::new(),
        UnixNanos::default(),
        None,
    );

    for order in orders {
        harness
            .cache()
            .borrow_mut()
            .add_order(order.clone(), None, Some(harness.client_id()), false)
            .unwrap();
    }

    harness
        .exec_engine()
        .borrow()
        .get_client(&harness.client_id())
        .unwrap()
        .submit_order_list(cmd)
        .unwrap();
}

fn native_cancel_batch(harness: &ExecutionHarness, orders: &[OrderAny]) -> BatchCancelOrders {
    let cancels = orders
        .iter()
        .map(|order| {
            CancelOrder::new(
                order.trader_id(),
                Some(harness.client_id()),
                order.strategy_id(),
                order.instrument_id(),
                order.client_order_id(),
                order.venue_order_id(),
                UUID4::new(),
                UnixNanos::default(),
                None,
                None,
            )
        })
        .collect();

    let cmd = BatchCancelOrders::new(
        harness.trader_id(),
        Some(harness.client_id()),
        orders[0].strategy_id(),
        orders[0].instrument_id(),
        cancels,
        UUID4::new(),
        UnixNanos::default(),
        None,
        None,
    );

    for (index, order) in orders.iter().enumerate() {
        let cached = harness
            .cache()
            .borrow()
            .order(&order.client_order_id())
            .unwrap()
            .clone();

        if cached.is_closed() {
            continue;
        }

        let mut pending = OrderPendingCancel::new(
            cached.trader_id(),
            cached.strategy_id(),
            cached.instrument_id(),
            cached.client_order_id(),
            cached.account_id(),
            UUID4::new(),
            cached.ts_last(),
            cached.ts_last(),
            false,
            cached.venue_order_id(),
        );

        pending.causation_id = Some(cmd.cancels[index].command_id);
        AsyncRunner::handle_exec_event(ExecutionEvent::Order(OrderEventAny::PendingCancel(
            pending,
        )));
    }

    harness
        .exec_engine()
        .borrow()
        .get_client(&harness.client_id())
        .unwrap()
        .batch_cancel_orders(cmd.clone())
        .unwrap();
    cmd
}

#[rstest]
#[case("success", 0)]
#[case("reordered", 0)]
#[case("missing", 0)]
#[case("duplicate", 0)]
#[case("lost", 0)]
#[case("venue-duplicate", 0)]
#[case("reject", 0)]
#[case("reject-details", 0)]
#[case("reject-invalid", 0)]
#[case("reordered", 7)]
#[tokio::test]
async fn native_batch_list_correlates_each_child_and_recovers(
    #[case] mode: &str,
    #[case] subaccount: u32,
) {
    tokio::time::timeout(Duration::from_secs(15), async {
        let peer = Peer::with_scope(None, 2, subaccount).await;
        peer.balance.lock().unwrap()["balance_dollars"] = "10.0001".into();
        *peer.batches.mode.lock().unwrap() = mode.into();
        peer.batches.ack_gate.add_permits(1);
        let (harness, mut output, _data) = native_consumer(&peer).await;
        let orders: Vec<_> = (0..3)
            .map(|i| {
                native_order_builder(&harness, &format!("list-{i}"), OrderSide::Buy)
                    .quantity(Quantity::from(format!("0.{}", i + 1).as_str()))
                    .post_only(true)
                    .build()
            })
            .collect();

        native_list(&harness, &orders);
        let events = native_wait(&mut output, || {
            orders.iter().enumerate().all(|(i, order)| {
                native_status(&harness, order.client_order_id())
                    == if mode.starts_with("reject") && i == 1 {
                        OrderStatus::Rejected
                    } else {
                        OrderStatus::Accepted
                    }
            }) && harness
                .exec_engine()
                .borrow()
                .get_client(&harness.client_id())
                .unwrap()
                .is_connected()
        })
        .await;

        let writes = peer.batches.writes.lock().unwrap().clone();
        assert_eq!(writes.len(), 1);
        assert!(
            writes[0]
                .0
                .starts_with("POST /portfolio/events/orders/batched ")
        );
        assert_eq!(writes[0].1["orders"].as_array().unwrap().len(), 3);
        assert_eq!(
            events
                .iter()
                .filter(|event| matches!(event, OrderEventAny::Submitted(_)))
                .count(),
            3
        );

        let rejections: Vec<_> = events
            .iter()
            .filter_map(|event| match event {
                OrderEventAny::Rejected(event) => Some(event),
                _ => None,
            })
            .collect();

        let expected = match mode {
            "reject-invalid" => ("Invalid order", false),
            _ => ("Post-only order would cross", true),
        };

        assert_eq!(rejections.len(), usize::from(mode.starts_with("reject")));

        for rejection in rejections {
            assert_eq!(rejection.client_order_id, orders[1].client_order_id());
            assert_eq!(rejection.reason.as_str(), expected.0);
            assert_eq!(rejection.due_post_only, expected.1);
        }

        for (i, order) in orders.iter().enumerate() {
            let count = ["0.1", "0.2", "0.3"][i];

            let mut expected_request =
                serde_json::from_str::<Value>(include_str!("../../test_data/rest_requests.json"))
                    .unwrap()["native_batch_create"]
                    .clone();
            expected_request["subaccount"] = subaccount.into();
            expected_request["ticker"] = serde_json::json!(order.instrument_id().symbol.as_str());
            expected_request["count"] = serde_json::json!(count);
            expected_request["client_order_id"] =
                serde_json::json!(order.client_order_id().as_str());

            assert_eq!(writes[0].1["orders"][i], expected_request);
            let cache = harness.cache().borrow();
            let cached = cache.order(&order.client_order_id()).unwrap();
            assert_eq!(cached.quantity(), order.quantity());
            assert_eq!(cached.price(), order.price());
            assert!(cached.is_post_only());
            assert_eq!(cached.filled_qty(), Quantity::from("0.00"));

            if mode.starts_with("reject") && i == 1 {
                assert_eq!(cached.venue_order_id(), None);
            } else {
                assert_eq!(
                    cached.venue_order_id(),
                    Some(VenueOrderId::from(format!("batch-1-{i}").as_str()))
                );
            }
        }

        native_disconnect(&harness).await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn batch_submit_429_keeps_both_children_outstanding_and_admission_closed() {
    tokio::time::timeout(Duration::from_secs(20), async {
        let peer = Peer::with_scope(None, 2, 0).await;
        peer.balance.lock().unwrap()["balance_dollars"] = "10.0001".into();
        *peer.batches.mode.lock().unwrap() = "rate-limited-delayed".into();
        let (harness, mut output, _data) = native_consumer(&peer).await;

        let connected = || {
            harness
                .exec_engine()
                .borrow()
                .get_client(&harness.client_id())
                .unwrap()
                .is_connected()
        };

        assert!(connected());

        let orders: Vec<_> = (0..2)
            .map(|i| {
                native_order_builder(&harness, &format!("batch-429-{i}"), OrderSide::Buy)
                    .quantity(Quantity::from(format!("0.{}", i + 1).as_str()))
                    .post_only(true)
                    .build()
            })
            .collect();

        peer.cutoff_gate
            .forget_permits(peer.cutoff_gate.available_permits());
        native_list(&harness, &orders);
        peer.batches.written.notified().await;
        assert!(!connected());
        native_wait(&mut output, || {
            orders.iter().all(|order| {
                native_status(&harness, order.client_order_id()) == OrderStatus::Submitted
            }) && native_balance(&harness).locked.as_decimal() == dec("0.18")
        })
        .await;

        peer.batches.ack_gate.add_permits(1);

        // Headers alone must not reject either child or release the reserved cash.
        // Design:72, root 5. KNOWLEDGE sections 2 and 4: a write 429 is unknown.
        let opened = std::time::Instant::now();
        while opened.elapsed() < Duration::from_secs(1) {
            while let Ok(event) = output.try_recv() {
                assert!(
                    !matches!(event, ExecutionEvent::Order(OrderEventAny::Rejected(_))),
                    "HTTP 429 must not emit OrderRejected"
                );
                AsyncRunner::handle_exec_event(event);
            }
            assert!(orders.iter().all(|order| {
                native_status(&harness, order.client_order_id()) == OrderStatus::Submitted
            }));
            assert_eq!(native_balance(&harness).locked.as_decimal(), dec("0.18"));
            assert!(!connected());
            tokio::time::sleep(Duration::from_millis(50)).await;
        }

        // An empty venue order array is not coverage. Admission stays closed.
        // Design:70, root 5. The old reopening observation is now a failure.
        peer.cutoff_gate.add_permits(64);
        let reopened = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                while let Ok(event) = output.try_recv() {
                    assert!(
                        !matches!(event, ExecutionEvent::Order(OrderEventAny::Rejected(_))),
                        "HTTP 429 must not emit OrderRejected"
                    );
                    AsyncRunner::handle_exec_event(event);
                }
                if connected() {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await;
        assert!(
            reopened.is_err(),
            "empty venue orders must not reopen admission"
        );

        peer.batches.body_gate.add_permits(1);
        tokio::time::sleep(Duration::from_millis(200)).await;
        while let Ok(event) = output.try_recv() {
            assert!(
                !matches!(event, ExecutionEvent::Order(OrderEventAny::Rejected(_))),
                "HTTP 429 must not emit OrderRejected"
            );
            AsyncRunner::handle_exec_event(event);
        }

        let writes = peer.batches.writes.lock().unwrap().clone();
        assert_eq!(writes.len(), 1);
        assert!(
            writes[0]
                .0
                .starts_with("POST /portfolio/events/orders/batched ")
        );
        assert_eq!(writes[0].1["orders"].as_array().unwrap().len(), 2);
        assert_eq!(peer.orders.lock().unwrap()["orders"], json!([]));
        assert!(!connected());
        assert_eq!(native_balance(&harness).locked.as_decimal(), dec("0.18"));
        for order in &orders {
            assert_eq!(
                native_status(&harness, order.client_order_id()),
                OrderStatus::Submitted
            );
        }
        peer.cutoff_gate.add_permits(8);
        native_disconnect(&harness).await;
    })
    .await
    .unwrap();
}

#[rstest]
#[tokio::test]
async fn native_batch_cancel_skips_closed_children(#[values(false, true)] closed_first: bool) {
    tokio::time::timeout(Duration::from_secs(35), async {
        let peer = Peer::with_timeout(None, 10).await;
        peer.batches.ack_gate.add_permits(2);
        peer.changes.ack_gate.add_permits(1);
        let (harness, mut output, _data) = native_consumer(&peer).await;
        let orders: Vec<_> = (0..2)
            .map(|i| {
                native_order_builder(&harness, &format!("mixed-cancel-{i}"), OrderSide::Buy)
                    .quantity(Quantity::from("0.10"))
                    .build()
            })
            .collect();

        native_list(&harness, &orders);
        native_wait(&mut output, || {
            orders.iter().all(|order| {
                native_status(&harness, order.client_order_id()) == OrderStatus::Accepted
            }) && harness
                .exec_engine()
                .borrow()
                .get_client(&harness.client_id())
                .unwrap()
                .is_connected()
        })
        .await;

        let closed_index = usize::from(!closed_first);
        let closed_id = orders[closed_index].client_order_id();
        let open_id = orders[1 - closed_index].client_order_id();
        let accepted = harness.cache().borrow().order(&closed_id).unwrap().clone();
        native_cancel(&harness, &accepted);
        native_wait(&mut output, || {
            native_status(&harness, closed_id) == OrderStatus::Canceled
                && harness
                    .exec_engine()
                    .borrow()
                    .get_client(&harness.client_id())
                    .unwrap()
                    .is_connected()
        })
        .await;

        let closed = harness.cache().borrow().order(&closed_id).unwrap().clone();
        native_cancel_batch(&harness, &orders);
        let events = native_wait(&mut output, || {
            native_status(&harness, open_id) == OrderStatus::Canceled
                && harness
                    .exec_engine()
                    .borrow()
                    .get_client(&harness.client_id())
                    .unwrap()
                    .is_connected()
        })
        .await;

        assert_eq!(events.len(), 1);
        assert!(
            matches!(&events[0], OrderEventAny::Canceled(event) if event.client_order_id == open_id)
        );
        let writes = peer.batches.writes.lock().unwrap().clone();
        assert_eq!(writes.len(), 2);
        assert!(
            writes[1]
                .0
                .starts_with("DELETE /portfolio/events/orders/batched ")
        );
        assert_eq!(
            writes[1].1,
            json!({"orders": [{
                "order_id": format!("batch-1-{}", 1 - closed_index),
                "subaccount": 0,
                "exchange_index": 3,
                "market_ticker": harness.instrument_id().symbol.as_str()
            }]})
        );
        assert_eq!(peer.changes.writes.lock().unwrap().len(), 1);
        let cached_closed = harness.cache().borrow().order(&closed_id).unwrap().clone();
        assert_eq!(cached_closed.events(), closed.events());
        let cached_open = harness.cache().borrow().order(&open_id).unwrap().clone();
        assert_eq!(cached_open.status(), OrderStatus::Canceled);
        assert!(!cached_open.has_pending_cancel_command());
        assert_eq!(native_balance(&harness).total.as_decimal(), dec("1.0001"));
        assert_eq!(native_balance(&harness).locked.as_decimal(), Decimal::ZERO);
        assert_eq!(native_balance(&harness).free.as_decimal(), dec("1.0001"));
        native_disconnect(&harness).await;
    })
    .await
    .unwrap();
}

#[rstest]
#[case("success", 0)]
#[case("reordered", 0)]
#[case("missing", 0)]
#[case("duplicate", 0)]
#[case("lost", 0)]
#[case("reject", 0)]
#[case("reject-null", 0)]
#[case("reordered", 7)]
#[tokio::test]
async fn native_batch_cancel_correlates_each_child_and_recovers(
    #[case] mode: &str,
    #[case] subaccount: u32,
) {
    tokio::time::timeout(Duration::from_secs(25), async {
        let peer = Peer::with_scope(None, 2, subaccount).await;
        peer.balance.lock().unwrap()["balance_dollars"] = "10.0001".into();
        peer.batches.ack_gate.add_permits(2);
        let (harness, mut output, _data) = native_consumer(&peer).await;
        let orders: Vec<_> = (0..3)
            .map(|i| {
                native_order_builder(&harness, &format!("cancel-{i}"), OrderSide::Buy)
                    .quantity(Quantity::from(format!("0.{}", i + 1).as_str()))
                    .build()
            })
            .collect();

        native_list(&harness, &orders);
        native_wait(&mut output, || {
            orders.iter().all(|order| {
                native_status(&harness, order.client_order_id()) == OrderStatus::Accepted
            }) && harness
                .exec_engine()
                .borrow()
                .get_client(&harness.client_id())
                .unwrap()
                .is_connected()
        })
        .await;

        *peer.batches.mode.lock().unwrap() = mode.into();
        native_cancel_batch(&harness, &orders);
        let events = native_wait(&mut output, || {
            orders.iter().enumerate().all(|(i, order)| {
                native_status(&harness, order.client_order_id())
                    == if matches!(mode, "reject" | "reject-null") && i == 1 {
                        OrderStatus::Accepted
                    } else {
                        OrderStatus::Canceled
                    }
            }) && harness
                .exec_engine()
                .borrow()
                .get_client(&harness.client_id())
                .unwrap()
                .is_connected()
        })
        .await;

        let writes = peer.batches.writes.lock().unwrap().clone();
        assert_eq!(writes.len(), 2);
        assert!(
            writes[1]
                .0
                .starts_with("DELETE /portfolio/events/orders/batched ")
        );

        for (i, child) in writes[1].1["orders"].as_array().unwrap().iter().enumerate() {
            assert_eq!(child["order_id"], format!("batch-1-{i}"));
            assert_eq!(child["subaccount"], subaccount);
            assert_eq!(child["exchange_index"], 3);
            assert_eq!(
                child["market_ticker"],
                harness.instrument_id().symbol.as_str()
            );
        }

        assert_eq!(
            events
                .iter()
                .filter(|event| matches!(event, OrderEventAny::Canceled(_)))
                .count(),
            if matches!(mode, "reject" | "reject-null") {
                2
            } else {
                3
            }
        );
        assert_eq!(
            events
                .iter()
                .filter(|event| matches!(event, OrderEventAny::CancelRejected(_)))
                .count(),
            usize::from(matches!(mode, "reject" | "reject-null"))
        );
        assert_eq!(
            native_balance(&harness).locked.as_decimal(),
            if matches!(mode, "reject" | "reject-null") {
                dec("0.12")
            } else {
                Decimal::ZERO
            }
        );
        native_disconnect(&harness).await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn native_batch_chunks_by_weighted_capacity() {
    tokio::time::timeout(Duration::from_secs(45), async {
        let peer = Peer::new(None).await;
        peer.balance.lock().unwrap()["balance_dollars"] = "10.0001".into();
        peer.limits.lock().unwrap()["write"]["bucket_capacity"] = 33.into();
        let fixtures: Value =
            serde_json::from_str(include_str!("../../test_data/rest_responses.json")).unwrap();

        let costs = [
            fixtures["batch_create_cost"].clone(),
            fixtures["batch_cancel_cost"].clone(),
        ];

        peer.costs.lock().unwrap()["endpoint_costs"]
            .as_array_mut()
            .unwrap()
            .extend(costs);
        peer.batches.ack_gate.add_permits(6);
        let (harness, mut output, _data) = native_consumer(&peer).await;
        let orders: Vec<_> = (0..5)
            .map(|i| {
                native_order_builder(&harness, &format!("chunk-{i}"), OrderSide::Buy)
                    .quantity(Quantity::from("0.10"))
                    .build()
            })
            .collect();

        native_list(&harness, &orders);
        native_wait(&mut output, || {
            let ready = harness
                .exec_engine()
                .borrow()
                .get_client(&harness.client_id())
                .unwrap()
                .is_connected();
            orders.iter().all(|order| {
                native_status(&harness, order.client_order_id()) == OrderStatus::Accepted
            }) && ready
        })
        .await;

        native_cancel_batch(&harness, &orders);
        native_wait(&mut output, || {
            let ready = harness
                .exec_engine()
                .borrow()
                .get_client(&harness.client_id())
                .unwrap()
                .is_connected();
            orders.iter().all(|order| {
                native_status(&harness, order.client_order_id()) == OrderStatus::Canceled
            }) && ready
        })
        .await;

        let writes = peer.batches.writes.lock().unwrap().clone();
        assert_eq!(
            writes
                .iter()
                .map(|(_, body)| body["orders"].as_array().unwrap().len())
                .collect::<Vec<_>>(),
            vec![3, 2, 2, 2, 1]
        );
        assert_eq!(native_balance(&harness).locked.as_decimal(), Decimal::ZERO);
        native_disconnect(&harness).await;
    })
    .await
    .unwrap();
}

fn native_cancel_all(
    harness: &ExecutionHarness,
    strategy: StrategyId,
    side: Option<OrderSide>,
) -> CancelAllOrders {
    let cmd = CancelAllOrders::new(
        harness.trader_id(),
        Some(harness.client_id()),
        strategy,
        harness.instrument_id(),
        side,
        UUID4::new(),
        UnixNanos::default(),
        None,
        None,
    );

    harness
        .exec_engine()
        .borrow()
        .execute(TradingCommand::CancelAllOrders(cmd.clone()));
    cmd
}

#[tokio::test]
async fn native_batch_cancel_all_preserves_scoped_peers() {
    tokio::time::timeout(Duration::from_secs(25), async {
        let peer = Peer::new(None).await;
        peer.balance.lock().unwrap()["balance_dollars"] = "20.0001".into();
        peer.batches.ack_gate.add_permits(2);
        let (harness, mut output, _data) = native_consumer(&peer).await;
        let orders: Vec<_> = [OrderSide::Buy, OrderSide::Sell, OrderSide::Buy]
            .into_iter()
            .enumerate()
            .map(|(i, side)| {
                native_order_builder(&harness, &format!("scope-{i}"), side)
                    .quantity(Quantity::from("0.10"))
                    .build()
            })
            .collect();

        native_list(&harness, &orders);
        native_wait(&mut output, || {
            orders.iter().all(|order| {
                native_status(&harness, order.client_order_id()) == OrderStatus::Accepted
            }) && harness
                .exec_engine()
                .borrow()
                .get_client(&harness.client_id())
                .unwrap()
                .is_connected()
        })
        .await;

        let decoys = native_scope_peers(&harness, orders[0].strategy_id());

        let mut foreign = peer.orders.lock().unwrap()["orders"][0].clone();
        foreign["order_id"] = "external-owned-elsewhere".into();
        foreign["client_order_id"] = "external-client".into();
        peer.orders.lock().unwrap()["orders"]
            .as_array_mut()
            .unwrap()
            .push(foreign.clone());
        let mut shard = foreign.clone();
        shard["order_id"] = "other-shard".into();
        shard["client_order_id"] = "other-shard-client".into();
        shard["exchange_index"] = 2.into();
        *peer.orders_archive.lock().unwrap() = Some(json!({"orders":[shard.clone()],"cursor":""}));
        native_cancel_all(&harness, orders[0].strategy_id(), Some(OrderSide::Buy));
        let events = native_wait(&mut output, || {
            let ready = harness
                .exec_engine()
                .borrow()
                .get_client(&harness.client_id())
                .unwrap()
                .is_connected();
            native_status(&harness, orders[0].client_order_id()) == OrderStatus::Canceled
                && native_status(&harness, orders[2].client_order_id()) == OrderStatus::Canceled
                && ready
        })
        .await;

        assert_eq!(
            native_status(&harness, orders[1].client_order_id()),
            OrderStatus::Accepted
        );

        for order in decoys {
            assert_eq!(
                harness
                    .cache()
                    .borrow()
                    .order(&order.client_order_id())
                    .unwrap()
                    .clone(),
                order
            );
        }

        let writes = peer.batches.writes.lock().unwrap().clone();
        assert_eq!(writes.len(), 2);
        assert_eq!(
            writes[1].1["orders"]
                .as_array()
                .unwrap()
                .iter()
                .map(|row| row["order_id"].as_str().unwrap())
                .collect::<Vec<_>>(),
            vec!["batch-1-0", "batch-1-2"]
        );
        assert_eq!(
            events
                .iter()
                .filter(|event| matches!(event, OrderEventAny::Canceled(_)))
                .count(),
            2
        );
        let rows = peer.orders.lock().unwrap()["orders"]
            .as_array()
            .unwrap()
            .clone();
        assert_eq!(
            rows.iter()
                .find(|row| row["order_id"] == foreign["order_id"])
                .unwrap(),
            &foreign
        );
        assert_eq!(
            peer.orders_archive.lock().unwrap().as_ref().unwrap()["orders"][0],
            shard
        );
        native_disconnect(&harness).await;
    })
    .await
    .unwrap();
}

#[rstest]
#[case(false)]
#[case(true)]
#[tokio::test]
async fn native_batch_cancel_all_retains_unacknowledged_submission(#[case] stop: bool) {
    tokio::time::timeout(Duration::from_secs(78), async {
        let peer = Peer::new(None).await;
        peer.batches.ack_gate.add_permits(1);
        let (harness, mut output, _data) = native_consumer(&peer).await;
        let order = native_order_builder(&harness, "pending-scope", OrderSide::Buy)
            .quantity(Quantity::from("0.10"))
            .build();
        native_submit(&harness, &order, None);
        peer.submissions.written.notified().await;
        native_wait(&mut output, || {
            native_status(&harness, order.client_order_id()) == OrderStatus::Submitted
        })
        .await;

        native_cancel_all(&harness, order.strategy_id(), None);
        if stop {
            native_disconnect(&harness).await;
            assert_eq!(peer.batches.writes.lock().unwrap().len(), 0);
            assert_eq!(peer.submissions.writes.lock().unwrap().len(), 1);
            peer.submissions.ack_gate.add_permits(1);
            let replay = native_reconnect(&harness, &mut output).await;
            native_dispatch(replay);
            native_wait(&mut output, || {
                let ready = harness
                    .exec_engine()
                    .borrow()
                    .get_client(&harness.client_id())
                    .unwrap()
                    .is_connected();
                native_status(&harness, order.client_order_id()) == OrderStatus::Accepted && ready
            })
            .await;

            assert_eq!(peer.batches.writes.lock().unwrap().len(), 0);
            native_disconnect(&harness).await;
        } else {
            peer.submissions.ack_gate.add_permits(1);
            native_wait(&mut output, || {
                let ready = harness
                    .exec_engine()
                    .borrow()
                    .get_client(&harness.client_id())
                    .unwrap()
                    .is_connected();
                native_status(&harness, order.client_order_id()) == OrderStatus::Canceled && ready
            })
            .await;

            assert_eq!(peer.batches.writes.lock().unwrap().len(), 1);
            assert_eq!(
                peer.batches.writes.lock().unwrap()[0].1["orders"][0]["order_id"],
                "native-1"
            );
            native_disconnect(&harness).await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn native_batch_denials_preserve_inflight_recovery() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let peer = Peer::with_timeout(None, 10).await;
        let (harness, mut output, _data) = native_consumer(&peer).await;

        let connected = || {
            harness
                .exec_engine()
                .borrow()
                .get_client(&harness.client_id())
                .unwrap()
                .is_connected()
        };
        native_wait(&mut output, connected).await;
        peer.cutoff_gate
            .forget_permits(peer.cutoff_gate.available_permits());
        let reads = peer.cutoff_reads.load(Ordering::SeqCst);
        notify_flat_position(&peer);
        wait_until_cutoff_after(&peer, reads).await;
        native_dispatch(std::iter::from_fn(|| output.try_recv().ok()));

        let balance = native_balance(&harness);

        for attempt in 0..3 {
            let first =
                native_order_builder(&harness, &format!("denied-{attempt}-buy"), OrderSide::Buy)
                    .quantity(Quantity::from("0.01"))
                    .build();
            let mut second =
                native_order_builder(&harness, &format!("denied-{attempt}-sell"), OrderSide::Sell);
            second
                .quantity(Quantity::from("0.01"))
                .kind(OrderType::Market);

            let orders = [first, second.build()];
            native_list(&harness, &orders);
            let events = native_wait(&mut output, || {
                orders.iter().all(|order| {
                    native_status(&harness, order.client_order_id()) == OrderStatus::Denied
                })
            })
            .await;

            assert_eq!(events.len(), 2);

            for order in &orders {
                let event = events
                    .iter()
                    .find(|event| event.client_order_id() == order.client_order_id())
                    .unwrap();

                let OrderEventAny::Denied(event) = event else {
                    panic!("expected denial");
                };

                assert_eq!(
                    event.reason.as_str(),
                    if event.client_order_id == orders[0].client_order_id() {
                        "VALIDATION_FAILED: Kalshi order-list child failed validation"
                    } else {
                        "UNSUPPORTED_ORDER_TYPE: MARKET"
                    }
                );
            }
        }

        peer.cutoff_gate.add_permits(1);
        let mut events = Vec::new();
        loop {
            let event = output.recv().await.unwrap();
            let cash = matches!(event, ExecutionEvent::Account(_));
            events.push(event);
            if cash {
                break;
            }
        }
        assert_eq!(
            events
                .iter()
                .filter(|event| matches!(event, ExecutionEvent::Account(_)))
                .count(),
            1
        );
        assert!(native_dispatch(events).is_empty());
        wait_until_async(|| async { connected() }, Duration::from_secs(5)).await;
        assert!(
            harness
                .exec_engine()
                .borrow()
                .get_client(&harness.client_id())
                .unwrap()
                .is_connected()
        );
        assert_eq!(native_balance(&harness), balance);
        assert_eq!(peer.batches.writes.lock().unwrap().len(), 0);
        assert_eq!(peer.submissions.writes.lock().unwrap().len(), 0);
        peer.cutoff_gate
            .add_permits(tokio::sync::Semaphore::MAX_PERMITS);
        peer.batches.ack_gate.add_permits(1);

        let orders = [
            native_order_builder(&harness, "recovered-buy", OrderSide::Buy)
                .quantity(Quantity::from("0.01"))
                .build(),
            native_order_builder(&harness, "recovered-sell", OrderSide::Sell)
                .quantity(Quantity::from("0.01"))
                .build(),
        ];

        native_list(&harness, &orders);
        native_wait(&mut output, || {
            orders.iter().all(|order| {
                native_status(&harness, order.client_order_id()) == OrderStatus::Accepted
            }) && harness
                .exec_engine()
                .borrow()
                .get_client(&harness.client_id())
                .unwrap()
                .is_connected()
        })
        .await;

        let balance = native_balance(&harness);
        assert_eq!(balance.total.as_decimal(), dec("1.000100"));
        assert_eq!(balance.locked.as_decimal(), dec("0.010000"));
        assert_eq!(balance.free.as_decimal(), dec("0.990100"));
        let writes = peer.batches.writes.lock().unwrap().clone();
        assert_eq!(writes.len(), 1);
        assert_eq!(writes[0].1["orders"][0]["client_order_id"], "recovered-buy");
        assert_eq!(
            writes[0].1["orders"][1]["client_order_id"],
            "recovered-sell"
        );
        native_disconnect(&harness).await;
    })
    .await
    .unwrap();
}

#[rstest]
#[case::wire(true, false)]
#[case::fallback(false, false)]
#[case::unplanned(true, true)]
#[tokio::test]
async fn native_recovery_rechecks_locally_denied_identities(
    #[case] wire_id: bool,
    #[case] unplanned: bool,
) {
    tokio::time::timeout(Duration::from_secs(20), async {
        let peer = Peer::with_timeout(None, 10).await;
        peer.balance.lock().unwrap()["balance_dollars"] = "5.000100".into();
        resting_bootstrap(&peer, &bootstrap_instrument());
        {
            let mut rows = peer.orders.lock().unwrap();
            rows["orders"][0]["order_id"] = "preload-order".into();
            rows["orders"][0]["remaining_count_fp"] = "0.01".into();
            rows["orders"][0]["initial_count_fp"] = "0.01".into();
        }

        let (harness, mut output, _data) = native_consumer(&peer).await;
        native_dispatch(std::iter::from_fn(|| output.try_recv().ok()));
        {
            let mut rows = peer.orders.lock().unwrap();
            let mut source = rows["orders"][0].clone();
            source["order_id"] = "collision".into();
            source["client_order_id"] = if wire_id { "collision" } else { "" }.into();
            if unplanned {
                source["status"] = "canceled".into();
                source["remaining_count_fp"] = "0.00".into();
                source["last_update_time"] = jiff::Timestamp::now().to_string().into();
                let mut resting = source.clone();
                resting["order_id"] = "later-order".into();
                resting["client_order_id"] = "later-client".into();
                resting["status"] = "resting".into();
                resting["remaining_count_fp"] = "0.01".into();
                rows["orders"].as_array_mut().unwrap().push(resting);
            }

            rows["orders"].as_array_mut().unwrap().push(source);
        }

        // The position gate holds the pass after it has collected the collision rows.
        let (requested, release) = peer.park_next_position_response();
        let mut row = peer.orders.lock().unwrap()["orders"][0].clone();
        row["subaccount"] = 0.into();
        *peer.notification.lock().unwrap() = Some(json!({"type": "user_order", "msg": row}));
        peer.notification_ready.notify_one();
        requested.await.unwrap();
        let collision = native_order_builder(&harness, "collision", OrderSide::Buy)
            .kind(OrderType::Market)
            .build();
        native_submit(&harness, &collision, None);
        native_wait(&mut output, || {
            native_status(&harness, collision.client_order_id()) == OrderStatus::Denied
        })
        .await;

        let reads = peer.cutoff_reads.load(Ordering::SeqCst);
        release.send(()).unwrap();
        wait_until_cutoff_after(&peer, reads).await;
        assert!(output.try_recv().is_err());
        assert_eq!(
            native_status(&harness, collision.client_order_id()),
            OrderStatus::Denied
        );
        assert!(
            !harness
                .exec_engine()
                .borrow()
                .get_client(&harness.client_id())
                .unwrap()
                .is_connected()
        );
        let balance = native_balance(&harness);
        assert_eq!(balance.total.as_decimal(), dec("5.000100"));
        assert_eq!(balance.locked.as_decimal(), dec("0.006001"));
        assert_eq!(balance.free.as_decimal(), dec("4.994099"));
        assert_eq!(peer.batches.writes.lock().unwrap().len(), 0);
        assert_eq!(peer.submissions.writes.lock().unwrap().len(), 0);
        native_disconnect(&harness).await;
    })
    .await
    .unwrap();
}

#[rstest]
#[case("linked")]
#[case("bracket")]
#[case("type")]
#[case("grid")]
#[tokio::test]
async fn native_batch_list_validates_every_child_before_dispatch(#[case] invalid: &str) {
    tokio::time::timeout(Duration::from_secs(12), async {
        let peer = Peer::new(None).await;
        let (harness, mut output, _data) = native_consumer(&peer).await;
        let valid = native_order_builder(&harness, "valid-child", OrderSide::Buy)
            .quantity(Quantity::from("0.10"))
            .build();
        let mut builder = native_order_builder(&harness, "invalid-child", OrderSide::Buy);
        builder.quantity(Quantity::from("0.20"));

        match invalid {
            "linked" => {
                builder.parent_order_id("valid-child".into());
            }
            "bracket" => {
                builder
                    .contingency_type(ContingencyType::Oto)
                    .order_list_id("BATCH-LIST".into())
                    .linked_order_ids(vec!["valid-child".into()]);
            }
            "type" => {
                builder.kind(OrderType::Market);
            }
            "grid" => {
                builder.price(Price::from("0.6001"));
            }
            _ => {}
        }

        let orders = [valid, builder.build()];
        native_list(&harness, &orders);
        let events = tokio::select! {
            events = native_wait(&mut output, || {
            orders.iter().all(|order| {
                harness
                    .cache()
                    .borrow()
                    .order(&order.client_order_id())
                    .unwrap()
                    .is_closed()
            })
        })
         => events,
            () = peer.batches.written.notified() => panic!("Invalid order list reached the venue"),
        };

        for order in &orders {
            assert_eq!(
                native_status(&harness, order.client_order_id()),
                OrderStatus::Denied
            );
        }

        if matches!(invalid, "linked" | "bracket" | "type") {
            let reason = events
                .iter()
                .find_map(|event| match event {
                    OrderEventAny::Denied(event)
                        if event.client_order_id == orders[0].client_order_id() =>
                    {
                        Some(event.reason)
                    }
                    _ => None,
                })
                .unwrap();

            assert_eq!(
                reason.as_str(),
                "VALIDATION_FAILED: Kalshi order-list child failed validation"
            );
        }

        assert_eq!(peer.batches.writes.lock().unwrap().len(), 0);
        assert_eq!(peer.submissions.writes.lock().unwrap().len(), 0);
        assert_eq!(native_balance(&harness).locked.as_decimal(), Decimal::ZERO);
        assert_eq!(
            events
                .iter()
                .filter(|event| matches!(event, OrderEventAny::Accepted(_)))
                .count(),
            0
        );
        native_disconnect(&harness).await;
    })
    .await
    .unwrap();
}

#[rstest]
#[case("unknown", false)]
#[case("unknown", true)]
#[case("whole-reject", false)]
#[case("whole-reject", true)]
#[case("permission_denied", false)]
#[case("permission_denied", true)]
#[case("duplicate_client_order_id", false)]
#[case("not_found", true)]
#[case("error-identity", false)]
#[tokio::test]
async fn native_batch_ambiguity_retains_each_child_until_authority(
    #[case] mode: &str,
    #[case] cancel: bool,
) {
    tokio::time::timeout(Duration::from_secs(30), async {
        let peer = Peer::new(None).await;
        peer.batches.ack_gate.add_permits(2);
        let (harness, mut output, _data) = native_consumer(&peer).await;
        let orders: Vec<_> = (0..2)
            .map(|i| {
                native_order_builder(&harness, &format!("unknown-{i}"), OrderSide::Buy)
                    .quantity(Quantity::from("0.10"))
                    .build()
            })
            .collect();

        if cancel {
            native_list(&harness, &orders);
            native_wait(&mut output, || {
                orders.iter().all(|order| {
                    native_status(&harness, order.client_order_id()) == OrderStatus::Accepted
                }) && harness
                    .exec_engine()
                    .borrow()
                    .get_client(&harness.client_id())
                    .unwrap()
                    .is_connected()
            })
            .await;
        }

        *peer.batches.mode.lock().unwrap() = mode.into();
        let reads = peer.cutoff_reads.load(Ordering::SeqCst);

        let command = if cancel {
            Some(native_cancel_batch(&harness, &orders))
        } else {
            native_list(&harness, &orders);
            None
        };

        let expected = if cancel {
            OrderStatus::PendingCancel
        } else {
            OrderStatus::Submitted
        };

        let expected_writes = if cancel { 2 } else { 1 };
        while peer.batches.writes.lock().unwrap().len() < expected_writes {
            peer.batches.written.notified().await;
        }

        let events = native_wait(&mut output, || {
            peer.cutoff_reads.load(Ordering::SeqCst) > reads
                && orders
                    .iter()
                    .all(|order| native_status(&harness, order.client_order_id()) == expected)
        })
        .await;

        assert!(events.iter().all(|event| !matches!(
            event,
            OrderEventAny::Rejected(_)
                | OrderEventAny::CancelRejected(_)
                | OrderEventAny::Canceled(_)
        )));
        assert_eq!(native_balance(&harness).locked.as_decimal(), dec("0.12"));
        batch_authority(&peer, cancel);

        native_refresh(&harness);

        let recovered_status = if cancel {
            OrderStatus::Canceled
        } else {
            OrderStatus::Accepted
        };

        let recovered = native_wait(&mut output, || {
            let ready = harness
                .exec_engine()
                .borrow()
                .get_client(&harness.client_id())
                .unwrap()
                .is_connected();
            orders
                .iter()
                .all(|order| native_status(&harness, order.client_order_id()) == recovered_status)
                && ready
        })
        .await;

        assert_eq!(
            recovered
                .iter()
                .filter(|event| matches!(event, OrderEventAny::Canceled(_)))
                .count(),
            if cancel { 2 } else { 0 }
        );

        if let Some(command) = command {
            harness
                .exec_engine()
                .borrow()
                .get_client(&harness.client_id())
                .unwrap()
                .batch_cancel_orders(command)
                .unwrap();
        }

        assert_eq!(peer.batches.writes.lock().unwrap().len(), expected_writes);
        assert_eq!(
            native_balance(&harness).locked.as_decimal(),
            if cancel { Decimal::ZERO } else { dec("0.12") }
        );
        native_disconnect(&harness).await;
    })
    .await
    .unwrap();
}

fn native_scope_peers(harness: &ExecutionHarness, strategy: StrategyId) -> Vec<OrderAny> {
    let mut decoys = Vec::new();

    for kind in ["strategy", "instrument", "account", "client"] {
        let mut order = native_order_builder(harness, &format!("peer-{kind}"), OrderSide::Buy)
            .strategy_id(if kind == "strategy" {
                StrategyId::from("OTHER-001")
            } else {
                strategy
            })
            .instrument_id(if kind == "instrument" {
                "OTHER-MARKET.KALSHI".into()
            } else {
                harness.instrument_id()
            })
            .quantity(Quantity::from("0.17"))
            .build();

        order
            .apply(OrderEventAny::Accepted(OrderAccepted::new(
                order.trader_id(),
                order.strategy_id(),
                order.instrument_id(),
                order.client_order_id(),
                VenueOrderId::from(format!("venue-{kind}").as_str()),
                if kind == "account" {
                    AccountId::from("KALSHI-OTHER")
                } else {
                    harness.account_id()
                },
                UUID4::new(),
                UnixNanos::from(1),
                UnixNanos::from(1),
                false,
            )))
            .unwrap();

        harness
            .cache()
            .borrow_mut()
            .add_order(
                order.clone(),
                None,
                Some(if kind == "client" {
                    "OTHER".into()
                } else {
                    harness.client_id()
                }),
                false,
            )
            .unwrap();

        decoys.push(order);
    }

    decoys
}

fn batch_authority(peer: &Peer, cancel: bool) {
    let fixtures: Value =
        serde_json::from_str(include_str!("../../test_data/rest_responses.json")).unwrap();

    if cancel {
        let mut rows = peer.orders.lock().unwrap();
        for row in rows["orders"].as_array_mut().unwrap() {
            row["status"] = "canceled".into();
            row["remaining_count_fp"] = "0.00".into();
            row["last_update_time"] = jiff::Timestamp::now().to_string().into();
        }
    } else {
        let request = peer.batches.writes.lock().unwrap()[0].1.clone();
        for (i, child) in request["orders"].as_array().unwrap().iter().enumerate() {
            if peer.orders.lock().unwrap()["orders"]
                .as_array()
                .unwrap()
                .iter()
                .any(|row| row["client_order_id"] == child["client_order_id"])
            {
                continue;
            }

            SubmissionPeer::create(
                child,
                &fixtures,
                &peer.orders,
                "resting",
                &format!("recovered-{i}"),
            );
        }
    }
}

fn native_refresh(harness: &ExecutionHarness) {
    let (id, strategy, instrument, venue) = {
        let cache = harness.cache().borrow();
        let orders = cache.orders(None, None, None, None, None);
        let order = orders
            .iter()
            .find(|order| cache.client_id(&order.client_order_id()) == Some(&harness.client_id()))
            .unwrap();
        (
            order.client_order_id(),
            order.strategy_id(),
            order.instrument_id(),
            order.venue_order_id(),
        )
    };
    let query = QueryOrder::new(
        harness.trader_id(),
        Some(harness.client_id()),
        strategy,
        instrument,
        id,
        venue,
        UUID4::new(),
        UnixNanos::default(),
        None,
        None,
    );
    harness
        .exec_engine()
        .borrow()
        .get_client(&harness.client_id())
        .unwrap()
        .query_order(query)
        .unwrap();
}

fn query_native_account(harness: &ExecutionHarness) {
    let cmd = QueryAccount::new(
        harness.trader_id(),
        Some(harness.client_id()),
        harness.account_id(),
        UUID4::new(),
        UnixNanos::default(),
        None,
        None,
    );

    harness
        .exec_engine()
        .borrow()
        .get_client(&harness.client_id())
        .unwrap()
        .query_account(cmd)
        .unwrap();
}

#[rstest]
#[tokio::test]
async fn native_batch_partial_application_keeps_the_other_child_unresolved(
    #[values(false, true)] cancel: bool,
) {
    tokio::time::timeout(Duration::from_secs(30), async {
        let peer = Peer::new(None).await;
        peer.batches.ack_gate.add_permits(2);
        let (harness, mut output, _data) = native_consumer(&peer).await;
        let orders: Vec<_> = (0..2)
            .map(|i| {
                native_order_builder(&harness, &format!("partial-{i}"), OrderSide::Buy)
                    .quantity(Quantity::from("0.10"))
                    .build()
            })
            .collect();

        if cancel {
            native_list(&harness, &orders);
            native_wait(&mut output, || {
                orders.iter().all(|order| {
                    native_status(&harness, order.client_order_id()) == OrderStatus::Accepted
                }) && harness
                    .exec_engine()
                    .borrow()
                    .get_client(&harness.client_id())
                    .unwrap()
                    .is_connected()
            })
            .await;
        }

        *peer.batches.mode.lock().unwrap() = "partial-unknown".into();

        if cancel {
            native_cancel_batch(&harness, &orders);
        } else {
            native_list(&harness, &orders);
        }

        let resolved = if cancel {
            OrderStatus::Canceled
        } else {
            OrderStatus::Accepted
        };

        let pending = if cancel {
            OrderStatus::PendingCancel
        } else {
            OrderStatus::Submitted
        };

        let held = if cancel { dec("0.06") } else { dec("0.12") };

        let events = native_wait(&mut output, || {
            native_status(&harness, orders[0].client_order_id()) == resolved
                && native_status(&harness, orders[1].client_order_id()) == pending
                && native_balance(&harness).locked.as_decimal() == held
        })
        .await;

        assert!(events.iter().all(|event| !matches!(
            event,
            OrderEventAny::Rejected(_) | OrderEventAny::CancelRejected(_)
        )));
        assert_eq!(
            native_status(&harness, orders[1].client_order_id()),
            pending
        );
        assert_eq!(native_balance(&harness).locked.as_decimal(), held);

        if cancel {
            assert!(
                !harness
                    .exec_engine()
                    .borrow()
                    .get_client(&harness.client_id())
                    .unwrap()
                    .is_connected()
            );
        }

        batch_authority(&peer, cancel);
        native_refresh(&harness);
        native_wait(&mut output, || {
            let ready = harness
                .exec_engine()
                .borrow()
                .get_client(&harness.client_id())
                .unwrap()
                .is_connected();
            orders
                .iter()
                .all(|order| native_status(&harness, order.client_order_id()) == resolved)
                && ready
        })
        .await;

        assert_eq!(
            peer.batches.writes.lock().unwrap().len(),
            if cancel { 2 } else { 1 }
        );
        native_disconnect(&harness).await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn native_batch_cancel_all_replay_preserves_later_orders() {
    tokio::time::timeout(Duration::from_secs(26), async {
        let peer = Peer::new(None).await;
        peer.submissions.ack_gate.add_permits(3);
        peer.batches.ack_gate.add_permits(3);
        let (harness, mut output, _data) = native_consumer(&peer).await;
        let original = native_order_builder(&harness, "root-original", OrderSide::Buy)
            .quantity(Quantity::from("0.10"))
            .build();
        native_submit(&harness, &original, None);
        native_wait(&mut output, || {
            native_status(&harness, original.client_order_id()) == OrderStatus::Accepted
                && harness
                    .exec_engine()
                    .borrow()
                    .get_client(&harness.client_id())
                    .unwrap()
                    .is_connected()
        })
        .await;

        let command = native_cancel_all(&harness, original.strategy_id(), None);
        native_wait(&mut output, || {
            let ready = harness
                .exec_engine()
                .borrow()
                .get_client(&harness.client_id())
                .unwrap()
                .is_connected();
            native_status(&harness, original.client_order_id()) == OrderStatus::Canceled && ready
        })
        .await;

        let later = native_order_builder(&harness, "root-later", OrderSide::Buy)
            .quantity(Quantity::from("0.10"))
            .build();
        let sentinel = native_order_builder(&harness, "root-sentinel", OrderSide::Buy)
            .strategy_id("SENTINEL-001".into())
            .quantity(Quantity::from("0.10"))
            .build();

        for order in [&later, &sentinel] {
            native_submit(&harness, order, None);
            native_wait(&mut output, || {
                native_status(&harness, order.client_order_id()) == OrderStatus::Accepted
                    && harness
                        .exec_engine()
                        .borrow()
                        .get_client(&harness.client_id())
                        .unwrap()
                        .is_connected()
            })
            .await;
        }

        harness
            .exec_engine()
            .borrow()
            .execute(TradingCommand::CancelAllOrders(command));
        native_cancel_all(&harness, sentinel.strategy_id(), None);
        native_wait(&mut output, || {
            let ready = harness
                .exec_engine()
                .borrow()
                .get_client(&harness.client_id())
                .unwrap()
                .is_connected();
            native_status(&harness, sentinel.client_order_id()) == OrderStatus::Canceled && ready
        })
        .await;

        assert_eq!(
            native_status(&harness, later.client_order_id()),
            OrderStatus::Accepted
        );
        assert_eq!(peer.batches.writes.lock().unwrap().len(), 2);
        assert_eq!(
            peer.batches.writes.lock().unwrap()[1].1["orders"][0]["order_id"],
            "native-3"
        );
        native_disconnect(&harness).await;
    })
    .await
    .unwrap();
}

#[rstest]
#[case(false)]
#[case(true)]
#[tokio::test]
// B1-6 P1 and P3 compatibility coverage for stopping a batched command.
async fn native_batch_stop_preserves_dispatch_evidence(#[case] dispatched: bool) {
    tokio::time::timeout(Duration::from_secs(18), async {
        let peer = Peer::new(None).await;
        peer.batches.ack_gate.add_permits(1);
        let (harness, mut output, _data) = native_consumer(&peer).await;
        let orders: Vec<_> = (0..2)
            .map(|i| {
                native_order_builder(&harness, &format!("stop-{i}"), OrderSide::Buy)
                    .quantity(Quantity::from("0.10"))
                    .build()
            })
            .collect();

        native_list(&harness, &orders);
        native_wait(&mut output, || {
            orders.iter().all(|order| {
                native_status(&harness, order.client_order_id()) == OrderStatus::Accepted
            }) && harness
                .exec_engine()
                .borrow()
                .get_client(&harness.client_id())
                .unwrap()
                .is_connected()
        })
        .await;

        *peer.batches.mode.lock().unwrap() = "unknown".into();
        native_cancel_batch(&harness, &orders);

        if dispatched {
            while peer.batches.writes.lock().unwrap().len() < 2 {
                peer.batches.written.notified().await;
            }
        }

        harness
            .exec_engine()
            .borrow_mut()
            .get_client_adapter_mut(&harness.client_id())
            .unwrap()
            .stop()
            .unwrap();
        native_disconnect(&harness).await;
        let events = native_dispatch(std::iter::from_fn(|| output.try_recv().ok()));
        assert_eq!(
            events
                .iter()
                .filter(|event| matches!(event, OrderEventAny::CancelDenied(_)))
                .count(),
            if dispatched { 0 } else { 2 }
        );
        assert_eq!(
            events
                .iter()
                .filter(|event| matches!(event, OrderEventAny::Canceled(_)))
                .count(),
            0
        );

        for order in &orders {
            assert_eq!(
                native_status(&harness, order.client_order_id()),
                if dispatched {
                    OrderStatus::PendingCancel
                } else {
                    OrderStatus::Accepted
                }
            );
        }

        assert_eq!(
            peer.batches.writes.lock().unwrap().len(),
            if dispatched { 2 } else { 1 }
        );
        peer.batches.ack_gate.add_permits(1);
    })
    .await
    .unwrap();
}

#[rstest]
#[tokio::test]
async fn native_batch_ambiguity_stops_unsent_chunks(#[values(false, true)] cancel: bool) {
    tokio::time::timeout(Duration::from_secs(18), async {
        let peer = Peer::new(None).await;
        peer.limits.lock().unwrap()["write"]["bucket_capacity"] = 33.into();
        let cost =
            serde_json::from_str::<Value>(include_str!("../../test_data/rest_responses.json"))
                .unwrap()["batch_cancel_cost"]
                .clone();
        peer.costs.lock().unwrap()["endpoint_costs"]
            .as_array_mut()
            .unwrap()
            .push(cost);
        peer.batches.ack_gate.add_permits(4);
        let (harness, mut output, _data) = native_consumer(&peer).await;
        let orders: Vec<_> = (0..5)
            .map(|i| {
                native_order_builder(&harness, &format!("tail-{i}"), OrderSide::Buy)
                    .quantity(Quantity::from("0.10"))
                    .build()
            })
            .collect();

        if cancel {
            native_list(&harness, &orders);
            native_wait(&mut output, || {
                orders.iter().all(|order| {
                    native_status(&harness, order.client_order_id()) == OrderStatus::Accepted
                }) && harness
                    .exec_engine()
                    .borrow()
                    .get_client(&harness.client_id())
                    .unwrap()
                    .is_connected()
            })
            .await;
        }

        *peer.batches.mode.lock().unwrap() = "unknown".into();

        if cancel {
            native_cancel_batch(&harness, &orders);
        } else {
            native_list(&harness, &orders);
        }

        let split = if cancel { 2 } else { 3 };

        let pending = if cancel {
            OrderStatus::PendingCancel
        } else {
            OrderStatus::Submitted
        };

        let unsent = if cancel {
            OrderStatus::Accepted
        } else {
            OrderStatus::Rejected
        };

        let expected: Vec<_> = (0..5)
            .map(|i| if i < split { pending } else { unsent })
            .collect();

        let events = native_wait(&mut output, || {
            orders
                .iter()
                .zip(&expected)
                .all(|(order, status)| native_status(&harness, order.client_order_id()) == *status)
        })
        .await;

        assert_eq!(
            peer.batches.writes.lock().unwrap().len(),
            if cancel { 3 } else { 1 }
        );
        assert_eq!(
            events
                .iter()
                .filter(|event| matches!(
                    event,
                    OrderEventAny::Rejected(_) | OrderEventAny::CancelDenied(_)
                ))
                .count(),
            5 - split
        );
        assert_unsent_outcomes(&events, &orders[split..]);
        native_disconnect(&harness).await;
    })
    .await
    .unwrap();
}

fn assert_unsent_outcomes(events: &[OrderEventAny], orders: &[OrderAny]) {
    for order in orders {
        let event = events
            .iter()
            .find(|event| {
                event.client_order_id() == order.client_order_id()
                    && matches!(
                        event,
                        OrderEventAny::Rejected(_) | OrderEventAny::CancelDenied(_)
                    )
            })
            .unwrap();

        match event {
            OrderEventAny::Rejected(event) => {
                assert_eq!(event.reason.as_str(), "Order was not sent");
            }
            OrderEventAny::CancelDenied(event) => assert_eq!(
                event.reason.as_str(),
                "VALIDATION_FAILED: Order was not sent"
            ),
            _ => panic!("expected an unsent command outcome"),
        }
    }
}

#[tokio::test]
async fn native_batch_later_chunks_survive_private_notices() {
    tokio::time::timeout(Duration::from_secs(25), async {
        // The held acknowledgement outlives the default two-second HTTP timeout
        let peer = Peer::with_timeout(None, 10).await;
        peer.limits.lock().unwrap()["write"]["bucket_capacity"] = 33.into();
        let (harness, mut output, _data) = native_consumer(&peer).await;
        let orders: Vec<_> = (0..4)
            .map(|i| {
                native_order_builder(&harness, &format!("notice-chunk-{i}"), OrderSide::Buy)
                    .quantity(Quantity::from("0.10"))
                    .build()
            })
            .collect();

        let session = harness
            .cache()
            .borrow()
            .account(&harness.account_id())
            .unwrap()
            .last_event()
            .unwrap()
            .info;
        native_list(&harness, &orders);

        while peer.batches.writes.lock().unwrap().is_empty() {
            peer.batches.written.notified().await;
        }

        let notification =
            serde_json::from_str::<Value>(include_str!("../../test_data/websocket_messages.json"))
                .unwrap()["order_batch"]
                .clone();
        *peer.notification.lock().unwrap() = Some(notification);
        peer.notification_ready.notify_one();
        native_wait(&mut output, || {
            // The batch guard is still outstanding. The notice rotates the session.
            // Admission stays closed until that guard's own response releases it.
            harness
                .cache()
                .borrow()
                .account(&harness.account_id())
                .unwrap()
                .last_event()
                .unwrap()
                .info
                != session
        })
        .await;

        assert_eq!(peer.batches.writes.lock().unwrap().len(), 1);
        peer.batches.ack_gate.add_permits(2);

        let events = native_wait(&mut output, || {
            let ready = harness
                .exec_engine()
                .borrow()
                .get_client(&harness.client_id())
                .unwrap()
                .is_connected();
            orders.iter().all(|order| {
                native_status(&harness, order.client_order_id()) == OrderStatus::Accepted
                    || harness
                        .cache()
                        .borrow()
                        .order(&order.client_order_id())
                        .unwrap()
                        .is_closed()
            }) && ready
        })
        .await;

        for order in &orders {
            assert_eq!(
                native_status(&harness, order.client_order_id()),
                OrderStatus::Accepted
            );
        }

        assert!(
            events
                .iter()
                .all(|event| !matches!(event, OrderEventAny::Rejected(_)))
        );
        assert_eq!(
            peer.batches
                .writes
                .lock()
                .unwrap()
                .iter()
                .map(|(_, body)| body["orders"].as_array().unwrap().len())
                .collect::<Vec<_>>(),
            vec![3, 1]
        );
        assert_eq!(native_balance(&harness).locked.as_decimal(), dec("0.24"));
        native_disconnect(&harness).await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn native_batch_cancel_all_progresses_while_one_submission_is_unknown() {
    tokio::time::timeout(Duration::from_secs(50), async {
        let peer = Peer::new(None).await;
        peer.batches.ack_gate.add_permits(3);
        let (harness, mut output, _data) = native_consumer(&peer).await;
        let orders: Vec<_> = (0..2)
            .map(|i| {
                native_order_builder(&harness, &format!("known-{i}"), OrderSide::Buy)
                    .quantity(Quantity::from("0.10"))
                    .build()
            })
            .collect();

        native_list(&harness, &orders);
        native_wait(&mut output, || {
            let ready = harness
                .exec_engine()
                .borrow()
                .get_client(&harness.client_id())
                .unwrap()
                .is_connected();
            orders.iter().all(|order| {
                native_status(&harness, order.client_order_id()) == OrderStatus::Accepted
            }) && ready
        })
        .await;

        let pending = native_order_builder(&harness, "unknown-selected", OrderSide::Buy)
            .quantity(Quantity::from("0.10"))
            .build();
        *peer.submissions.outcome.lock().unwrap() = "unknown".into();
        peer.submissions.ack_gate.add_permits(1);
        native_submit(&harness, &pending, None);
        peer.submissions.written.notified().await;
        native_wait(&mut output, || {
            native_status(&harness, pending.client_order_id()) == OrderStatus::Submitted
                && !maker_ready(&harness)
        })
        .await;

        native_cancel_all(&harness, pending.strategy_id(), None);
        let events = native_wait(&mut output, || {
            orders.iter().all(|order| {
                native_status(&harness, order.client_order_id()) == OrderStatus::Canceled
            }) && native_balance(&harness).locked.as_decimal() == dec("0.06")
        })
        .await;

        assert_eq!(
            native_status(&harness, pending.client_order_id()),
            OrderStatus::Submitted
        );
        assert!(!maker_ready(&harness));
        assert_eq!(peer.batches.writes.lock().unwrap().len(), 2);
        assert!(
            events
                .iter()
                .all(|event| !matches!(event, OrderEventAny::CancelRejected(_)))
        );
        let fixtures: Value =
            serde_json::from_str(include_str!("../../test_data/rest_responses.json")).unwrap();
        let request = peer.submissions.writes.lock().unwrap()[0].clone();
        SubmissionPeer::create(&request, &fixtures, &peer.orders, "resting", "late-owned");
        native_wait(&mut output, || {
            let ready = harness
                .exec_engine()
                .borrow()
                .get_client(&harness.client_id())
                .unwrap()
                .is_connected();
            native_status(&harness, pending.client_order_id()) == OrderStatus::Canceled && ready
        })
        .await;

        assert_eq!(peer.batches.writes.lock().unwrap().len(), 3);
        assert_eq!(
            peer.batches.writes.lock().unwrap()[2].1["orders"][0]["order_id"],
            "late-owned"
        );
        assert_eq!(native_balance(&harness).locked.as_decimal(), Decimal::ZERO);
        native_disconnect(&harness).await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn native_batch_mixed_instruments_preserve_other_owned_orders() {
    tokio::time::timeout(Duration::from_secs(35), async {
        let peer = Peer::new(None).await;
        peer.batches.ack_gate.add_permits(3);
        let (harness, mut output, _data) = native_consumer(&peer).await;
        let mut market: Market =
            serde_json::from_value(peer.market.lock().unwrap().clone()).unwrap();
        market.ticker = "OTHER-MARKET".into();
        let definitions: Value =
            serde_json::from_str(include_str!("../../test_data/instruments.json")).unwrap();
        let mut event: Event =
            serde_json::from_value(definitions["definitions"]["live"]["event"].clone()).unwrap();
        event.exchange_index = Field::Value(3);
        let other = parse_instrument(&market, &event, UnixNanos::from(1)).unwrap();
        peer.market_overrides
            .lock()
            .unwrap()
            .insert(market.ticker.clone(), serde_json::to_value(market).unwrap());
        harness
            .cache()
            .borrow_mut()
            .add_instrument(other.clone().into())
            .unwrap();

        let orders = [
            native_order_builder(&harness, "instrument-primary", OrderSide::Buy)
                .quantity(Quantity::from("0.10"))
                .build(),
            native_order_builder(&harness, "instrument-other", OrderSide::Buy)
                .instrument_id(other.id)
                .quantity(Quantity::from("0.20"))
                .build(),
        ];

        native_list(&harness, &orders);
        native_wait(&mut output, || {
            let ready = harness
                .exec_engine()
                .borrow()
                .get_client(&harness.client_id())
                .unwrap()
                .is_connected();
            orders.iter().all(|order| {
                native_status(&harness, order.client_order_id()) == OrderStatus::Accepted
            }) && ready
        })
        .await;

        let original = peer.orders.lock().unwrap()["orders"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["ticker"] == "OTHER-MARKET")
            .unwrap()
            .clone();
        native_cancel_all(&harness, orders[0].strategy_id(), Some(OrderSide::Buy));
        native_wait(&mut output, || {
            let ready = harness
                .exec_engine()
                .borrow()
                .get_client(&harness.client_id())
                .unwrap()
                .is_connected();
            native_status(&harness, orders[0].client_order_id()) == OrderStatus::Canceled && ready
        })
        .await;

        assert_eq!(
            native_status(&harness, orders[1].client_order_id()),
            OrderStatus::Accepted
        );
        assert_eq!(native_balance(&harness).locked.as_decimal(), dec("0.12"));
        assert_eq!(peer.batches.writes.lock().unwrap().len(), 2);
        assert_eq!(
            peer.batches.writes.lock().unwrap()[1].1["orders"]
                .as_array()
                .unwrap()
                .len(),
            1
        );
        assert_eq!(
            peer.batches.writes.lock().unwrap()[1].1["orders"][0]["order_id"],
            "batch-1-0"
        );
        assert_eq!(
            *peer.orders.lock().unwrap()["orders"]
                .as_array()
                .unwrap()
                .iter()
                .find(|row| row["ticker"] == "OTHER-MARKET")
                .unwrap(),
            original
        );
        native_cancel_batch(&harness, &orders[1..]);
        native_wait(&mut output, || {
            let ready = harness
                .exec_engine()
                .borrow()
                .get_client(&harness.client_id())
                .unwrap()
                .is_connected();
            native_status(&harness, orders[1].client_order_id()) == OrderStatus::Canceled && ready
        })
        .await;

        assert_eq!(native_balance(&harness).locked.as_decimal(), Decimal::ZERO);
        native_disconnect(&harness).await;
    })
    .await
    .unwrap();
}

#[rstest]
#[case::partially_closed(false)]
#[case::fully_closed(true)]
#[tokio::test]
async fn native_batch_cancel_all_skips_targets_closed_between_chunks(#[case] fully_closed: bool) {
    tokio::time::timeout(Duration::from_secs(40), async {
        let peer = Peer::with_timeout(None, 10).await;
        peer.limits.lock().unwrap()["write"]["bucket_capacity"] = 33.into();
        let cost =
            serde_json::from_str::<Value>(include_str!("../../test_data/rest_responses.json"))
                .unwrap()["batch_cancel_cost"]
                .clone();
        peer.costs.lock().unwrap()["endpoint_costs"]
            .as_array_mut()
            .unwrap()
            .push(cost);
        peer.batches.ack_gate.add_permits(2);
        let (harness, mut output, _data) = native_consumer(&peer).await;
        let orders: Vec<_> = (0..5)
            .map(|i| {
                native_order_builder(&harness, &format!("closing-target-{i}"), OrderSide::Buy)
                    .quantity(Quantity::from("0.10"))
                    .build()
            })
            .collect();

        native_list(&harness, &orders);
        native_wait(&mut output, || {
            let ready = harness
                .exec_engine()
                .borrow()
                .get_client(&harness.client_id())
                .unwrap()
                .is_connected();
            orders.iter().all(|order| {
                native_status(&harness, order.client_order_id()) == OrderStatus::Accepted
            }) && ready
        })
        .await;

        native_cancel_all(&harness, orders[0].strategy_id(), Some(OrderSide::Buy));

        while peer.batches.writes.lock().unwrap().len() < 3 {
            peer.batches.written.notified().await;
        }

        let filled_id = orders[2].client_order_id();
        native_fill_for_order(&peer, filled_id.as_str(), "0.10", true);
        if fully_closed {
            let mut rows = peer.orders.lock().unwrap();
            let row = rows["orders"]
                .as_array_mut()
                .unwrap()
                .iter_mut()
                .find(|row| row["client_order_id"] == orders[3].client_order_id().as_str())
                .unwrap();
            row["status"] = "canceled".into();
            row["remaining_count_fp"] = "0.00".into();
            row["last_update_time"] = jiff::Timestamp::now().to_string().into();
        }

        let mut fill = peer.fills.lock().unwrap()["fills"][0].clone();
        let fill_time: jiff::Timestamp = fill["created_time"].as_str().unwrap().parse().unwrap();
        fill["ts"] = fill_time.as_second().into();
        send_fill_evidence(&peer, fill);
        let mut events = native_wait(&mut output, || {
            native_status(&harness, filled_id) == OrderStatus::Filled
                && (!fully_closed
                    || native_status(&harness, orders[3].client_order_id())
                        == OrderStatus::Canceled)
        })
        .await;

        assert_eq!(peer.batches.writes.lock().unwrap().len(), 3);
        peer.batches.ack_gate.add_permits(3);
        events.extend(
            native_wait(&mut output, || {
                let ready = harness
                    .exec_engine()
                    .borrow()
                    .get_client(&harness.client_id())
                    .unwrap()
                    .is_connected();
                orders.iter().enumerate().all(|(i, order)| {
                    native_status(&harness, order.client_order_id())
                        == if i == 2 {
                            OrderStatus::Filled
                        } else {
                            OrderStatus::Canceled
                        }
                }) && ready
            })
            .await,
        );

        let writes = peer.batches.writes.lock().unwrap().clone();
        let requested: Vec<_> = writes[2..]
            .iter()
            .flat_map(|(_, request)| request["orders"].as_array().unwrap())
            .map(|row| row["order_id"].as_str().unwrap().to_owned())
            .collect();

        let expected: Vec<_> = orders
            .iter()
            .enumerate()
            .filter(|(i, _)| *i != 2 && (!fully_closed || *i != 3))
            .map(|(_, order)| {
                harness
                    .cache()
                    .borrow()
                    .order(&order.client_order_id())
                    .unwrap()
                    .venue_order_id()
                    .unwrap()
                    .to_string()
            })
            .collect();

        assert_eq!(requested, expected);
        assert_eq!(writes.len(), if fully_closed { 4 } else { 5 });
        assert_eq!(
            events
                .iter()
                .filter(|event| matches!(event, OrderEventAny::Filled(_)))
                .count(),
            1
        );
        assert_eq!(
            events
                .iter()
                .filter(|event| matches!(event, OrderEventAny::Canceled(_)))
                .count(),
            4
        );
        assert!(
            events
                .iter()
                .all(|event| !matches!(event, OrderEventAny::CancelRejected(_)))
        );
        assert_eq!(
            harness
                .cache()
                .borrow()
                .order(&filled_id)
                .unwrap()
                .filled_qty(),
            Quantity::from("0.10")
        );
        assert_eq!(maker_reservations(&harness), (Decimal::ZERO, dec("0.0601")));
        assert_eq!(native_balance(&harness).locked.as_decimal(), dec("0.0601"));
        native_disconnect(&harness).await;
    })
    .await
    .unwrap();
}

#[allow(
    clippy::await_holding_refcell_ref,
    reason = "report collection borrows the registered execution client"
)]
#[tokio::test]
async fn conformance_schedule_preserves_order_totals_reports_and_teardown() {
    tokio::time::timeout(Duration::from_secs(25), async {
        let mut data_peer = crate::data_peer::Peer::new().await;
        let id = parse_instrument_id("KXBTC15M-26OCT162345-45").unwrap();
        let (data_sender, mut data_events) = tokio::sync::mpsc::unbounded_channel();
        let mut data_client = KalshiDataClient::new(
            *KALSHI_CLIENT_ID,
            data_peer.config.clone(),
            vec![id],
            data_sender.into(),
        )
        .unwrap();

        data_client.connect().await.unwrap();

        let DataEvent::Data(Data::Instrument(instrument)) = data_events.recv().await.unwrap()
        else {
            panic!("expected bootstrap definition");
        };

        let InstrumentAny::BinaryOption(instrument) = *instrument else {
            panic!("expected binary option");
        };

        assert_eq!(instrument.id, id);
        let lifecycle = data_peer.command().await;
        assert_eq!(lifecycle["cmd"], "subscribe");
        assert_eq!(lifecycle["params"]["channels"][0], "market_lifecycle_v2");

        data_client
            .subscribe_quotes(SubscribeQuotes::new(
                id,
                Some(*KALSHI_CLIENT_ID),
                None,
                UUID4::new(),
                UnixNanos::from(2),
                None,
                None,
            ))
            .unwrap();
        let quotes = data_peer.command().await;
        assert_eq!(quotes["params"]["channels"][0], "ticker");
        data_peer.emit("ticker", id, false);

        let DataEvent::Data(Data::Quote(tick)) = data_events.recv().await.unwrap() else {
            panic!("expected quote");
        };

        assert_eq!(tick.instrument_id, id);
        assert_eq!(tick.bid_price.as_decimal(), dec("0.123456"));
        assert_eq!(tick.ask_price.as_decimal(), dec("0.789123"));
        assert_eq!(tick.bid_size.as_decimal(), dec("3.25"));
        assert_eq!(tick.ask_size.as_decimal(), dec("6.75"));
        assert_eq!(tick.ts_event, UnixNanos::from(1_700_000_123_789_000_000));

        let mut checker = BookStreamChecker::new(BookType::L2_MBP, true);
        checker.open(id);
        data_client
            .subscribe_book_deltas(SubscribeBookDeltas::new(
                id,
                BookType::L2_MBP,
                Some(*KALSHI_CLIENT_ID),
                None,
                UUID4::new(),
                UnixNanos::from(3),
                None,
                true,
                None,
                None,
            ))
            .unwrap();
        let books = data_peer.command().await;
        assert_eq!(books["cmd"], "subscribe");
        assert_eq!(books["params"]["use_yes_price"], true);

        let DataEvent::Data(Data::BookDeltas(batch)) = data_events.recv().await.unwrap() else {
            panic!("expected book snapshot");
        };

        checker.apply(&batch).unwrap();
        let (bids, asks) = book_oracle();
        checker.verify(id, 100, &bids, &asks).unwrap();
        let mut frame =
            serde_json::from_str::<Value>(include_str!("../../test_data/websocket_messages.json"))
                .unwrap()["stale_book_delta"]
                .clone();
        frame["msg"]["market_ticker"] = serde_json::json!(id.symbol.as_str());
        data_peer.actions.send(("raw".into(), frame)).unwrap();
        data_peer.emit("ticker", id, false);

        let DataEvent::Data(Data::Quote(tick)) = data_events.recv().await.unwrap() else {
            panic!("expected quote after the ignored stale frame");
        };

        assert_eq!(tick.instrument_id, id);
        assert!(data_events.try_recv().is_err());

        let peer = Peer::with_timeout(None, 10).await;
        let (harness, mut output, _data) = native_consumer(&peer).await;
        let order = native_order(&harness, "conformance-limit", OrderSide::Buy, false);
        native_submit(&harness, &order, None);
        peer.submissions.written.notified().await;
        let fixtures: Value =
            serde_json::from_str(include_str!("../../test_data/rest_responses.json")).unwrap();
        let now = jiff::Timestamp::now();
        let mut source = peer.orders.lock().unwrap()["orders"][0].clone();
        source["status"] = "executed".into();
        source["fill_count_fp"] = "1.25".into();
        source["remaining_count_fp"] = "0.00".into();
        source["last_update_time"] = now.to_string().into();
        source["taker_fees_dollars"] = "0.000100".into();
        let mut fill = fixtures["fills"]["fills"][0].clone();
        fill["order_id"] = source["order_id"].clone();
        fill["ticker"] = source["ticker"].clone();
        fill["market_ticker"] = source["ticker"].clone();
        fill["outcome_side"] = source["outcome_side"].clone();
        fill["book_side"] = source["book_side"].clone();
        fill["count_fp"] = "1.25".into();
        fill["yes_price_dollars"] = "0.600000".into();
        fill["no_price_dollars"] = "0.400000".into();
        fill["fee_cost"] = "0.000100".into();
        fill["created_time"] = now.to_string().into();
        let mut position = fixtures["positions"]["market_positions"][0].clone();
        position["ticker"] = source["ticker"].clone();
        position["position_fp"] = "1.25".into();
        position["last_updated_ts"] = now.to_string().into();
        *peer.orders.lock().unwrap() = json!({"orders":[source], "cursor": ""});
        *peer.fills.lock().unwrap() = json!({"fills":[fill], "cursor": ""});
        *peer.positions.lock().unwrap() =
            json!({"market_positions":[position], "event_positions":[], "cursor": ""});
        peer.balance.lock().unwrap()["balance_dollars"] = "0.250000".into();

        let client_order_id = order.client_order_id();
        let events = native_wait(&mut output, || {
            native_status(&harness, client_order_id) == OrderStatus::Filled
                && maker_reservations(&harness) == (Decimal::ZERO, dec("0.7501"))
        })
        .await;

        assert!(matches!(events[0], OrderEventAny::Submitted(_)));
        assert!(matches!(events[1], OrderEventAny::Accepted(_)));

        let OrderEventAny::Filled(filled) = &events[2] else {
            panic!("expected fill after accept");
        };

        assert_eq!(filled.client_order_id, client_order_id);
        assert_eq!(filled.strategy_id, order.strategy_id());
        assert_eq!(filled.instrument_id, order.instrument_id());
        assert_eq!(filled.venue_order_id, VenueOrderId::from("native-1"));
        assert_eq!(filled.last_qty, Quantity::from("1.25"));
        assert_eq!(filled.last_px, Price::from("0.600000"));
        assert_eq!(filled.commission.unwrap().as_decimal(), dec("0.000100"));
        assert_eq!(events.len(), 3);

        let balance = native_balance(&harness);
        assert_eq!(balance.total.as_decimal(), dec("1.0001"));
        assert_eq!(balance.locked.as_decimal(), dec("0.7501"));
        assert_eq!(balance.free.as_decimal(), dec("0.250000"));
        {
            let cache = harness.cache().borrow();
            let positions = cache.positions_open(
                None,
                Some(&order.instrument_id()),
                None,
                Some(&harness.account_id()),
                None,
            );
            assert_eq!(positions.len(), 1);
            assert_eq!(positions[0].signed_decimal_qty(), dec("1.25"));
            assert_eq!(positions[0].strategy_id, order.strategy_id());
        }

        let order_reports = harness
            .exec_engine()
            .borrow()
            .get_client(&harness.client_id())
            .unwrap()
            .generate_order_status_reports(&GenerateOrderStatusReports::new(
                UUID4::new(),
                UnixNanos::from(1),
                false,
                Some(order.instrument_id()),
                None,
                None,
                None,
                None,
            ))
            .await
            .unwrap();
        let fill_reports = harness
            .exec_engine()
            .borrow()
            .get_client(&harness.client_id())
            .unwrap()
            .generate_fill_reports(GenerateFillReports::new(
                UUID4::new(),
                UnixNanos::from(1),
                Some(order.instrument_id()),
                Some(VenueOrderId::from("native-1")),
                None,
                None,
                None,
                None,
            ))
            .await
            .unwrap();
        let position_reports = harness
            .exec_engine()
            .borrow()
            .get_client(&harness.client_id())
            .unwrap()
            .generate_position_status_reports(&GeneratePositionStatusReports::new(
                UUID4::new(),
                UnixNanos::from(1),
                Some(order.instrument_id()),
                None,
                None,
                None,
                None,
            ))
            .await
            .unwrap();
        assert_eq!(order_reports.len(), 1);
        assert_eq!(
            order_reports[0].venue_order_id,
            VenueOrderId::from("native-1")
        );
        assert_eq!(order_reports[0].client_order_id, Some(client_order_id));
        assert_eq!(order_reports[0].quantity, Quantity::from("1.25"));
        assert_eq!(order_reports[0].filled_qty, Quantity::from("1.25"));
        assert_eq!(fill_reports.len(), 1);
        assert_eq!(fill_reports[0].trade_id, TradeId::from("fill-a"));
        assert_eq!(fill_reports[0].client_order_id, Some(client_order_id));
        assert_eq!(fill_reports[0].commission.as_decimal(), dec("0.000100"));
        assert_eq!(position_reports.len(), 1);
        assert_eq!(position_reports[0].signed_decimal_qty, dec("1.25"));

        peer.submissions.ack_gate.add_permits(1);
        data_client.disconnect().await.unwrap();
        native_disconnect(&harness).await;
        let data_requests = data_peer.requests.load(Ordering::SeqCst);
        let writes = peer.submissions.writes.lock().unwrap().len();
        let balance_reads = peer.balance_reads.load(Ordering::SeqCst);
        wait_until_async(
            || async { peer.sessions.load(Ordering::SeqCst) == 0 },
            Duration::from_secs(10),
        )
        .await;
        assert_eq!(data_peer.requests.load(Ordering::SeqCst), data_requests);
        assert!(data_events.try_recv().is_err());

        while let Ok(command) = data_peer.commands.try_recv() {
            assert_eq!(command["cmd"], "closed");
        }

        assert_eq!(peer.submissions.writes.lock().unwrap().len(), writes);
        assert_eq!(peer.balance_reads.load(Ordering::SeqCst), balance_reads);
        assert_eq!(peer.sessions.load(Ordering::SeqCst), 0);
        assert!(output.try_recv().is_err());
    })
    .await
    .unwrap();
}

fn book_oracle() -> (BTreeMap<Decimal, Decimal>, BTreeMap<Decimal, Decimal>) {
    let fixture: Value = serde_json::from_str(include_str!("../../test_data/books.json")).unwrap();
    let mut bids = BTreeMap::new();
    let mut asks = BTreeMap::new();

    for row in fixture["snapshot"]["yes_dollars_fp"].as_array().unwrap() {
        bids.insert(
            row[0].as_str().unwrap().parse().unwrap(),
            row[1].as_str().unwrap().parse().unwrap(),
        );
    }

    for row in fixture["snapshot"]["no_dollars_fp"].as_array().unwrap() {
        asks.insert(
            row[0].as_str().unwrap().parse().unwrap(),
            row[1].as_str().unwrap().parse().unwrap(),
        );
    }

    (bids, asks)
}

/// Both production entry points drain one newly discovered fill of a resting cached order
/// after the connect borrow ends, and only then report connected.
/// Design:102, Design:144, root 8.
#[rstest]
#[case::start(true)]
#[case::run_with_mode(false)]
#[tokio::test]
async fn proof_livenode_startup_drains_discovered_fill(#[case] use_start: bool) {
    let _node = LIVE_NODE.lock().await;
    tokio::time::timeout(Duration::from_secs(25), async move {
        let peer = Peer::new(None).await;
        let instrument = bootstrap_instrument();
        let fixtures: Value =
            serde_json::from_str(include_str!("../../test_data/rest_responses.json")).unwrap();
        let mut source = fixtures["order"]["order"].clone();
        source["ticker"] = instrument.id.symbol.as_str().into();
        source["client_order_id"] = "client-a".into();
        source["order_id"] = "order-a".into();
        source["exchange_index"] = 3.into();
        source["subaccount_number"] = 0.into();
        source["book_side"] = "bid".into();
        source["outcome_side"] = "yes".into();
        source["status"] = "resting".into();
        source["type"] = "limit".into();
        source["fill_count_fp"] = "1.00".into();
        source["remaining_count_fp"] = "1.00".into();
        source["initial_count_fp"] = "2.00".into();
        source["yes_price_dollars"] = "0.6001".into();
        source["no_price_dollars"] = "0.3999".into();
        source["created_time"] = "2026-10-17T03:31:00Z".into();
        source["last_update_time"] = "2026-10-17T03:32:00Z".into();
        let mut fill = fixtures["fills"]["fills"][0].clone();
        fill["fill_id"] = "fill-a".into();
        fill["trade_id"] = "fill-a".into();
        fill["order_id"] = "order-a".into();
        fill["ticker"] = instrument.id.symbol.as_str().into();
        fill["market_ticker"] = instrument.id.symbol.as_str().into();
        fill["exchange_index"] = 3.into();
        fill["subaccount_number"] = 0.into();
        fill["book_side"] = "bid".into();
        fill["outcome_side"] = "yes".into();
        fill["count_fp"] = "1.00".into();
        fill["yes_price_dollars"] = "0.6001".into();
        fill["no_price_dollars"] = "0.3999".into();
        fill["fee_cost"] = "0.0001".into();
        fill["created_time"] = "2026-10-17T03:31:30Z".into();
        let mut position = fixtures["positions"]["market_positions"][0].clone();
        position["ticker"] = instrument.id.symbol.as_str().into();
        position["exchange_index"] = 3.into();
        position["position_fp"] = "1.00".into();
        position["last_updated_ts"] = "2026-10-17T03:32:00Z".into();
        *peer.orders.lock().unwrap() = json!({"orders": [source], "cursor": ""});
        *peer.fills.lock().unwrap() = json!({"fills": [fill], "cursor": ""});
        *peer.positions.lock().unwrap() =
            json!({"market_positions": [position], "event_positions": [], "cursor": ""});

        let trader_id = "TEST-001".into();
        let config = LiveNodeConfig {
            environment: Environment::Live,
            trader_id,
            timeout_connection: Duration::from_secs(15),
            exec_engine: LiveExecutionEngineConfig {
                reconciliation: false,
                ..Default::default()
            },
            delay_post_stop: Duration::from_millis(50),
            ..Default::default()
        };
        let mut node = LiveNodeBuilder::from_config(config)
            .unwrap()
            .add_exec_client(
                None,
                Box::new(KalshiExecutionClientFactory::new()),
                Box::new(peer.config.clone()),
            )
            .unwrap()
            .build()
            .unwrap();
        let cache = node.kernel().cache.clone();
        cache
            .borrow_mut()
            .add_instrument(instrument.clone().into())
            .unwrap();
        let strategy_id = StrategyId::from("PROOF-001");
        let client_order_id = ClientOrderId::from("client-a");
        let mut order = OrderTestBuilder::new(OrderType::Limit)
            .trader_id(trader_id)
            .strategy_id(strategy_id)
            .instrument_id(instrument.id)
            .client_order_id(client_order_id)
            .side(OrderSide::Buy)
            .quantity(Quantity::from("2.00"))
            .price(Price::from("0.600100"))
            .build();
        order
            .apply(OrderEventAny::Accepted(OrderAccepted::new(
                order.trader_id(),
                order.strategy_id(),
                instrument.id,
                client_order_id,
                "order-a".into(),
                peer.config.account_id,
                UUID4::new(),
                UnixNanos::from(2),
                UnixNanos::from(3),
                false,
            )))
            .unwrap();
        cache
            .borrow_mut()
            .add_order(order, None, Some(*KALSHI_CLIENT_ID), false)
            .unwrap();

        let manager_fills = Arc::new(AtomicUsize::new(0));
        let manager = Rc::new(RefCell::new(
            nautilus_execution::order_manager::manager::OrderManager::new(
                node.kernel().clock(),
                Rc::clone(&cache),
                false,
            ),
        ));
        let counter = Arc::clone(&manager_fills);
        let handler = nautilus_common::msgbus::TypedHandler::from({
            let manager = Rc::clone(&manager);
            move |event: &OrderEventAny| {
                if matches!(event, OrderEventAny::Filled(_)) {
                    counter.fetch_add(1, Ordering::SeqCst);
                }
                manager.borrow_mut().handle_event(event);
            }
        });
        let topic = format!("events.order.{strategy_id}");
        msgbus::subscribe_order_events(topic.clone().into(), handler.clone(), None);
        let _manager = manager;

        if use_start {
            node.start().await.expect("LiveNode::start");
            let applied = manager_fills.load(Ordering::SeqCst) == 1
                && cache
                    .borrow()
                    .order(&client_order_id)
                    .is_some_and(|order| order.filled_qty() == Quantity::from("1.00"))
                && node
                    .kernel()
                    .exec_engine
                    .borrow()
                    .get_client(&*KALSHI_CLIENT_ID)
                    .is_some_and(|client| client.is_connected());
            assert!(
                applied,
                "start applies the discovered fill before it returns connected"
            );
            node.stop().await.expect("stop");
        } else {
            let handle = node.handle();
            let engine = node.kernel().exec_engine.clone();
            let cache = cache.clone();
            let manager_fills = Arc::clone(&manager_fills);
            let driver = async move {
                wait_until_async(
                    || async {
                        handle.is_running()
                            && manager_fills.load(Ordering::SeqCst) == 1
                            && cache
                                .borrow()
                                .order(&client_order_id)
                                .is_some_and(|order| order.filled_qty() == Quantity::from("1.00"))
                            && engine
                                .borrow()
                                .get_client(&*KALSHI_CLIENT_ID)
                                .is_some_and(|client| client.is_connected())
                    },
                    Duration::from_secs(15),
                )
                .await;
                handle.stop();
            };
            let (shutdown, ()) = tokio::join!(node.run_with_mode(NodeRunMode::Hosted), driver);
            assert!(shutdown.is_ok(), "{shutdown:?}");
        }
        msgbus::unsubscribe_order_events(topic.into(), &handler);
    })
    .await
    .unwrap();
}

const PREVIOUS_SCOPE_TICKER: &str = "KXBTC15M-26DEC131530";
const SECOND_SCOPE_TICKER: &str = "KXETH15M-26OCT162345-45";
const SCOPED_POSITION_TIMESTAMP: &str = "2026-10-17T03:32:00Z";

fn scoped_harness(
    account_id: AccountId,
) -> (
    ExecutionHarness,
    tokio::sync::mpsc::UnboundedReceiver<ExecutionEvent>,
    tokio::sync::mpsc::UnboundedReceiver<DataEvent>,
) {
    let harness = ExecutionHarness::new(
        "TEST-001".into(),
        *KALSHI_CLIENT_ID,
        account_id,
        bootstrap_instrument().into(),
    );
    let (send, output) = tokio::sync::mpsc::unbounded_channel();
    replace_exec_event_sender(send);
    let (send, data) = tokio::sync::mpsc::unbounded_channel();
    replace_data_event_sender(send);
    (harness, output, data)
}

fn scoped_client(
    peer: &Peer,
    config: &dyn ClientConfig,
) -> (
    ExecutionHarness,
    Box<dyn ExecutionClient>,
    tokio::sync::mpsc::UnboundedReceiver<ExecutionEvent>,
    tokio::sync::mpsc::UnboundedReceiver<DataEvent>,
) {
    let (harness, output, data) = scoped_harness(peer.config.account_id);
    let mut client = KalshiExecutionClientFactory::new()
        .create(
            harness.trader_id(),
            harness.client_id().as_str(),
            config,
            harness.cache().clone().into(),
            harness.clock().clone(),
        )
        .unwrap();
    client.start().unwrap();
    (harness, client, output, data)
}

#[rstest]
#[case::primary(0, KalshiEnvironment::Demo, vec![])]
#[case::numbered(7, KalshiEnvironment::Production, vec![SECOND_SCOPE_TICKER])]
#[tokio::test]
async fn declared_opening_survives_client_lifecycle(
    #[case] subaccount: u32,
    #[case] environment: KalshiEnvironment,
    #[case] other_tickers: Vec<&str>,
) {
    tokio::time::timeout(Duration::from_secs(140), async {
        let peer = Peer::with_scope(None, 2, subaccount).await;
        let instrument = bootstrap_instrument();
        let opening_time = "2026-10-17T03:30:00Z".parse::<UnixNanos>().unwrap();
        let mut config = peer.config.clone();
        config.environment = environment;
        config.account_id = AccountId::new(format!("KALSHI-OPEN-{subaccount}"));
        let account_id = config.account_id;
        let mut tickers = other_tickers;
        if !tickers.is_empty() {
            tickers.push(instrument.id.symbol.as_str());
            tickers.sort_unstable();
            peer.scoped_positions.enabled.store(true, Ordering::SeqCst);
            *peer.positions.lock().unwrap() =
                position_page(vec![scoped_position(PREVIOUS_SCOPE_TICKER, "1.00")], "");
        }
        let ids = tickers
            .iter()
            .map(|ticker| parse_instrument_id(ticker).unwrap())
            .collect();
        let scoped = config
            .with_instrument_ids(ids)
            .with_opening_window(&instrument, opening_time)
            .unwrap()
            .with_opening_window(&instrument, opening_time)
            .unwrap();
        let (harness, mut output, _data) = scoped_harness(account_id);
        let build = || {
            KalshiExecutionClientFactory::build(
                harness.trader_id(),
                harness.client_id().as_str(),
                &scoped.clone(),
                harness.cache().clone().into(),
                harness.clock().clone(),
            )
            .unwrap()
        };
        let mut client = build();
        let opening = *client.opening_window().unwrap();
        assert_eq!(opening.environment(), environment);
        assert_eq!(opening.account_id(), client.account_id());
        assert_eq!(opening.account_id(), account_id);
        assert_eq!(opening.subaccount(), subaccount);
        assert_eq!(opening.exchange_index(), 3);
        assert_eq!(opening.instrument_id(), instrument.id);
        assert_eq!(opening.opening_time(), opening_time);
        assert!(
            peer.scoped_positions
                .request_lines
                .lock()
                .unwrap()
                .is_empty()
        );
        assert!(peer.subscription_payloads.lock().unwrap().is_empty());

        client.start().unwrap();
        let mut sessions = Vec::new();
        for phase in ["opening", "reconnect", "reset", "replacement"] {
            if matches!(phase, "reconnect" | "reset") {
                advance_balance_interval().await;
            }
            assert_eq!(client.opening_window(), Some(&opening), "{phase}");
            let queued = connect_consuming_accounts(&mut client, &mut output).await;
            assert!(queued.is_empty(), "{phase}: {queued:?}");
            assert!(client.is_connected(), "{phase}");
            assert_eq!(client.opening_window(), Some(&opening), "{phase}");
            let account = client.get_account().unwrap().last_event().unwrap();
            let session = account.info.unwrap()["kalshi_session"].clone();
            assert!(
                session.is_string() && !sessions.contains(&session),
                "{phase}"
            );
            sessions.push(session);

            match phase {
                "opening" => {
                    *peer.notification.lock().unwrap() = Some(json!({"type":"disconnect"}));
                    peer.notification_ready.notify_one();
                    wait_until_async(|| async { !client.is_connected() }, Duration::from_secs(5))
                        .await;
                    assert_eq!(client.opening_window(), Some(&opening));
                }
                "reconnect" => {
                    client.stop().unwrap();
                    assert_eq!(client.opening_window(), Some(&opening));
                    client.reset().unwrap();
                    assert_eq!(client.opening_window(), Some(&opening));
                    client.start().unwrap();
                }
                "reset" => {
                    client.disconnect().await.unwrap();
                    client.dispose().unwrap();
                    client = build();
                    client.start().unwrap();
                }
                _ => client.disconnect().await.unwrap(),
            }
        }

        let subscriptions = peer.subscription_payloads.lock().unwrap();
        let position_subscriptions: Vec<_> = subscriptions
            .iter()
            .filter(|subscription| subscription["channels"] == json!(["market_positions"]))
            .collect();
        assert_eq!(position_subscriptions.len(), sessions.len());
        for subscription in position_subscriptions {
            if tickers.is_empty() {
                assert!(subscription.get("market_tickers").is_none());
            } else {
                assert_eq!(subscription["market_tickers"], json!(tickers));
            }
        }
        no_previous_position_dependencies(&peer);
    })
    .await
    .unwrap();
}

#[rstest]
#[case::foreign_venue("venue", "instrument venue must be KALSHI")]
#[case::invalid_ticker("ticker", "invalid Kalshi ticker")]
#[case::wrong_symbol("symbol", "market ticker does not match")]
#[case::wrong_shard("shard", "shard mismatch")]
#[case::wrong_opening_time("time", "must match the instrument activation timestamp")]
#[case::invalid_interval("interval", "invalid instrument lifecycle interval")]
#[case::non_usd("currency", "expected a USD Kalshi binary market")]
#[case::out_of_scope("scope", "outside the position scope")]
#[case::duplicate_scope("duplicate", "instrument_ids")]
#[case::invalid_subaccount("subaccount", "must be in [0, 63]")]
#[case::conflicting_opening("conflict", "a different opening window is already declared")]
#[tokio::test]
async fn invalid_opening_declarations_fail_before_transport(
    #[case] fault: &str,
    #[case] reason: &str,
) {
    let peer = Peer::new(None).await;
    let mut config = peer.config.clone();
    let mut instrument = bootstrap_instrument();
    let mut opening_time = instrument.activation_ns;
    let mut ids = Vec::new();
    match fault {
        "venue" => instrument.id = InstrumentId::from("WINDOW.OTHER"),
        "ticker" => instrument.id = InstrumentId::from("BAD_TICKER.KALSHI"),
        "symbol" => instrument.raw_symbol = "OTHER".into(),
        "shard" => config.exchange_index = 4,
        "time" => opening_time = UnixNanos::from(opening_time.as_u64() + 1),
        "interval" => instrument.expiration_ns = instrument.activation_ns,
        "currency" => instrument.currency = Currency::EUR(),
        "scope" => ids.push(parse_instrument_id(SECOND_SCOPE_TICKER).unwrap()),
        "duplicate" => ids.extend([instrument.id; 2]),
        "subaccount" => config.subaccount = 64,
        "conflict" => {}
        _ => unreachable!("{fault}"),
    }
    let scoped = config.with_instrument_ids(ids);
    let result = if fault == "conflict" {
        let checked = scoped
            .with_opening_window(&instrument, opening_time)
            .unwrap();
        let definitions: Value =
            serde_json::from_str(include_str!("../../test_data/instruments.json")).unwrap();
        let mut market: Market =
            serde_json::from_value(definitions["definitions"]["settled"]["market"].clone())
                .unwrap();
        let mut event: Event =
            serde_json::from_value(definitions["definitions"]["settled"]["event"].clone()).unwrap();
        market.exchange_index = Field::Value(3);
        event.exchange_index = Field::Value(3);
        let previous = parse_instrument(&market, &event, UnixNanos::from(1)).unwrap();
        checked.with_opening_window(&previous, previous.activation_ns)
    } else {
        scoped.with_opening_window(&instrument, opening_time)
    };
    let error = result.unwrap_err().to_string();
    assert!(error.contains(reason), "{error}");
    assert!(
        peer.scoped_positions
            .request_lines
            .lock()
            .unwrap()
            .is_empty()
    );
    assert!(peer.subscription_payloads.lock().unwrap().is_empty());
}

fn assert_scoped_instrument_publications(
    data: &mut tokio::sync::mpsc::UnboundedReceiver<DataEvent>,
    expected: &[InstrumentId],
) {
    let mut published = Vec::new();
    while let Ok(event) = data.try_recv() {
        let DataEvent::Data(Data::Instrument(instrument)) = event else {
            panic!("expected an instrument publication, got {event:?}");
        };
        published.push(instrument.id());
    }
    published.sort_unstable();
    let mut expected = expected.to_vec();
    expected.sort_unstable();
    assert_eq!(published, expected);
}

fn scoped_position(ticker: &str, net: &str) -> Value {
    json!({
        "ticker": ticker, "exchange_index": 3, "total_traded_dollars": "0.00",
        "position_fp": net, "market_exposure_dollars": "0.00",
        "realized_pnl_dollars": "0.00", "fees_paid_dollars": "0.00",
        "last_updated_ts": SCOPED_POSITION_TIMESTAMP,
    })
}

fn position_page(rows: Vec<Value>, cursor: &str) -> Value {
    json!({"market_positions": rows, "event_positions": [], "cursor": cursor})
}

fn previous_settlement_notice() -> Value {
    json!({
        "type": "market_position",
        "msg": {
            "market_ticker": PREVIOUS_SCOPE_TICKER, "exchange_index": 3, "subaccount": 0,
            "user_id": "scoped-test-user", "position_fp": "0.00", "volume_fp": "1.00",
            "position_cost_dollars": "0.00", "realized_pnl_dollars": "0.40",
            "fees_paid_dollars": "0.00", "position_fee_cost_dollars": "0.00",
        },
    })
}

fn no_previous_position_dependencies(peer: &Peer) {
    let targets = peer.scoped_positions.targets.lock().unwrap();
    assert!(
        targets
            .iter()
            .all(|target| !target.contains(PREVIOUS_SCOPE_TICKER)),
        "{targets:?}"
    );
}

#[rstest]
#[case::unsettled("1.00", "0.60", "0.00")]
#[case::exited("0.00", "0.00", "0.40")]
#[tokio::test]
async fn scoped_startup_reconciles_and_accepts_a_post_only_order_with_previous_exposure(
    #[case] previous_net: &str,
    #[case] previous_exposure: &str,
    #[case] previous_pnl: &str,
) {
    tokio::time::timeout(Duration::from_secs(15), async {
        let peer = Peer::scoped(None).await;
        peer.market.lock().unwrap()["open_time"] = "2020-01-01T00:00:00Z".into();
        peer.market.lock().unwrap()["close_time"] = "2100-01-01T00:00:00Z".into();
        let mut previous = scoped_position(PREVIOUS_SCOPE_TICKER, previous_net);
        previous["total_traded_dollars"] = "0.60".into();
        previous["market_exposure_dollars"] = previous_exposure.into();
        previous["realized_pnl_dollars"] = previous_pnl.into();
        *peer.positions.lock().unwrap() = position_page(vec![previous], "");

        let id = bootstrap_instrument().id;
        let config = peer.config.clone().with_instrument_ids(vec![id]);
        let (harness, mut client, mut output, _data) = scoped_client(&peer, &config);
        if previous_net == "0.00" {
            let mut previous_definition = bootstrap_instrument();
            previous_definition.id = parse_instrument_id(PREVIOUS_SCOPE_TICKER).unwrap();
            harness
                .cache()
                .borrow_mut()
                .add_instrument(previous_definition.into())
                .unwrap();
        }
        let queued = connect_consuming_accounts(client.as_mut(), &mut output).await;
        assert!(queued.is_empty(), "{queued:?}");
        assert!(client.is_connected());
        assert!(!client.provides_bulk_position_coverage(id));

        let mass = client.generate_mass_status(Some(0)).await.unwrap().unwrap();
        assert!(mass.position_reports().is_empty());
        harness.register_client(client).unwrap();
        let mut manager = ExecutionManager::new(
            harness.clock().clone(),
            harness.cache().clone(),
            ExecutionManagerConfig {
                trader_id: harness.trader_id(),
                ..Default::default()
            },
        )
        .unwrap();
        let result = manager.reconcile_execution_mass_status(&mass, harness.exec_engine());
        assert!(result.events.is_empty() && result.unresolved_positions.is_empty());

        let order = native_order(&harness, "SCOPED-SUBMIT", OrderSide::Buy, true);
        let order_id = order.client_order_id();
        peer.submissions.ack_gate.add_permits(1);
        native_submit(&harness, &order, None);
        loop {
            let event = output.recv().await.unwrap();
            let accepted = matches!(
                &event,
                ExecutionEvent::Order(OrderEventAny::Accepted(accepted))
                    if accepted.client_order_id == order_id
            );
            AsyncRunner::handle_exec_event(event);
            if accepted {
                break;
            }
        }
        assert_eq!(native_status(&harness, order_id), OrderStatus::Accepted);
        let writes = peer.submissions.writes.lock().unwrap().clone();
        assert_eq!(writes.len(), 1);
        assert_eq!(writes[0]["post_only"], true);
        assert_eq!(writes[0]["ticker"], id.symbol.as_str());
        assert!(
            harness
                .cache()
                .borrow()
                .positions(None, None, None, None, None)
                .is_empty()
        );
        no_previous_position_dependencies(&peer);
        native_disconnect(&harness).await;
    })
    .await
    .unwrap();
}

#[rstest]
#[case::transport(true)]
#[case::opening_cash(false)]
#[tokio::test]
async fn scoped_startup_rejects_missing_transport_or_opening_cash(#[case] transport: bool) {
    tokio::time::timeout(Duration::from_secs(15), async {
        let mut peer = Peer::scoped((!transport).then_some("/portfolio/balance")).await;
        if transport {
            peer.websocket.abort();
            assert!((&mut peer.websocket).await.unwrap_err().is_cancelled());
        }
        let config = peer
            .config
            .clone()
            .with_instrument_ids(vec![bootstrap_instrument().id]);
        let (harness, mut client, mut output, _data) = scoped_client(&peer, &config);
        client.connect().await.unwrap_err();
        assert!(!client.is_connected());
        assert!(output.try_recv().is_err());
        assert!(
            harness
                .cache()
                .borrow()
                .account(&peer.config.account_id)
                .is_none()
        );
        let order = native_order(&harness, "SCOPED-STARTUP-FAILED", OrderSide::Buy, true);
        harness
            .cache()
            .borrow_mut()
            .add_order(order.clone(), None, Some(harness.client_id()), false)
            .unwrap();
        let command = SubmitOrder::from_order(
            &order,
            harness.trader_id(),
            Some(harness.client_id()),
            None,
            UUID4::new(),
            get_atomic_clock_realtime().get_time_ns(),
        );
        assert!(client.submit_order(command).is_err());
        assert!(peer.submissions.writes.lock().unwrap().is_empty());
        if !transport {
            assert_eq!(peer.subscriptions.lock().unwrap().len(), 3);
        }
    })
    .await
    .unwrap();
}

#[rstest]
#[case::positive("0.75", false)]
#[case::negative("-0.75", false)]
#[case::positive_with_previous_notice("0.75", true)]
#[case::negative_with_previous_notice("-0.75", true)]
#[tokio::test]
async fn scoped_startup_preserves_cold_opening_failure(#[case] net: &str, #[case] notify: bool) {
    tokio::time::timeout(Duration::from_secs(15), async {
        let peer = Peer::scoped(None).await;
        let id = bootstrap_instrument().id;
        *peer.positions.lock().unwrap() =
            position_page(vec![scoped_position(id.symbol.as_str(), net)], "");
        let selection = peer.config.clone().with_instrument_ids(vec![id]);
        let (_harness, mut client, mut output, mut data) = scoped_client(&peer, &selection);
        if notify {
            peer.cutoff_gate
                .forget_permits(peer.cutoff_gate.available_permits());
        }
        let started = tokio::time::Instant::now();
        let error = {
            let cutoff = peer.cutoff_read.notified();
            let connect = client.connect();
            tokio::pin!(connect);
            let result = if notify {
                tokio::select! {
                    () = cutoff => {
                        *peer.notification.lock().unwrap() = Some(previous_settlement_notice());
                        peer.notification_ready.notify_one();
                        peer.scoped_positions.notice_sent.notified().await;
                        peer.cutoff_gate.add_permits(2);
                        connect.await
                    }
                    result = &mut connect => panic!("startup ended before collection: {result:?}"),
                }
            } else {
                connect.await
            };
            result.unwrap_err()
        };
        assert_eq!(
            error.to_string(),
            "KALSHI_OPENING_CONTEXT_REQUIRED: position cycle lacks cached opening authority; restore complete cached orders and positions"
        );
        assert!(started.elapsed() < Duration::from_secs(peer.config.ws_timeout_secs));
        assert_eq!(peer.cutoff_reads.load(Ordering::SeqCst), 2);
        assert_scoped_instrument_publications(&mut data, &[id]);
        assert!(!client.is_connected());
        assert!(output.try_recv().is_err());
        no_previous_position_dependencies(&peer);
    })
    .await
    .unwrap();
}

#[rstest]
#[case::original(false)]
#[case::explicit_empty(true)]
#[tokio::test]
async fn scoped_config_empty_matches_unrestricted_cold_opening(#[case] empty: bool) {
    tokio::time::timeout(Duration::from_secs(15), async {
        let peer = Peer::scoped(None).await;
        let id = bootstrap_instrument().id;
        let original = peer.config.clone();
        let explicit = original.clone().with_instrument_ids(Vec::new());
        let config: &dyn ClientConfig = if empty { &explicit } else { &original };
        *peer.positions.lock().unwrap() =
            position_page(vec![scoped_position(id.symbol.as_str(), "-1.00")], "");
        let (_harness, mut client, _output, mut data) = scoped_client(&peer, config);
        let error = client.connect().await.unwrap_err();
        assert!(
            format!("{error:#}").contains("KALSHI_OPENING_CONTEXT_REQUIRED"),
            "{error:#}"
        );
        assert_scoped_instrument_publications(&mut data, &[id]);
        assert!(!client.is_connected());
        assert!(
            peer.scoped_positions
                .targets
                .lock()
                .unwrap()
                .iter()
                .any(|target| {
                    target.starts_with("/portfolio/positions?")
                        && query_value(target, "ticker").is_none()
                })
        );
    })
    .await
    .unwrap();
}

#[rstest]
#[case::flat("0.00")]
#[case::cold_opening("1.00")]
#[tokio::test]
async fn scoped_multiple_markets_continue_past_an_excluded_first_page(#[case] second_net: &str) {
    tokio::time::timeout(Duration::from_secs(80), async {
        let peer = Peer::scoped(None).await;
        let instrument = bootstrap_instrument();
        let second_event = "KXETH15M-26OCT162345";
        let second_series = "KXETH15M";
        let definitions: Value =
            serde_json::from_str(include_str!("../../test_data/instruments.json")).unwrap();
        let mut market = peer.market.lock().unwrap().clone();
        market["ticker"] = SECOND_SCOPE_TICKER.into();
        market["event_ticker"] = second_event.into();
        let mut event = definitions["definitions"]["live"]["event"].clone();
        event["event_ticker"] = second_event.into();
        event["series_ticker"] = second_series.into();
        event["exchange_index"] = 3.into();
        let mut series = definitions["series"]["series"].clone();
        series["ticker"] = second_series.into();
        series["exchange_index"] = 3.into();
        let second = parse_instrument(
            &serde_json::from_value(market.clone()).unwrap(),
            &serde_json::from_value(event.clone()).unwrap(),
            UnixNanos::from(1),
        )
        .unwrap();
        peer.market_overrides
            .lock()
            .unwrap()
            .insert(SECOND_SCOPE_TICKER.into(), market);
        peer.scoped_positions
            .event_overrides
            .lock()
            .unwrap()
            .insert(second_event.into(), event);
        peer.scoped_positions
            .series_overrides
            .lock()
            .unwrap()
            .insert(second_series.into(), series);

        let selected = vec![instrument.id, second.id];
        let config = peer.config.clone().with_instrument_ids(selected.clone());
        let (harness, mut client, mut output, mut data) = scoped_client(&peer, &config);
        let mut previous = instrument.clone();
        previous.id = parse_instrument_id(PREVIOUS_SCOPE_TICKER).unwrap();
        for definition in [previous, second] {
            harness
                .cache()
                .borrow_mut()
                .add_instrument(definition.into())
                .unwrap();
        }
        peer.scoped_positions.pages.lock().unwrap().extend([
            (
                String::new(),
                position_page(
                    vec![scoped_position(PREVIOUS_SCOPE_TICKER, "1.00")],
                    "second",
                ),
            ),
            (
                "second".to_string(),
                position_page(
                    vec![
                        scoped_position(instrument.id.symbol.as_str(), "0.00"),
                        scoped_position(SECOND_SCOPE_TICKER, second_net),
                    ],
                    "",
                ),
            ),
        ]);

        let assert_private_continuation = |from: usize| {
            let targets = peer.scoped_positions.targets.lock().unwrap();
            assert!(
                targets[from..].iter().any(|target| {
                    target.starts_with("/portfolio/positions?")
                        && query_value(target, "ticker").is_none()
                        && query_value(target, "cursor") == Some("second")
                }),
                "private recovery requests: {:?}",
                &targets[from..]
            );
        };
        if second_net != "0.00" {
            let error = client.connect().await.unwrap_err();
            let error = format!("{error:#}");
            assert!(error.contains("KALSHI_OPENING_CONTEXT_REQUIRED"), "{error}");
            assert!(!client.is_connected());
            assert_private_continuation(0);
            assert_scoped_instrument_publications(&mut data, &selected);
        } else {
            let mut tickers: Vec<_> = selected.iter().map(|id| id.symbol.as_str()).collect();
            tickers.sort_unstable();
            for connection in 0..2 {
                if connection == 1 {
                    advance_balance_interval().await;
                }
                let before_connect = peer.scoped_positions.targets.lock().unwrap().len();
                let before_subscriptions = peer.subscription_payloads.lock().unwrap().len();
                let queued = connect_consuming_accounts(client.as_mut(), &mut output).await;
                assert!(client.is_connected());
                assert_private_continuation(before_connect);
                if connection == 0 {
                    assert_scoped_instrument_publications(&mut data, &selected);
                }
                {
                    let subscriptions = peer.subscription_payloads.lock().unwrap();
                    let session = &subscriptions[before_subscriptions..];
                    assert_eq!(session.len(), 3, "{session:?}");
                    for channel in ["market_positions", "user_orders", "fill"] {
                        let mut matches = session
                            .iter()
                            .filter(|subscription| subscription["channels"] == json!([channel]));
                        let subscription = matches.next().unwrap_or_else(|| {
                            panic!("missing {channel} subscription in {session:?}")
                        });
                        assert!(
                            matches.next().is_none(),
                            "duplicate {channel} in {session:?}"
                        );
                        if channel == "market_positions" {
                            assert_eq!(subscription["market_tickers"], json!(tickers));
                        } else {
                            assert!(subscription.get("market_tickers").is_none());
                        }
                    }
                }
                replay_bootstrap(&queued);
                let mass = client.generate_mass_status(Some(0)).await.unwrap().unwrap();
                let reports = mass.position_reports();
                assert_eq!(reports.len(), 2);
                for id in &selected {
                    assert_eq!(reports[id].len(), 1);
                    assert_eq!(reports[id][0].quantity, Quantity::from("0.00"));
                }
                client.disconnect().await.unwrap();
            }
            assert_eq!(peer.subscription_payloads.lock().unwrap().len(), 6);
        }
        no_previous_position_dependencies(&peer);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn scoped_zero_lookback_omits_unavailable_previous_definition_and_propagates_selected_failure()
 {
    tokio::time::timeout(Duration::from_secs(15), async {
        let peer = Peer::scoped(None).await;
        let id = bootstrap_instrument().id;
        let config = peer.config.clone().with_instrument_ids(vec![id]);
        peer.scoped_positions
            .missing_markets
            .lock()
            .unwrap()
            .push(PREVIOUS_SCOPE_TICKER.into());
        *peer.positions.lock().unwrap() = position_page(
            vec![
                scoped_position(PREVIOUS_SCOPE_TICKER, "-1.00"),
                scoped_position(id.symbol.as_str(), "0.00"),
            ],
            "",
        );
        let (harness, mut client, mut output, mut data) = scoped_client(&peer, &config);
        let queued = connect_consuming_accounts(client.as_mut(), &mut output).await;
        assert!(client.is_connected());
        assert_scoped_instrument_publications(&mut data, &[id]);
        replay_bootstrap(&queued);
        let mass = client.generate_mass_status(Some(0)).await.unwrap().unwrap();
        let reports = mass.position_reports();
        assert_eq!(reports.len(), 1);
        assert_eq!(reports[&id].len(), 1);
        assert_eq!(reports[&id][0].quantity, Quantity::from("0.00"));
        harness.register_client(client).unwrap();
        assert_eq!(mass.client_id, harness.client_id());
        assert!(
            harness
                .exec_engine()
                .borrow()
                .get_client(&mass.client_id)
                .is_some_and(|client| client.is_connected())
        );
        let mut manager = ExecutionManager::new(
            harness.clock().clone(),
            harness.cache().clone(),
            ExecutionManagerConfig {
                trader_id: harness.trader_id(),
                ..Default::default()
            },
        )
        .unwrap();
        let topic = MessagingSwitchboard::reconciliation_raw_position_status_report_topic();
        let (handler, saver) = get_any_saving_handler::<PositionStatusReport>(None);
        msgbus::subscribe_any(topic.into(), handler.clone(), None);
        let result = manager.reconcile_execution_mass_status(&mass, harness.exec_engine());
        msgbus::unsubscribe_any(topic.into(), &handler);
        let published = saver.get_messages();
        assert_eq!(published.len(), 1, "{published:?}");
        let report = &published[0];
        assert_eq!(report.account_id, peer.config.account_id);
        assert_eq!(report.instrument_id, id);
        assert_eq!(report.position_side, PositionSide::Flat);
        assert_eq!(report.quantity, Quantity::from("0.00"));
        let timestamp = SCOPED_POSITION_TIMESTAMP
            .parse::<jiff::Timestamp>()
            .unwrap();
        assert_eq!(
            report.ts_last,
            UnixNanos::from(u64::try_from(timestamp.as_nanosecond()).unwrap())
        );
        assert!(result.unresolved_positions.is_empty());
        assert!(result.events.is_empty(), "{:?}", result.events);
        assert!(
            result.external_orders.is_empty(),
            "{:?}",
            result.external_orders
        );
        native_disconnect(&harness).await;

        let clock: Rc<RefCell<dyn Clock>> = Rc::new(RefCell::new(VirtualClock::new()));
        let cache = Rc::new(RefCell::new(Cache::default()));
        let client = KalshiExecutionClientFactory::new()
            .create("TEST-001".into(), "KALSHI", &config, cache.into(), clock)
            .unwrap();
        peer.scoped_positions
            .missing_markets
            .lock()
            .unwrap()
            .push(id.symbol.to_string());
        let before_control = peer.scoped_positions.targets.lock().unwrap().len();
        let error = client.generate_mass_status(Some(0)).await.unwrap_err();
        assert!(format!("{error:#}").contains("404"), "{error:#}");
        {
            let targets = peer.scoped_positions.targets.lock().unwrap();
            assert!(targets[before_control..].contains(&format!("/markets/{}", id.symbol)));
            assert!(
                targets[before_control..].contains(&format!("/historical/markets/{}", id.symbol))
            );
        }
        no_previous_position_dependencies(&peer);
    })
    .await
    .unwrap();
}

#[derive(Debug)]
struct PromptFillProbe {
    core: StrategyCore,
    expected_cache: Rc<RefCell<Cache>>,
    fills: Rc<RefCell<Vec<OrderFilled>>>,
    filled: Rc<tokio::sync::Notify>,
}

impl DataActor for PromptFillProbe {}

nautilus_strategy!(PromptFillProbe, {
    fn on_order_filled(&mut self, fill: &OrderFilled) {
        assert!(Rc::ptr_eq(&self.cache_rc(), &self.expected_cache));
        let cache = self.cache_ref();
        let order = cache.order_ref(&fill.client_order_id).unwrap();
        assert_eq!(order.price(), Some(Price::from("0.600000")));
        assert_eq!(order.filled_qty(), Quantity::from("0.25"));
        assert_eq!(order.leaves_qty(), Quantity::from("1.75"));
        assert_eq!(order.trade_ids(), [&fill.trade_id]);
        self.fills.borrow_mut().push(fill.clone());
        self.filled.notify_one();
    }
});

#[tokio::test]
async fn running_strategy_receives_bound_fill_before_held_cutoff_returns() {
    prompt_fill_during_http(PromptRead::Cutoff).await;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum PromptRead {
    Cutoff,
    Balance,
    PositionMarket,
    Settlement,
    OtherDefinition,
    OwnDefinition,
    CutoffWithConflictingReplay,
}

#[rstest]
#[case::balance(PromptRead::Balance)]
#[case::position_market(PromptRead::PositionMarket)]
#[case::settlement(PromptRead::Settlement)]
#[case::other_definition(PromptRead::OtherDefinition)]
#[case::own_definition(PromptRead::OwnDefinition)]
#[case::contradictory_replay(PromptRead::CutoffWithConflictingReplay)]
#[tokio::test]
async fn running_strategy_receives_bound_fill_during_recovery(#[case] held: PromptRead) {
    prompt_fill_during_http(held).await;
}

async fn prompt_fill_during_http(held: PromptRead) {
    const OTHER: &str = "KXBTC15M-26OCT162330-30";
    let _node = LIVE_NODE.lock().await;
    let peer = Peer::with_timeout(None, 25).await;
    if held == PromptRead::Balance {
        peer.scoped_positions
            .heartbeat_enabled
            .store(true, Ordering::SeqCst);
    }
    {
        let mut market = peer.market.lock().unwrap();
        market["open_time"] = "2020-01-01T00:00:00Z".into();
        market["close_time"] = "2100-01-01T00:00:00Z".into();
    }
    peer.balance.lock().unwrap()["balance_dollars"] = "10.0001".into();
    let instrument = bootstrap_instrument();
    let instrument_id = instrument.id;
    let mut other_market = peer.market.lock().unwrap().clone();
    other_market["ticker"] = OTHER.into();
    if held == PromptRead::PositionMarket {
        other_market["exchange_index"] = 2.into();
    }
    peer.market_overrides
        .lock()
        .unwrap()
        .insert(OTHER.to_owned(), other_market);
    if held == PromptRead::Settlement {
        *peer.positions.lock().unwrap() = position_page(vec![scoped_position(OTHER, "0.00")], "");
    }
    let adapter_config = peer.config.clone().with_instrument_ids(match held {
        PromptRead::Cutoff | PromptRead::Balance | PromptRead::CutoffWithConflictingReplay => {
            vec![instrument_id]
        }
        _ => Vec::new(),
    });
    let trader_id = "TEST-001".into();
    let account_id = peer.config.account_id;
    let strategy_id = StrategyId::from("PROMPT-001");
    let client_id = Some(*KALSHI_CLIENT_ID);
    let order = OrderTestBuilder::new(OrderType::Limit)
        .trader_id(trader_id)
        .strategy_id(strategy_id)
        .instrument_id(instrument_id)
        .client_order_id("prompt-fill-order".into())
        .side(OrderSide::Buy)
        .quantity(Quantity::from("2.00"))
        .price(Price::from("0.600000"))
        .time_in_force(TimeInForce::Gtc)
        .build();
    let id = order.client_order_id();
    let config = LiveNodeConfig {
        environment: Environment::Live,
        trader_id,
        exec_engine: LiveExecutionEngineConfig {
            reconciliation: false,
            ..Default::default()
        },
        delay_post_stop: Duration::from_millis(50),
        ..Default::default()
    };
    let mut node = LiveNodeBuilder::from_config(config)
        .unwrap()
        .add_exec_client(
            None,
            Box::new(KalshiExecutionClientFactory::new()),
            Box::new(adapter_config),
        )
        .unwrap()
        .build()
        .unwrap();
    let cache = Rc::clone(&node.kernel().cache);
    cache
        .borrow_mut()
        .add_instrument(instrument.into())
        .unwrap();
    let fills = Rc::new(RefCell::new(Vec::new()));
    let filled = Rc::new(tokio::sync::Notify::new());
    node.add_strategy(PromptFillProbe {
        core: StrategyCore::new(StrategyConfig {
            strategy_id: Some(strategy_id),
            order_id_tag: Some("001".to_string()),
            ..Default::default()
        }),
        expected_cache: Rc::clone(&cache),
        fills: Rc::clone(&fills),
        filled: Rc::clone(&filled),
    })
    .unwrap();
    let handle = node.handle();
    let engine = Rc::clone(&node.kernel().exec_engine);
    let connected = || {
        engine
            .borrow()
            .get_client(&*KALSHI_CLIENT_ID)
            .unwrap()
            .is_connected()
    };
    let balance_sampled_at = || {
        cache
            .borrow()
            .account(&account_id)
            .unwrap()
            .last_event()
            .unwrap()
            .info
            .unwrap()["kalshi_balance_sampled_at"]
            .as_u64()
            .unwrap()
    };
    let refresh = || {
        msgbus::send_trading_command(
            MessagingSwitchboard::exec_engine_queue_execute(),
            TradingCommand::QueryOrder(QueryOrder::new(
                trader_id,
                client_id,
                strategy_id,
                instrument_id,
                id,
                Some("native-1".into()),
                UUID4::new(),
                get_atomic_clock_realtime().get_time_ns(),
                None,
                None,
            )),
        );
    };
    let driver = async {
        wait_until_async(|| async { handle.is_running() }, Duration::from_secs(8)).await;
        let mut market_hold = match held {
            PromptRead::OwnDefinition => {
                Some(peer.park_next_market_response(instrument_id.symbol.as_str()))
            }
            PromptRead::PositionMarket | PromptRead::Settlement | PromptRead::OtherDefinition => {
                Some(peer.park_next_market_response(OTHER))
            }
            _ => None,
        };
        peer.submissions.ack_gate.add_permits(1);
        msgbus::send_trading_command(
            MessagingSwitchboard::exec_engine_queue_execute(),
            TradingCommand::SubmitOrder(SubmitOrder::from_order(
                &order,
                trader_id,
                client_id,
                None,
                UUID4::new(),
                get_atomic_clock_realtime().get_time_ns(),
            )),
        );
        wait_until_async(
            || async {
                (held == PromptRead::OwnDefinition || connected())
                    && cache.borrow().order_ref(&id).is_some_and(|order| {
                        order.status() == OrderStatus::Accepted
                            && order.venue_order_id() == Some("native-1".into())
                    })
            },
            Duration::from_secs(5),
        )
        .await;

        let before_balance = balance_sampled_at();
        let before_read = peer.scoped_positions.targets.lock().unwrap().len();
        match held {
            PromptRead::Cutoff | PromptRead::CutoffWithConflictingReplay => {
                peer.cutoff_gate
                    .forget_permits(peer.cutoff_gate.available_permits());
                let seen = peer.cutoff_reads.load(Ordering::SeqCst);
                refresh();
                wait_until_cutoff_after(&peer, seen).await;
            }
            PromptRead::Balance => {
                let subscriptions = peer.subscriptions.lock().unwrap().len();
                assert_eq!(peer.sessions.load(Ordering::SeqCst), 1);
                peer.balance_gate
                    .forget_permits(peer.balance_gate.available_permits());
                let seen = peer.balance_reads.load(Ordering::SeqCst);
                // The production account worker samples every 60 seconds.
                wait_until_async(
                    || async { peer.balance_reads.load(Ordering::SeqCst) > seen },
                    Duration::from_secs(65),
                )
                .await;
                assert_eq!(peer.balance_gate.available_permits(), 0);
                assert_eq!(balance_sampled_at(), before_balance);
                assert!(connected(), "the original connection must still be active");
                assert_eq!(peer.sessions.load(Ordering::SeqCst), 1);
                assert_eq!(peer.subscriptions.lock().unwrap().len(), subscriptions);
                assert!(peer.scoped_positions.heartbeat_pongs.load(Ordering::SeqCst) > 0);
            }
            PromptRead::OwnDefinition => {}
            PromptRead::PositionMarket | PromptRead::Settlement => {
                let mut notice = json!({
                    "type": "market_position", "msg": {
                        "market_ticker": OTHER, "subaccount": 0, "position_fp": "0.00",
                        "volume_fp": "0.00", "realized_pnl_dollars": "0.00",
                        "fees_paid_dollars": "0.00",
                    },
                });
                if held == PromptRead::Settlement {
                    let mut markets = peer.market_overrides.lock().unwrap();
                    let market = markets.get_mut(OTHER).unwrap();
                    market["status"] = "finalized".into();
                    market["settlement_value_dollars"] = "1.00".into();
                    market["settlement_ts"] = "2026-10-17T03:33:00Z".into();
                    let mut current = peer.positions.lock().unwrap();
                    *peer.positions_settled.lock().unwrap() =
                        std::mem::replace(&mut *current, position_page(Vec::new(), ""));
                    // A scoped notice makes the flat position eligible for settlement recovery
                    // and leaves the held market read to settlement preparation.
                    notice["msg"]["exchange_index"] = peer.config.exchange_index.into();
                }
                *peer.notification.lock().unwrap() = Some(notice);
                peer.notification_ready.notify_one();
                peer.scoped_positions.notice_sent.notified().await;
            }
            PromptRead::OtherDefinition => {
                *peer.positions.lock().unwrap() =
                    position_page(vec![scoped_position(OTHER, "0.00")], "");
                refresh();
            }
        }
        if let Some((requested, _)) = &mut market_hold {
            tokio::time::timeout(Duration::from_secs(5), requested)
                .await
                .unwrap_or_else(|_| panic!("market request for {held:?} did not reach its gate"))
                .unwrap();
        }
        if held == PromptRead::Settlement {
            assert!(
                peer.scoped_positions.targets.lock().unwrap()[before_read..]
                    .iter()
                    .any(|target| target.starts_with("/portfolio/positions?")
                        && query_value(target, "ticker") == Some(OTHER)
                        && query_value(target, "settlement_status") == Some("settled"))
            );
        }
        let parked = peer.cutoff_reads.load(Ordering::SeqCst);
        let created = maker_parent_created_at(&peer, &order);
        let time = jiff::Timestamp::from_millisecond(created.as_millisecond() + 1).unwrap();
        let trade = "prompt-ws-fill";
        let frame = json!({
            "trade_id": trade, "order_id": "native-1", "client_order_id": id.as_str(),
            "market_ticker": instrument_id.symbol.as_str(), "exchange_index": 3,
            "subaccount_number": 0, "is_taker": false, "outcome_side": "yes", "book_side": "bid",
            "count_fp": "0.25", "yes_price_dollars": "0.590000", "no_price_dollars": "0.410000",
            "fee_cost": "0.000100", "ts_ms": time.as_millisecond(),
        });
        assert_eq!(peer.fills.lock().unwrap()["fills"], json!([]));
        send_fill_evidence(&peer, frame.clone());
        peer.scoped_positions.notice_sent.notified().await;
        tokio::time::timeout(Duration::from_secs(3), filled.notified())
            .await
            .unwrap_or_else(|_| {
                panic!("running strategy missed the fill while {held:?} HTTP was held")
            });
        if matches!(
            held,
            PromptRead::Cutoff | PromptRead::CutoffWithConflictingReplay
        ) {
            assert_eq!(peer.cutoff_reads.load(Ordering::SeqCst), parked);
        }
        assert!(
            peer.fills.lock().unwrap()["fills"]
                .as_array()
                .unwrap()
                .is_empty()
        );
        if held == PromptRead::CutoffWithConflictingReplay {
            let mut contradiction = frame.clone();
            contradiction["fee_cost"] = "0.000200".into();
            send_fill_evidence(&peer, contradiction);
            peer.scoped_positions.notice_sent.notified().await;
            let marker = "KX-TEST-PROMPT-CONFLICT-INGESTED";
            send_fill_evidence(&peer, json!({"market_ticker": marker, "exchange_index": 2}));
            peer.scoped_positions.notice_sent.notified().await;
            wait_until_async(
                || async { ustr::Ustr::from_existing(marker).is_some() },
                Duration::from_secs(5),
            )
            .await;
        }
        {
            let fills = fills.borrow();
            assert_eq!(fills.len(), 1);
            let fill = &fills[0];
            assert_eq!(fill.account_id, account_id);
            assert_eq!(fill.instrument_id, instrument_id);
            assert_eq!(fill.client_order_id, id);
            assert_eq!(fill.venue_order_id, VenueOrderId::from("native-1"));
            assert_eq!(fill.trade_id, TradeId::from(trade));
            assert_eq!(fill.last_qty, Quantity::from("0.25"));
            assert_eq!(fill.last_px, Price::from("0.590000"));
            assert_eq!(fill.order_side, OrderSide::Buy);
            assert_eq!(fill.liquidity_side, LiquiditySide::Maker);
            assert_eq!(fill.commission.unwrap().as_decimal(), dec("0.000100"));
        }

        let exact = time
            .checked_add(jiff::SignedDuration::from_nanos(456_789))
            .unwrap();
        maker_fill_row(&peer, &order, trade, "0.25", "resting", exact);
        {
            let mut orders = peer.orders.lock().unwrap();
            orders["orders"][0]["maker_fill_cost_dollars"] = "0.1475".into();
            orders["orders"][0]["maker_fees_dollars"] = "0.0001".into();
            let mut fills = peer.fills.lock().unwrap();
            fills["fills"][0]["yes_price_dollars"] = "0.590000".into();
            fills["fills"][0]["no_price_dollars"] = "0.410000".into();
            fills["fills"][0]["fee_cost"] = "0.000100".into();
        }
        maker_snapshot(&peer, "0.25", "9.8525", ["0.1475", "0.1475", "0"], exact);
        peer.positions.lock().unwrap()["market_positions"][0]["fees_paid_dollars"] =
            "0.0001".into();
        if held == PromptRead::CutoffWithConflictingReplay {
            peer.cutoff_gate.add_permits(1);
            wait_until_cutoff_after(&peer, parked).await;
            assert!(!connected());
            assert_eq!(fills.borrow().len(), 1);
        }
        if let Some((_, release)) = market_hold {
            release.send(()).unwrap();
        }
        if held == PromptRead::Balance {
            peer.balance_gate.add_permits(1);
            wait_until_async(
                || async { balance_sampled_at() > before_balance },
                Duration::from_secs(5),
            )
            .await;
        }
        if matches!(
            held,
            PromptRead::Cutoff | PromptRead::CutoffWithConflictingReplay
        ) {
            peer.cutoff_gate
                .add_permits(tokio::sync::Semaphore::MAX_PERMITS);
        }
        wait_until_async(|| async { connected() }, Duration::from_secs(8)).await;

        let seen = peer.cutoff_reads.load(Ordering::SeqCst);
        send_fill_evidence(&peer, frame);
        peer.scoped_positions.notice_sent.notified().await;
        refresh();
        wait_until_cutoff_after(&peer, seen).await;
        wait_until_async(|| async { connected() }, Duration::from_secs(5)).await;
        assert_eq!(fills.borrow().len(), 1);
        let cache = cache.borrow();
        let stored = cache.order(&id).unwrap();
        assert_eq!(stored.trade_ids(), [&TradeId::from(trade)]);
        assert_eq!(stored.filled_qty(), Quantity::from("0.25"));
        assert_eq!(stored.leaves_qty(), Quantity::from("1.75"));
        assert_eq!(peer.submissions.writes.lock().unwrap().len(), 1);
        let canonical: Vec<_> = stored
            .events_ref()
            .iter()
            .filter_map(|event| {
                if let OrderEventAny::Filled(fill) = event {
                    Some(fill)
                } else {
                    None
                }
            })
            .collect();
        assert_eq!(canonical.len(), 1);
        assert_eq!(canonical[0].event_id, fills.borrow()[0].event_id);
        assert_eq!(canonical[0].ts_event.as_u64(), time.as_nanosecond() as u64);
        let positions =
            cache.positions_open(None, Some(&instrument_id), None, Some(&account_id), None);
        assert_eq!(positions.len(), 1);
        assert_eq!(positions[0].signed_decimal_qty(), dec("0.25"));
        let cash = cache.account(&account_id).unwrap().last_event().unwrap();
        let info = cash.info.unwrap();
        assert_eq!(
            dec(info["kalshi_working_reservations"].as_str().unwrap()),
            dec("1.05")
        );
        assert_eq!(
            dec(info["kalshi_unsettled_reservations"].as_str().unwrap()),
            dec("0.1476")
        );
        handle.stop();
    };

    let (shutdown, ()) = tokio::time::timeout(Duration::from_secs(100), async {
        tokio::join!(node.run_with_mode(NodeRunMode::Hosted), driver)
    })
    .await
    .unwrap();
    shutdown.unwrap();
}

#[derive(Debug)]
struct ScopedStartupProbe {
    core: StrategyCore,
    starts: Rc<Cell<usize>>,
}

impl DataActor for ScopedStartupProbe {
    fn on_start(&mut self) -> anyhow::Result<()> {
        self.starts.set(self.starts.get() + 1);
        Ok(())
    }
}

nautilus_strategy!(ScopedStartupProbe);

#[tokio::test]
async fn scoped_livenode_aborts_when_required_startup_mass_collection_fails() {
    let _node = LIVE_NODE.lock().await;
    tokio::time::timeout(Duration::from_secs(20), async {
        let peer = Peer::scoped(None).await;
        peer.scoped_positions
            .fail_bulk
            .store(true, Ordering::SeqCst);
        let instrument = bootstrap_instrument();
        let config = LiveNodeConfig {
            environment: Environment::Live,
            trader_id: "TEST-001".into(),
            exec_engine: LiveExecutionEngineConfig {
                reconciliation: true,
                reconciliation_lookback_mins: Some(0),
                ..Default::default()
            },
            ..Default::default()
        };
        let mut node = LiveNodeBuilder::from_config(config)
            .unwrap()
            .add_exec_client(
                None,
                Box::new(KalshiExecutionClientFactory::new()),
                Box::new(peer.config.clone().with_instrument_ids(vec![instrument.id])),
            )
            .unwrap()
            .build()
            .unwrap();
        node.kernel()
            .cache
            .borrow_mut()
            .add_instrument(instrument.into())
            .unwrap();
        let starts = Rc::new(Cell::new(0));
        node.add_strategy(ScopedStartupProbe {
            core: StrategyCore::new(StrategyConfig::default()),
            starts: Rc::clone(&starts),
        })
        .unwrap();
        let error = node.start().await.unwrap_err();
        assert!(
            format!("{error:#}").contains("Failed to get mass status"),
            "{error:#}"
        );
        assert_eq!(node.state(), NodeState::Stopped);
        assert_eq!(starts.get(), 0);
        assert!(
            node.kernel()
                .cache
                .borrow()
                .account(&peer.config.account_id)
                .is_some()
        );
        assert!(peer.submissions.writes.lock().unwrap().is_empty());
        let targets = peer.scoped_positions.targets.lock().unwrap();
        assert!(
            targets
                .iter()
                .any(|t| t.starts_with("/portfolio/positions?")
                    && query_value(t, "ticker").is_some())
        );
        assert!(
            targets
                .iter()
                .any(|t| t.starts_with("/portfolio/positions?")
                    && query_value(t, "ticker").is_none())
        );
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn startup_recollection_and_concurrent_events_share_one_balance_attempt() {
    recover_startup_maker(false, true, true).await;
}

#[tokio::test]
async fn execution_recovery_completes_while_balance_is_unavailable() {
    let stage = Cell::new("bootstrap");
    tokio::time::timeout(Duration::from_secs(20), async {
        let peer = Peer::new(None).await;
        let (harness, mut output, _data) = native_consumer(&peer).await;
        let before = peer.balance_reads.load(Ordering::SeqCst);
        assert_eq!(before, 1);
        peer.balance_gate.forget_permits(peer.balance_gate.available_permits());
        peer.balance.lock().unwrap()["balance_dollars"] = "unavailable".into();

        let order = native_order_builder(&harness, "balance-unavailable", OrderSide::Buy)
            .quantity(Quantity::from("0.20"))
            .post_only(true)
            .build();
        let id = order.client_order_id();
        stage.set("submit dispatch");
        native_submit(&harness, &order, None);
        peer.submissions.written.notified().await;
        stage.set("submit acknowledgement");
        peer.submissions.ack_gate.add_permits(1);
        native_wait(&mut output, || {
            native_status(&harness, id) == OrderStatus::Accepted
        })
        .await;

        let when = jiff::Timestamp::now();
        maker_fill_row(&peer, &order, "unavailable-fill", "0.10", "resting", when);
        maker_snapshot(&peer, "0.10", "1.0001", ["0.06", "0.06", "0"], when);
        stage.set("recovery cutoff");
        hold_maker_cutoff(&peer, &harness).await;
        stage.set("recovery fill");
        peer.cutoff_gate.add_permits(tokio::sync::Semaphore::MAX_PERMITS);
        let events = native_wait(&mut output, || {
            assert_eq!(peer.balance_reads.load(Ordering::SeqCst), before, "{}", stage.get());
            if native_status(&harness, id) != OrderStatus::PartiallyFilled {
                return false;
            }
            stage.set("recovery Cash observation");
            if maker_reservations(&harness) != (dec("0.0600"), dec("0.0600")) {
                return false;
            }
            stage.set("recovery readiness");
            maker_ready(&harness)
        })
        .await;
        assert_eq!(
            events.iter().filter(|event| matches!(event, OrderEventAny::Filled(_))).count(),
            1
        );
        assert_maker_position(&harness, &order, "0.10");
        assert_maker_cash(
            &harness,
            false,
            ["1.0001", "0.1200", "0.8801"],
            "0.0600",
            "0.0600",
        );
        assert_eq!(peer.balance_reads.load(Ordering::SeqCst), before);
        stage.set("shutdown");
        native_disconnect(&harness).await;
    })
    .await
    .unwrap_or_else(|_| panic!("balance unavailable stalled at {}", stage.get()));
}

#[rstest]
#[case("current")]
#[case("wrong-session")]
#[case("withheld")]
#[case("no-transport")]
#[tokio::test]
async fn startup_release_requires_observed_current_cash_without_polling(#[case] scenario: &str) {
    let mut peer = Peer::new(None).await;
    peer.config.ws_timeout_secs = 3;
    if scenario == "no-transport" {
        peer.websocket.abort();
    }
    let (mut client, cache, mut output) = client(&peer);
    let result = tokio::time::timeout(Duration::from_secs(8), async {
        let connect = client.connect();
        tokio::pin!(connect);
        let event = tokio::select! {
            result = &mut connect => {
                assert_eq!(scenario, "no-transport");
                return result;
            }
            event = output.recv() => event.unwrap(),
        };
        let ExecutionEvent::Account(mut state) = event else {
            panic!("expected opening Cash")
        };
        assert!(state.is_reported);
        match scenario {
            "current" => {
                account(ExecutionEvent::Account(state), &cache);
            }
            "wrong-session" => {
                state.info = Some(nautilus_core::Params::new(
                    [("kalshi_session".into(), "retired-session".into())].into(),
                ));
                account(ExecutionEvent::Account(state), &cache);
            }
            "withheld" => {}
            _ => panic!("transport failure published Cash"),
        }
        connect.await
    })
    .await
    .unwrap();
    assert_eq!(
        result.is_ok(),
        scenario == "current",
        "{scenario}: {result:?}"
    );
    assert_eq!(client.is_connected(), scenario == "current");
    assert_eq!(
        peer.balance_reads.load(Ordering::SeqCst),
        usize::from(scenario != "no-transport")
    );
    if scenario != "current" {
        let instrument = bootstrap_instrument();
        let order = OrderTestBuilder::new(OrderType::Limit)
            .trader_id("TEST-001".into())
            .instrument_id(instrument.id)
            .side(OrderSide::Buy)
            .quantity(Quantity::from("0.10"))
            .price(Price::from("0.60"))
            .build();
        cache
            .borrow_mut()
            .add_instrument(instrument.into())
            .unwrap();
        cache
            .borrow_mut()
            .add_order(order.clone(), None, Some(client.client_id()), false)
            .unwrap();
        let submit = SubmitOrder::from_order(
            &order,
            order.trader_id(),
            Some(client.client_id()),
            None,
            UUID4::new(),
            order.ts_init(),
        );
        assert!(client.submit_order(submit).is_err());
    }
    assert!(peer.submissions.writes.lock().unwrap().is_empty());
    client.disconnect().await.unwrap();
}

#[tokio::test]
async fn external_fill_retains_principal_until_authoritative_balance() {
    tokio::time::timeout(Duration::from_secs(85), async {
        let peer = startup_recovery_peer().await;
        let instrument = bootstrap_instrument();
        peer.market.lock().unwrap()["open_time"] = "2020-01-01T00:00:00Z".into();
        peer.market.lock().unwrap()["close_time"] = "2100-01-01T00:00:00Z".into();
        let config = peer.config.clone().with_instrument_ids(vec![instrument.id]);
        let (harness, mut client, mut output, _data) = scoped_client(&peer, &config);
        let fake_order = native_order_builder(&harness, "external-source", OrderSide::Sell)
            .quantity(Quantity::from("0.30"))
            .build();
        let created = jiff::Timestamp::now()
            .checked_sub(jiff::SignedDuration::from_secs(1))
            .unwrap();
        startup_maker(&peer, instrument.id, created, &[]);
        startup_position(&peer, instrument.id, "0", created);
        {
            let mut rows = peer.orders.lock().unwrap();
            let row = &mut rows["orders"][0];
            row["client_order_id"] = "external-source".into();
            row["order_id"] = "external-venue".into();
            row["book_side"] = "ask".into();
            row["outcome_side"] = "no".into();
            row["initial_count_fp"] = "0.30".into();
            row["remaining_count_fp"] = "0.30".into();
            for key in [
                "taker_fees_dollars",
                "maker_fees_dollars",
                "taker_fill_cost_dollars",
                "maker_fill_cost_dollars",
            ] {
                row[key] = "0.00".into();
            }
        }
        let queued = connect_consuming_accounts(client.as_mut(), &mut output).await;
        replay_bootstrap(&queued);
        harness.register_client(client).unwrap();
        assert_maker_cash(
            &harness,
            true,
            ["1.0001", "0.1200", "0.8801"],
            "0.1200",
            "0",
        );
        let when = jiff::Timestamp::now();
        maker_fill_row(
            &peer,
            &fake_order,
            "external-execution",
            "0.10",
            "resting",
            when,
        );
        maker_snapshot(&peer, "-0.10", "1.0001", ["0.04", "0.04", "0"], when);
        send_fill_evidence(&peer, peer.fills.lock().unwrap()["fills"][0].clone());
        native_wait(&mut output, || {
            maker_ready(&harness)
                && maker_reservations(&harness) == (dec("0.0800"), dec("0.0400"))
                && harness
                    .cache()
                    .borrow()
                    .order_ref(&ClientOrderId::from("external-source"))
                    .is_some_and(|order| {
                        order.trade_ids() == [&TradeId::from("external-execution")]
                    })
        })
        .await;
        assert_maker_cash(
            &harness,
            false,
            ["1.0001", "0.1200", "0.8801"],
            "0.0800",
            "0.0400",
        );
        {
            let cache = harness.cache().borrow();
            let recovered = cache
                .order_ref(&ClientOrderId::from("external-source"))
                .unwrap();
            assert!(recovered.strategy_id().is_external());
            assert_eq!(
                recovered.venue_order_id(),
                Some(VenueOrderId::from("external-venue"))
            );
            assert_eq!(recovered.status(), OrderStatus::PartiallyFilled);
            assert_eq!(recovered.filled_qty(), Quantity::from("0.10"));
            assert_eq!(recovered.leaves_qty(), Quantity::from("0.20"));
            let net: Decimal = cache
                .positions_open(
                    None,
                    Some(&instrument.id),
                    None,
                    Some(&harness.account_id()),
                    None,
                )
                .iter()
                .map(|position| position.signed_decimal_qty())
                .sum();
            assert_eq!(net, dec("-0.10"));
        }
        assert_eq!(peer.balance_reads.load(Ordering::SeqCst), 1);
        native_disconnect(&harness).await;
        while output.try_recv().is_ok() {}

        // Opening refresh is polled in this runtime and retains the same ledger and allowance.
        advance_balance_interval().await;
        {
            let mut balance = peer.balance.lock().unwrap();
            balance["balance_dollars"] = "0.9601".into();
            balance["updated_ts"] = (when.as_second() + 1).into();
        }
        let queued = {
            let mut engine = harness.exec_engine().borrow_mut();
            let client = engine.get_client_adapter_mut(&harness.client_id()).unwrap();
            connect_consuming_accounts(client.as_mut(), &mut output).await
        };
        replay_bootstrap(&queued);
        assert_eq!(
            harness
                .cache()
                .borrow()
                .order_ref(&ClientOrderId::from("external-source"))
                .unwrap()
                .trade_ids(),
            [&TradeId::from("external-execution")]
        );
        assert_eq!(peer.balance_reads.load(Ordering::SeqCst), 2);
        assert_maker_cash(
            &harness,
            true,
            ["0.9601", "0.0800", "0.8801"],
            "0.0800",
            "0",
        );
        native_disconnect(&harness).await;
    })
    .await
    .unwrap();
}

async fn resting_order_with_completed_recovery(
    peer: &Peer,
    harness: &ExecutionHarness,
    output: &mut tokio::sync::mpsc::UnboundedReceiver<ExecutionEvent>,
) -> OrderAny {
    let order = native_order_builder(harness, "recovery-maker", OrderSide::Buy)
        .post_only(true)
        .time_in_force(TimeInForce::Gtc)
        .build();
    peer.submissions.ack_gate.add_permits(1);
    native_submit(harness, &order, None);
    let accepted = Cell::new(false);
    let recovered = Cell::new(false);
    native_wait_observing(
        output,
        |event| {
            assert_no_maker_order_reports(event);
            match event {
                ExecutionEvent::Order(OrderEventAny::Accepted(_)) => accepted.set(true),
                ExecutionEvent::Account(_) if accepted.get() => recovered.set(true),
                _ => {}
            }
        },
        || recovered.get() && maker_ready(harness),
    ).await;
    order
}

#[tokio::test]
async fn block9_idle_healthy_has_zero_private_recoveries() {
    tokio::time::timeout(Duration::from_secs(18), async {
        let peer = Peer::new(None).await;
        let (harness, mut output, _data) = maker_consumer(&peer).await;
        resting_order_with_completed_recovery(&peer, &harness, &mut output).await;
        let before = peer.cutoff_reads.load(Ordering::SeqCst);
        native_refresh(&harness);
        wait_until_cutoff_after(&peer, before).await;
        native_wait(&mut output, || maker_ready(&harness)).await;
        let reads = peer.cutoff_reads.load(Ordering::SeqCst);
        let cash = || {
            harness
                .cache()
                .borrow()
                .account(&harness.account_id())
                .unwrap()
                .last_event()
                .unwrap()
        };
        let observed = cash();
        assert_eq!(reads, before + 1);
        assert!(
            tokio::time::timeout(
                Duration::from_millis(5_200),
                wait_until_cutoff_after(&peer, reads)
            )
            .await
            .is_err()
        );
        assert!(maker_ready(&harness));
        assert_eq!(cash().event_id, observed.event_id);
        assert_eq!(cash().balances, observed.balances);
        assert_eq!(peer.balance_reads.load(Ordering::SeqCst), 1);
        assert!(output.is_empty());
        native_disconnect(&harness).await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn limited_failed_refresh_recovers_without_another_wake() {
    limited_failed_refresh(false).await;
}

#[tokio::test]
async fn limited_failed_refresh_exhaustion_stops_closed() {
    limited_failed_refresh(true).await;
}

async fn limited_failed_refresh(exhaust: bool) {
    tokio::time::timeout(Duration::from_secs(15), async {
        let peer = Peer::new(None).await;
        let (harness, mut output, _data) = maker_consumer(&peer).await;
        let order = resting_order_with_completed_recovery(&peer, &harness, &mut output).await;
        let id = order.client_order_id();
        let cache = harness.cache();
        let canonical = || cache.borrow().order(&id).unwrap().clone();
        let original = canonical();
        let cash = native_balance(&harness);
        let balances = startup_trace(&peer).balances;
        let writes = || peer.submissions.writes.lock().unwrap().len();
        assert_eq!(writes(), 1);
        let reads = peer.cutoff_reads.load(Ordering::SeqCst);
        hold_maker_cutoff(&peer, &harness).await;
        release_failed_collection(&peer, reads, exhaust).await;
        let finished = || match exhaust {
            true => peer.sessions.load(Ordering::SeqCst) == 0,
            false => maker_ready(&harness),
        };
        assert!(native_wait(&mut output, finished).await.is_empty());
        tokio::time::sleep(Duration::from_millis(2250)).await;
        assert_eq!(maker_ready(&harness), !exhaust);
        assert_eq!(peer.cutoff_reads.load(Ordering::SeqCst), reads + 2);
        assert_eq!(writes(), 1);
        assert_eq!(startup_trace(&peer).balances, balances);
        assert!(drain_maker_events(&mut output).is_empty());
        assert_eq!(canonical().events(), original.events());
        assert_eq!(native_balance(&harness), cash);
        native_disconnect(&harness).await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn limited_ready_collection_recovers_without_another_wake() {
    let peer = Peer::new(None).await;
    let instrument = bootstrap_instrument();
    let (harness, mut client, mut output, _data) = bootstrap_consumer(&peer, &instrument, false);
    client.start().unwrap();
    peer.cutoff_gate
        .forget_permits(peer.cutoff_gate.available_permits());
    let repair = release_failed_collection(&peer, 0, false);
    let (_, queued) = tokio::join!(repair, connect_consuming_accounts(&mut client, &mut output));
    replay_bootstrap(&queued);
    assert!(client.is_connected());
    assert_eq!(native_balance(&harness).total.as_decimal(), dec("1.0001"));
    assert_eq!(peer.cutoff_reads.load(Ordering::SeqCst), 2);
    assert_eq!(startup_trace(&peer).balances, 1);
    client.disconnect().await.unwrap();
}

async fn release_failed_collection(peer: &Peer, reads: usize, exhaust: bool) {
    cash_matrix_cutoff(peer, "failed collection", reads + 1).await;
    let valid = std::mem::replace(&mut *peer.orders.lock().unwrap(), Value::Null);
    peer.cutoff_gate.add_permits(1);
    cash_matrix_cutoff(peer, "autonomous retry", reads + 2).await;
    if !exhaust {
        *peer.orders.lock().unwrap() = valid;
    }
    peer.cutoff_gate.add_permits(1);
}

fn send_fill_evidence(peer: &Peer, fill: Value) {
    *peer.notification.lock().unwrap() = Some(json!({"type": "fill", "msg": fill}));
    peer.notification_ready.notify_one();
}

async fn verify_one_recovered_fill(
    peer: &Peer,
    harness: &ExecutionHarness,
    output: &mut tokio::sync::mpsc::UnboundedReceiver<ExecutionEvent>,
    order: &OrderAny,
) {
    let events = native_wait_observing(output, assert_no_maker_order_reports, || {
        maker_ready(harness)
            && native_status(harness, order.client_order_id()) == OrderStatus::Filled
    })
    .await;
    assert_eq!(events.len(), 1, "{events:?}");
    assert!(
        matches!(&events[0], OrderEventAny::Filled(fill) if fill.trade_id.as_str() == "recovery-fill")
    );
    assert_maker_position(harness, order, "1.25");
    let stored = harness
        .cache()
        .borrow()
        .order(&order.client_order_id())
        .unwrap()
        .clone();
    assert_eq!(stored.trade_ids(), [&TradeId::from("recovery-fill")]);
    assert_eq!(peer.balance_reads.load(Ordering::SeqCst), 1);
    assert_eq!(peer.submissions.writes.lock().unwrap().len(), 1);
}

fn withhold_fill_for_recovery(peer: &Peer, order: &OrderAny) -> Value {
    let time = jiff::Timestamp::now();
    maker_fill_row(peer, order, "recovery-fill", "1.25", "executed", time);
    maker_snapshot(peer, "1.25", "0.2501", ["0.75", "0.75", "0"], time);
    let fill = peer.fills.lock().unwrap()["fills"]
        .as_array_mut()
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(fill["count_fp"], "1.25");
    fill
}

#[tokio::test]
async fn malformed_fill_keeps_held_snapshot_and_later_fill_recovers_once() {
    tokio::time::timeout(Duration::from_secs(20), async {
        let peer = Peer::new(None).await;
        let (harness, mut output, _data) = maker_consumer(&peer).await;
        let order = resting_order_with_completed_recovery(&peer, &harness, &mut output).await;
        let fill = withhold_fill_for_recovery(&peer, &order);
        let (position_requested, release_position) = peer.park_next_position_response();
        hold_maker_cutoff(&peer, &harness).await;
        let held = peer.cutoff_reads.load(Ordering::SeqCst);

        let mut malformed = fill.clone();
        malformed.as_object_mut().unwrap().remove("trade_id");
        send_fill_evidence(&peer, malformed);
        wait_until_async(
            || async { peer.notification.lock().unwrap().is_none() },
            Duration::from_secs(5),
        ).await;
        send_fill_evidence(&peer, fill.clone());
        wait_until_async(
            || async { peer.notification.lock().unwrap().is_none() },
            Duration::from_secs(5),
        ).await;

        peer.cutoff_gate.add_permits(1);
        tokio::select! {
            result = position_requested => result.unwrap(),
            () = wait_until_cutoff_after(&peer, held) => panic!("the original snapshot stopped before its position read"),
        }
        assert_eq!(peer.cutoff_reads.load(Ordering::SeqCst), held);
        assert!(drain_maker_events(&mut output).is_empty());

        peer.fills.lock().unwrap()["fills"] = json!([fill]);
        release_position.send(()).unwrap();
        wait_until_cutoff_after(&peer, held).await;
        peer.cutoff_gate.add_permits(1);
        verify_one_recovered_fill(&peer, &harness, &mut output, &order).await;
        native_disconnect(&harness).await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn position_scope_overflow_requests_full_recovery_without_a_fill() {
    tokio::time::timeout(Duration::from_secs(20), async {
        let peer = Peer::with_timeout(None, 8).await;
        let (harness, mut client, mut output, _data) = scoped_client(&peer, &peer.config);
        let bootstrap = connect_consuming_accounts(client.as_mut(), &mut output).await;
        assert!(bootstrap.is_empty());
        harness.register_client(client).unwrap();
        assert!(maker_ready(&harness));

        let held_markets = peer.market_gate.acquire().await.unwrap();
        peer.cutoff_gate
            .forget_permits(peer.cutoff_gate.available_permits());
        let cutoffs = peer.cutoff_reads.load(Ordering::SeqCst);
        let tracked = peer.scoped_positions.targets.lock().unwrap().len();
        for index in 0..17 {
            let ticker = format!("SCOPE-OVERFLOW-{index}");
            let mut market = peer.market.lock().unwrap().clone();
            market["ticker"] = ticker.clone().into();
            market["exchange_index"] = 2.into();
            peer.market_overrides
                .lock()
                .unwrap()
                .insert(ticker.clone(), market);
            *peer.notification.lock().unwrap() = Some(json!({
                "type": "market_position", "msg": {
                    "market_ticker": ticker, "subaccount": 0, "position_fp": "0.00",
                    "volume_fp": "0.00", "realized_pnl_dollars": "0.00", "fees_paid_dollars": "0.00",
                },
            }));
            peer.notification_ready.notify_one();
            peer.scoped_positions.notice_sent.notified().await;
        }
        wait_until_async(|| async { !maker_ready(&harness) }, Duration::from_secs(3)).await;
        assert_eq!(peer.cutoff_reads.load(Ordering::SeqCst), cutoffs);
        drop(held_markets);

        wait_until_cutoff_after(&peer, cutoffs).await;
        assert!(!maker_ready(&harness));
        assert_eq!(peer.cutoff_reads.load(Ordering::SeqCst), cutoffs + 1);
        peer.cutoff_gate.add_permits(1);
        assert!(native_wait(&mut output, || maker_ready(&harness)).await.is_empty());
        {
            let requests = peer.scoped_positions.targets.lock().unwrap();
            let requests = &requests[tracked..];
            assert_eq!(requests.iter().filter(|path| path.starts_with("/markets/SCOPE-OVERFLOW-")).count(), 16);
            assert!(!requests.iter().any(|path| path.ends_with("/SCOPE-OVERFLOW-16")));
            assert!(requests.iter().any(|path| path.starts_with("/portfolio/positions?") && !path.contains("ticker=")));
        }
        assert_eq!(peer.cutoff_reads.load(Ordering::SeqCst), cutoffs + 1);
        native_disconnect(&harness).await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn block9_missing_fill_recovers_without_future_order() {
    tokio::time::timeout(Duration::from_secs(20), async {
        let peer = Peer::new(None).await;
        let (harness, mut output, _data) = maker_consumer(&peer).await;
        let order = resting_order_with_completed_recovery(&peer, &harness, &mut output).await;
        let fill = withhold_fill_for_recovery(&peer, &order);
        let reads = peer.cutoff_reads.load(Ordering::SeqCst);
        peer.cutoff_gate
            .forget_permits(peer.cutoff_gate.available_permits());
        send_fill_evidence(&peer, fill.clone());
        wait_until_cutoff_after(&peer, reads).await;
        peer.cutoff_gate.add_permits(1);
        wait_until_cutoff_after(&peer, reads + 1).await;
        assert!(!maker_ready(&harness));
        assert_eq!(
            native_status(&harness, order.client_order_id()),
            OrderStatus::Accepted
        );
        assert!(drain_maker_events(&mut output).is_empty());

        peer.fills.lock().unwrap()["fills"] = json!([fill]);
        peer.cutoff_gate.add_permits(1);
        verify_one_recovered_fill(&peer, &harness, &mut output, &order).await;
        assert_eq!(peer.cutoff_reads.load(Ordering::SeqCst), reads + 2);
        assert!(
            peer.scoped_positions
                .request_lines
                .lock()
                .unwrap()
                .iter()
                .any(|line| {
                    line.starts_with("GET /portfolio/fills?") && line.contains("order_id=native-1")
                })
        );
        native_disconnect(&harness).await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn block9_report_only_shortfall_wakes_recovery() {
    tokio::time::timeout(Duration::from_secs(18), async {
        let peer = Peer::new(None).await;
        let (harness, mut output, _data) = maker_consumer(&peer).await;
        let order = resting_order_with_completed_recovery(&peer, &harness, &mut output).await;
        let fill = withhold_fill_for_recovery(&peer, &order);
        *peer.order_lookup.lock().unwrap() = peer.orders.lock().unwrap()["orders"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["order_id"] == "native-1")
            .cloned();
        let reads = peer.cutoff_reads.load(Ordering::SeqCst);
        peer.cutoff_gate
            .forget_permits(peer.cutoff_gate.available_permits());
        let report = harness
            .exec_engine()
            .borrow()
            .get_client(&harness.client_id())
            .unwrap()
            .generate_order_status_report(&GenerateOrderStatusReport::new(
                UUID4::new(),
                UnixNanos::default(),
                Some(order.instrument_id()),
                Some(order.client_order_id()),
                Some("native-1".into()),
                None,
                None,
            ))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(report.filled_qty, Quantity::from("1.25"));
        cash_matrix_cutoff(&peer, "report-only shortfall", reads + 1).await;
        assert!(!maker_ready(&harness));

        peer.fills.lock().unwrap()["fills"] = json!([fill]);
        peer.cutoff_gate.add_permits(1);
        tokio::time::timeout(
            Duration::from_secs(8),
            verify_one_recovered_fill(&peer, &harness, &mut output, &order),
        )
        .await
        .expect("report-triggered recovery must apply the canonical fill and restore readiness");
        assert_eq!(peer.cutoff_reads.load(Ordering::SeqCst), reads + 1);
        native_disconnect(&harness).await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn block9_reconnect_preserves_outstanding_evidence() {
    // Reconnect advances the paused Tokio clock by the 60-second balance interval
    tokio::time::timeout(Duration::from_secs(60 + 22), async {
        let peer = Peer::new(None).await;
        let (harness, mut output, _data) = maker_consumer(&peer).await;
        let order = resting_order_with_completed_recovery(&peer, &harness, &mut output).await;
        let fill = withhold_fill_for_recovery(&peer, &order);
        let reads = peer.cutoff_reads.load(Ordering::SeqCst);
        peer.cutoff_gate
            .forget_permits(peer.cutoff_gate.available_permits());
        send_fill_evidence(&peer, fill.clone());
        wait_until_cutoff_after(&peer, reads).await;
        peer.cutoff_gate.add_permits(1);
        wait_until_cutoff_after(&peer, reads + 1).await;

        let fill_time: jiff::Timestamp = fill["created_time"].as_str().unwrap().parse().unwrap();
        peer.balance.lock().unwrap()["updated_ts"] = (fill_time.as_second() + 1).into();
        peer.fills.lock().unwrap()["fills"] = json!([fill]);
        let (position_requested, stale) = peer.park_next_position_response();
        peer.cutoff_gate.add_permits(1);
        position_requested.await.unwrap();
        native_disconnect(&harness).await;
        let _ = stale.send(());
        assert!(!maker_ready(&harness));
        assert_eq!(
            native_status(&harness, order.client_order_id()),
            OrderStatus::Accepted
        );
        assert!(drain_maker_events(&mut output).is_empty());

        let release = async {
            wait_until_cutoff_after(&peer, reads + 2).await;
            assert_eq!(peer.submissions.writes.lock().unwrap().len(), 1);
            peer.cutoff_gate.add_permits(1);
        };
        let (recovered, ()) = tokio::join!(native_reconnect(&harness, &mut output), release);
        let mut events =
            native_dispatch(recovered.into_iter().inspect(assert_no_maker_order_reports));
        events.extend(native_wait(&mut output, || maker_ready(&harness)).await);
        let [OrderEventAny::Filled(fill)] = events.as_slice() else {
            panic!("expected one recovered fill, received {events:?}");
        };
        assert_eq!(fill.trade_id, TradeId::from("recovery-fill"));
        assert_eq!(fill.client_order_id, order.client_order_id());
        assert_maker_position(&harness, &order, "1.25");
        assert!(maker_ready(&harness));
        assert_eq!(peer.balance_reads.load(Ordering::SeqCst), 2);
        assert_eq!(peer.cutoff_reads.load(Ordering::SeqCst), reads + 3);
        assert_eq!(peer.submissions.writes.lock().unwrap().len(), 1);
        native_disconnect(&harness).await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn block9_cancel_bucket_reopens_without_rest() {
    tokio::time::timeout(Duration::from_secs(14), async {
        let peer = Peer::new(None).await;
        let (harness, mut output, _data) = maker_consumer(&peer).await;
        let order = resting_order_with_completed_recovery(&peer, &harness, &mut output).await;
        let reads = peer.cutoff_reads.load(Ordering::SeqCst);
        let cash = native_balance(&harness);
        *peer.changes.mode.lock().unwrap() = "cancel-bucket".into();
        let command = native_cancel(&harness, &order);
        peer.changes.written.notified().await;
        assert!(!maker_ready(&harness));
        peer.changes.ack_gate.add_permits(1);
        let rejected = Cell::new(false);
        let events = native_wait_observing(
            &mut output,
            |event| {
                assert_no_maker_order_reports(event);
                if matches!(event, ExecutionEvent::Order(OrderEventAny::CancelRejected(e)) if e.causation_id == Some(command)) {
                    rejected.set(true);
                }
            },
            || maker_ready(&harness) && rejected.get(),
        ).await;
        assert_eq!(events.len(), 1);
        assert_maker_order(&harness, &order, "native-1", OrderStatus::Accepted, ["0.60", "0", "1.25"], None);
        assert_eq!(native_balance(&harness), cash);
        assert!(tokio::time::timeout(
            Duration::from_secs(1), wait_until_cutoff_after(&peer, reads),
        ).await.is_err());
        assert_eq!(peer.changes.writes.lock().unwrap().len(), 1);
        assert_eq!(peer.balance_reads.load(Ordering::SeqCst), 1);
        native_disconnect(&harness).await;
    }).await.unwrap();
}
