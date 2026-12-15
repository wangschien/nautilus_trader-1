// Design:144-148. Module-private populated-pass driver.
// Each acceptance schedule reads RecoveryOutcome, registry state, and the raw
// OrderManager count on the same pass. Kalshi's passive ExecutionClient::is_connected
// is read at accessible boundaries, including every Open, after the guards drop.
// A poll inside a held commit lock or during an exclusive connect borrow is not a reading.
// One fill belongs to one order.

use std::{cell::RefCell, rc::Rc, sync::atomic::AtomicU64};

use nautilus_common::{
    cache::Cache,
    clock::{Clock, VirtualClock},
    msgbus::{self, TypedHandler},
};
use nautilus_execution::{engine::ExecutionEngine, order_manager::manager::OrderManager};
use nautilus_model::{
    accounts::AccountAny,
    enums::{OrderSide, OrderType},
    events::{AccountState, OrderAccepted, OrderEventAny, OrderSubmitted},
    identifiers::{AccountId, StrategyId, TradeId},
    instruments::Instrument,
    orders::{Order, OrderAny, builder::OrderTestBuilder},
    types::{AccountBalance, Money, Price, Quantity},
};

use super::super::fill_registry::{ApplicationState, CacheLookup, FillRegistry, ProofSource};
use crate::websocket::client::ExecutionEvent as PrivateEvent;

const TRADE: &str = "fill-a";
const CLIENT: &str = "client-a";
const VENUE_ORDER: &str = "order-a";

struct Reading {
    complete: bool,
    ready: bool,
    generation: Option<(u64, u64)>,
    session: String,
    window: UnixNanos,
    state: Option<ApplicationState>,
    attempt: Option<nautilus_core::UUID4>,
    proof: Option<ProofSource>,
    accepted: Vec<TradeId>,
    rest_debt: bool,
    notice: bool,
    lookback: Option<UnixNanos>,
    manager: u64,
    adapter_fills: u64,
    positives: u64,
    declines: u64,
    cache_trades: usize,
    filled: Decimal,
    leaves: Decimal,
    position: Decimal,
    cash: Option<Decimal>,
}

struct Books {
    orders: serde_json::Value,
    fills: serde_json::Value,
    positions: serde_json::Value,
    market_reply: serde_json::Value,
    finalized_at: Option<String>,
    /// Archived `/historical/fills` body. Defaults to the empty fixture.
    historical_fills: serde_json::Value,
    /// Fail the next live fills response after this many successful hits.
    fail_live_fills_after: Option<u32>,
    /// Fail the next historical fills response after this many successful hits.
    fail_historical_fills_after: Option<u32>,
    live_fill_hits: u32,
    historical_fill_hits: u32,
    overrides: Vec<(&'static str, u16, serde_json::Value)>,
    on_event_lookup: Option<Box<dyn FnOnce() + Send>>,
}

struct ProofPeer {
    private: PrivateStream,
    ws: KalshiWebSocketClient,
    http_task: tokio::task::JoinHandle<()>,
    ws_task: tokio::task::JoinHandle<()>,
    books: Arc<std::sync::Mutex<Books>>,
    instrument_id: InstrumentId,
    client_id: ClientOrderId,
    trade_id: TradeId,
    strategy_id: StrategyId,
    cached_order: OrderAny,
    account_id: AccountId,
    // Design:144. The handler stops when this receiver is dropped, which clears the active epoch.
    ws_events: tokio::sync::mpsc::UnboundedReceiver<PrivateEvent>,
    // Design:64. A closed command or event sender is a stopped worker, not an empty queue.
    command_sender: tokio::sync::mpsc::UnboundedSender<PrivateStreamCommand>,
    event_sender: tokio::sync::mpsc::UnboundedSender<PrivateEvent>,
    receiver: tokio::sync::mpsc::UnboundedReceiver<PrivateEvent>,
    requests: tokio::sync::mpsc::UnboundedReceiver<PrivateStreamCommand>,
    emitted: tokio::sync::mpsc::UnboundedReceiver<nautilus_common::messages::ExecutionEvent>,
    emitted_account: Option<AccountState>,
    refresh_again: AtomicBool,
    /// Frames the proof server writes on the execution socket.
    notices: tokio::sync::mpsc::UnboundedSender<String>,
    /// Every HTTP target this peer's server observed, including fill `min_ts`.
    http_targets: Arc<std::sync::Mutex<Vec<String>>>,
    /// Loopback transport. A same-client reconnect builds its execution client from this.
    transport: crate::config::KalshiDataClientConfig,
    /// Sid the proof server assigned to the current fill subscription.
    fill_sid: Arc<AtomicU64>,
}

impl ProofPeer {
    async fn open() -> Self {
        Self::open_book("2.00", "1.00", "1.00").await
    }

    /// Fill is subscribed before connect, so the initial restore acks it and
    /// `publish_ready` keeps the epoch. A subscribe after connect would not.
    async fn open_fill_socket() -> Self {
        Self::open_book_with("2.00", "1.00", "1.00", true).await
    }

    async fn open_book(order_qty: &str, fill_qty: &str, remaining: &str) -> Self {
        Self::open_book_with(order_qty, fill_qty, remaining, false).await
    }

    async fn open_book_with(
        order_qty: &str,
        fill_qty: &str,
        remaining: &str,
        subscribe_fill: bool,
    ) -> Self {
        Self::open_book_scoped(order_qty, fill_qty, remaining, subscribe_fill, false, true).await
    }

    async fn open_book_scoped(
        order_qty: &str,
        fill_qty: &str,
        remaining: &str,
        subscribe_fill: bool,
        select: bool,
        restore_order: bool,
    ) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let http_address = listener.local_addr().unwrap();
        let websocket = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let ws_address = websocket.local_addr().unwrap();
        let mut fixtures: serde_json::Value =
            serde_json::from_str(include_str!("../../test_data/rest_responses.json")).unwrap();
        fixtures["balance"]["balance_dollars"] = "100.0000".into();
        fixtures["balance"]["updated_ts"] = 1_792_800_000.into();
        let definitions: serde_json::Value =
            serde_json::from_str(include_str!("../../test_data/instruments.json")).unwrap();
        let mut market_json = definitions["definitions"]["live"]["market"].clone();
        let mut event_json = definitions["definitions"]["live"]["event"].clone();
        market_json["exchange_index"] = 3.into();
        event_json["exchange_index"] = 3.into();
        let market: crate::http::models::Market =
            serde_json::from_value(market_json.clone()).unwrap();
        let event: crate::http::models::Event = serde_json::from_value(event_json.clone()).unwrap();
        let instrument =
            crate::http::parse::parse_instrument(&market, &event, UnixNanos::from(1)).unwrap();
        let instrument_id = instrument.id;
        let ticker = instrument_id.symbol.to_string();
        let mut venue_order = fixtures["order"]["order"].clone();
        let client_id = if restore_order { CLIENT } else { VENUE_ORDER };
        venue_order["client_order_id"] = client_id.into();
        venue_order["order_id"] = VENUE_ORDER.into();
        venue_order["ticker"] = ticker.clone().into();
        venue_order["outcome_side"] = "yes".into();
        venue_order["book_side"] = "bid".into();
        venue_order["status"] = "resting".into();
        venue_order["type"] = "limit".into();
        venue_order["yes_price_dollars"] = "0.600000".into();
        venue_order["no_price_dollars"] = "0.400000".into();
        venue_order["fill_count_fp"] = fill_qty.into();
        venue_order["remaining_count_fp"] = remaining.into();
        venue_order["initial_count_fp"] = order_qty.into();
        venue_order["exchange_index"] = 3.into();
        venue_order["subaccount_number"] = 0.into();
        venue_order["created_time"] = "2026-10-17T03:31:00Z".into();
        venue_order["last_update_time"] = "2026-10-17T03:32:00Z".into();
        let mut fill = fixtures["fills"]["fills"][0].clone();
        fill["fill_id"] = TRADE.into();
        fill["trade_id"] = TRADE.into();
        fill["order_id"] = VENUE_ORDER.into();
        fill["ticker"] = ticker.clone().into();
        fill["market_ticker"] = ticker.clone().into();
        fill["outcome_side"] = "yes".into();
        fill["book_side"] = "bid".into();
        fill["count_fp"] = fill_qty.into();
        fill["yes_price_dollars"] = "0.600000".into();
        fill["no_price_dollars"] = "0.400000".into();
        fill["fee_cost"] = "0.0001".into();
        fill["is_taker"] = true.into();
        fill["exchange_index"] = 3.into();
        fill["subaccount_number"] = 0.into();
        fill["created_time"] = "2026-10-17T03:31:30Z".into();
        fill["ts"] = 1_760_672_490.into();
        let mut position = fixtures["positions"]["market_positions"][0].clone();
        position["ticker"] = ticker.into();
        position["position_fp"] = fill_qty.into();
        position["exchange_index"] = 3.into();
        position["last_updated_ts"] = "2026-10-17T03:32:00Z".into();
        let empty_fills = fixtures["empty_fills"].clone();
        let books = Arc::new(std::sync::Mutex::new(Books {
            orders: serde_json::json!({"orders": [venue_order], "cursor": ""}),
            fills: serde_json::json!({"fills": [fill], "cursor": ""}),
            positions: serde_json::json!({
                "market_positions": [position],
                "event_positions": [],
                "cursor": ""
            }),
            market_reply: serde_json::json!({"market": market_json}),
            finalized_at: None,
            historical_fills: empty_fills.clone(),
            fail_live_fills_after: None,
            fail_historical_fills_after: None,
            live_fill_hits: 0,
            historical_fill_hits: 0,
            overrides: Vec::new(),
            on_event_lookup: None,
        }));
        let books_http = Arc::clone(&books);
        let balance = fixtures["balance"].clone();
        let limits = fixtures["limits"].clone();
        let costs = fixtures["costs"].clone();
        let cutoff = fixtures["cutoff"].clone();
        let empty_orders = fixtures["empty_orders"].clone();
        let empty_positions = fixtures["empty_positions"].clone();
        let event_reply = serde_json::json!({"event": event_json, "markets": []});
        let series_reply = definitions["series"].clone();
        let http_targets = Arc::new(std::sync::Mutex::new(Vec::new()));
        let observed = Arc::clone(&http_targets);
        let server = serve_recovery(listener, observed, move |target| {
            let path = target.split('?').next().unwrap();
            let mut books = books_http.lock().expect("books");
            if let Some((_, status, body)) = books
                .overrides
                .iter()
                .find(|entry| target.contains(entry.0))
            {
                return (*status, body.clone());
            }
            if path == "/portfolio/fills" {
                let limit = books.fail_live_fills_after;
                books.live_fill_hits = books.live_fill_hits.saturating_add(1);
                if limit.is_some_and(|limit| books.live_fill_hits > limit) {
                    return (500, serde_json::json!({"error": "page failed"}));
                }
            }
            if path == "/historical/fills" {
                let limit = books.fail_historical_fills_after;
                books.historical_fill_hits = books.historical_fill_hits.saturating_add(1);
                if limit.is_some_and(|limit| books.historical_fill_hits > limit) {
                    return (500, serde_json::json!({"error": "page failed"}));
                }
            }
            let body = match path {
                "/account/limits" => limits.clone(),
                "/account/endpoint_costs" => costs.clone(),
                "/portfolio/balance" => balance.clone(),
                "/historical/cutoff" => cutoff.clone(),
                "/portfolio/orders" => books.orders.clone(),
                "/historical/orders" => empty_orders.clone(),
                "/portfolio/fills" => books.fills.clone(),
                "/historical/fills" => books.historical_fills.clone(),
                "/portfolio/positions"
                    if target.contains("settlement_status=settled")
                        != books.finalized_at.is_some() =>
                {
                    empty_positions.clone()
                }
                "/portfolio/positions" | "/historical/positions" => books.positions.clone(),
                _ if path.starts_with("/markets/") => {
                    let mut market = books.market_reply.clone();
                    if let Some(ts) = &books.finalized_at {
                        market["market"]["status"] = "finalized".into();
                        market["market"]["result"] = "no".into();
                        market["market"]["settlement_value_dollars"] = "0.000000".into();
                        market["market"]["settlement_ts"] = ts.as_str().into();
                    }
                    market
                }
                _ if path.starts_with("/events/") => {
                    if let Some(callback) = books.on_event_lookup.take() {
                        callback();
                    }
                    event_reply.clone()
                }
                _ if path.starts_with("/series/") => series_reply.clone(),
                _ => panic!("unexpected request {target}"),
            };
            (200, body)
        });
        let http_task = tokio::spawn(server);
        let (notices, mut notice_rx) = tokio::sync::mpsc::unbounded_channel::<String>();
        let fill_sid = Arc::new(AtomicU64::new(7));
        let fill_sid_server = Arc::clone(&fill_sid);
        let ws_task = tokio::spawn(async move {
            use futures_util::{SinkExt, StreamExt};
            use tokio_tungstenite::tungstenite::Message;
            // Each subscribe needs its own sid. Sid 7 is the first fill subscription,
            // which the module fill frames use. A later client connect gets the next ids.
            let mut next_sid = 7u64;
            loop {
                let (socket, _) = websocket.accept().await.unwrap();
                let mut ws_client = tokio_tungstenite::accept_async(socket).await.unwrap();
                let mut sids = HashMap::new();
                loop {
                    tokio::select! {
                        incoming = ws_client.next() => {
                            let Some(Ok(message)) = incoming else { break; };
                            let Message::Text(text) = message else { continue; };
                            let Ok(value) = serde_json::from_str::<serde_json::Value>(text.as_ref()) else {
                                continue;
                            };
                            if value.get("cmd").and_then(|cmd| cmd.as_str()) != Some("subscribe") {
                                continue;
                            }
                            let id = value.get("id").and_then(|id| id.as_u64()).unwrap_or(0);
                            let channel = value
                                .get("params")
                                .and_then(|params| params.get("channels"))
                                .and_then(|channels| channels.get(0))
                                .and_then(|channel| channel.as_str())
                                .unwrap_or("fill");
                            let sid = next_sid;
                            sids.insert(channel.to_owned(), sid);
                            next_sid = next_sid.saturating_add(1);
                            if channel == "fill" {
                                fill_sid_server.store(sid, Ordering::SeqCst);
                            }
                            // Nonzero sid. The handler rejects sid 0 and a repeated sid.
                            let ack = serde_json::json!({
                                "type": "subscribed",
                                "id": id,
                                "msg": {"channel": channel, "sid": sid}
                            });
                            if ws_client
                                .send(Message::Text(ack.to_string().into()))
                                .await
                                .is_err()
                            {
                                break;
                            }
                        }
                        frame = notice_rx.recv() => {
                            let Some(mut frame): Option<String> = frame else { return; };
                            let mut value: serde_json::Value = serde_json::from_str(&frame).unwrap();
                            if value.get("sid").is_none() {
                                let channel = match value["type"].as_str() {
                                    Some("user_order") => "user_orders",
                                    Some("market_position") => "market_positions",
                                    _ => "fill",
                                };
                                value["sid"] = sids[channel].into();
                                frame = value.to_string();
                            }
                            if ws_client
                                .send(Message::Text(frame.into()))
                                .await
                                .is_err()
                            {
                                break;
                            }
                        }
                    }
                }
            }
        });
        let transport = KalshiDataClientConfig {
            api_key_id: Some("proof-test".into()),
            private_key: Some(keys::rsa_pkcs8().into()),
            base_url_http: Some(format!("http://{http_address}").into()),
            base_url_ws: Some(format!("ws://{ws_address}/ws").into()),
            ..Default::default()
        };
        let mut private = stream(&transport);
        private.http = KalshiHttpClient::new_authenticated(&transport).unwrap();
        private.config.exchange_index = 3;
        if select {
            private.instrument_ids = Arc::from([instrument_id]);
        }
        let (ws, ws_events) =
            KalshiWebSocketClient::new_execution(transport.clone(), private.test_intake()).unwrap();
        if subscribe_fill {
            ws.subscribe(crate::websocket::messages::KalshiSubscription {
                channel: crate::websocket::messages::KalshiChannel::Fill,
                market_tickers: Vec::new(),
            })
            .unwrap();
        }
        if select {
            use crate::websocket::messages::{KalshiChannel, KalshiSubscription};
            for channel in [KalshiChannel::UserOrders, KalshiChannel::MarketPositions] {
                ws.subscribe(KalshiSubscription {
                    channel,
                    market_tickers: Vec::new(),
                })
                .unwrap();
            }
        }
        ws.connect().await.unwrap();
        private.ws_client = ws.clone();
        private
            .definitions
            .write()
            .unwrap()
            .insert(instrument_id, instrument);
        let client_id = ClientOrderId::from(client_id);
        let trade_id = TradeId::from(TRADE);
        let strategy_id = StrategyId::from("PROOF-001");
        let mut order = OrderTestBuilder::new(OrderType::Limit)
            .trader_id(private.emitter.trader_id())
            .strategy_id(strategy_id)
            .instrument_id(instrument_id)
            .client_order_id(client_id)
            .side(OrderSide::Buy)
            .quantity(Quantity::from(order_qty))
            .price(Price::from("0.600000"))
            .post_only(!restore_order)
            .build();
        let initialized = order.clone();
        let account_id = private.emitter.account_id();
        order
            .apply(OrderEventAny::Submitted(OrderSubmitted::new(
                order.trader_id(),
                order.strategy_id(),
                instrument_id,
                client_id,
                account_id,
                nautilus_core::UUID4::new(),
                UnixNanos::from(1),
                UnixNanos::from(1),
            )))
            .unwrap();
        order
            .apply(OrderEventAny::Accepted(OrderAccepted::new(
                order.trader_id(),
                order.strategy_id(),
                instrument_id,
                client_id,
                VENUE_ORDER.into(),
                account_id,
                nautilus_core::UUID4::new(),
                UnixNanos::from(2),
                UnixNanos::from(2),
                false,
            )))
            .unwrap();
        let cached_order = if restore_order {
            order.clone()
        } else {
            initialized
        };
        {
            let mut state = private.state.lock().unwrap();
            state.start = UnixNanos::from(1);
            state.positions.insert(instrument_id, Decimal::ZERO);
            if restore_order {
                state.restore(order);
            }
            super::super::account::fixtures::seed_total(
                &mut state.ledger,
                Decimal::from(100),
                UnixNanos::from(BALANCE_VENUE_NANOS),
            )
            .unwrap();
        }
        let (output, emitted) = tokio::sync::mpsc::unbounded_channel();
        private.emitter.set_sender(output);
        let (command_sender, requests) = tokio::sync::mpsc::unbounded_channel();
        let (event_sender, receiver) = tokio::sync::mpsc::unbounded_channel();
        Self {
            private,
            ws,
            http_task,
            ws_task,
            books,
            instrument_id,
            client_id,
            trade_id,
            strategy_id,
            cached_order,
            account_id,
            ws_events,
            command_sender,
            event_sender,
            receiver,
            requests,
            emitted,
            emitted_account: None,
            refresh_again: AtomicBool::new(false),
            notices,
            http_targets,
            transport,
            fill_sid,
        }
    }

    async fn recover(&mut self) -> RecoveryOutcome {
        self.recover_result().await.expect("populated pass")
    }

    async fn recover_result(&mut self) -> anyhow::Result<RecoveryOutcome> {
        self.private
            .recover(&mut self.receiver, &mut self.requests, &self.refresh_again)
            .await
    }

    fn drain(&mut self) -> Vec<nautilus_common::messages::ExecutionEvent> {
        let mut events = Vec::new();
        while let Ok(event) = self.emitted.try_recv() {
            if let nautilus_common::messages::ExecutionEvent::Account(state) = &event {
                self.emitted_account = Some(state.clone());
            }
            events.push(event);
        }
        self.observe_emitted_account();
        events
    }

    /// Latch the account the worker just enqueued, the way
    /// `msgbus::subscribe_account_state` does after `Portfolio::update_account`.
    fn observe_emitted_account(&self) {
        let Some(event) = self.emitted_account.clone() else {
            return;
        };
        let mut cache = Cache::default();
        cache
            .add_account(AccountAny::from(event.clone()))
            .expect("due account");
        observe_delivered_account(
            &mut self.private.state.lock().expect("private state"),
            &cache,
            &event,
        );
    }

    fn notice_trade(&self, trade: &str, ts: u64) -> bool {
        let message: KalshiWsMessage = serde_json::from_value(serde_json::json!({
            "type": "fill",
            "sid": 3,
            "msg": {
                "trade_id": trade,
                "order_id": VENUE_ORDER,
                "market_ticker": self.instrument_id.symbol.as_str(),
                "ts": ts,
                "exchange_index": 3, "subaccount": 0
            }
        }))
        .unwrap();
        self.private.test_notice(message).unwrap()
    }

    /// A legacy replay omits `order_id`. The named id already stored must survive.
    /// Design:55, root 3.
    fn queue_legacy_notice(&self, trade: &str, ts: u64) {
        let message = serde_json::json!({
            "type": "fill",
            "sid": 3,
            "msg": {
                "trade_id": trade,
                "market_ticker": self.instrument_id.symbol.as_str(),
                "ts": ts,
                "exchange_index": 3, "subaccount": 0
            }
        });
        let message: KalshiWsMessage = serde_json::from_value(message).unwrap();
        self.event_sender
            .send(PrivateEvent::Notice(self.private.test_admit(message)))
            .unwrap();
    }

    fn notice_order(&self, trade: &str) -> Option<VenueOrderId> {
        self.private
            .state
            .lock()
            .unwrap()
            .registry
            .lock()
            .unwrap()
            .notices()
            .get(&TradeId::from(trade))
            .and_then(|notice| notice.order)
    }

    fn set_fill(&self, fill_qty: &str, remaining: &str, position: &str) {
        let mut books = self.books.lock().expect("books");
        books.orders["orders"][0]["fill_count_fp"] = fill_qty.into();
        books.orders["orders"][0]["remaining_count_fp"] = remaining.into();
        books.positions["market_positions"][0]["position_fp"] = position.into();
        if fill_qty == "0.00" {
            books.fills["fills"] = serde_json::json!([]);
        }
    }

    /// The engine's order can be smaller than the private projection. Design:108, root 2.
    fn resize_cached(&mut self, qty: &str) {
        let mut order = OrderTestBuilder::new(OrderType::Limit)
            .trader_id(self.private.emitter.trader_id())
            .strategy_id(self.strategy_id)
            .instrument_id(self.instrument_id)
            .client_order_id(self.client_id)
            .side(OrderSide::Buy)
            .quantity(Quantity::from(qty))
            .price(Price::from("0.600000"))
            .build();
        let account_id = self.account_id;
        order
            .apply(OrderEventAny::Submitted(OrderSubmitted::new(
                order.trader_id(),
                order.strategy_id(),
                self.instrument_id,
                self.client_id,
                account_id,
                nautilus_core::UUID4::new(),
                UnixNanos::from(1),
                UnixNanos::from(1),
            )))
            .unwrap();
        order
            .apply(OrderEventAny::Accepted(OrderAccepted::new(
                order.trader_id(),
                order.strategy_id(),
                self.instrument_id,
                self.client_id,
                VENUE_ORDER.into(),
                account_id,
                nautilus_core::UUID4::new(),
                UnixNanos::from(2),
                UnixNanos::from(2),
                false,
            )))
            .unwrap();
        self.cached_order = order;
    }

    fn push_fill(&self, trade: &str, qty: &str, created: &str) {
        let mut books = self.books.lock().expect("books");
        let mut fill = books.fills["fills"]
            .as_array()
            .and_then(|fills| fills.first().cloned())
            .unwrap_or_else(|| {
                // The flat phase removed the template. Rebuild from the order row.
                serde_json::json!({
                    "fill_id": trade,
                    "trade_id": trade,
                    "order_id": VENUE_ORDER,
                    "ticker": self.instrument_id.symbol.as_str(),
                    "market_ticker": self.instrument_id.symbol.as_str(),
                    "outcome_side": "yes",
                    "book_side": "bid",
                    "count_fp": qty,
                    "yes_price_dollars": "0.600000",
                    "no_price_dollars": "0.400000",
                    "fee_cost": "0.0001",
                    "is_taker": true,
                    "exchange_index": 3,
                    "subaccount_number": 0,
                    "created_time": created,
                    "ts": 1_760_672_490
                })
            });
        fill["fill_id"] = trade.into();
        fill["trade_id"] = trade.into();
        fill["count_fp"] = qty.into();
        fill["created_time"] = created.into();
        let fills = books.fills["fills"].as_array_mut().unwrap();
        if let Some(existing) = fills.iter_mut().find(|row| row["trade_id"] == trade) {
            *existing = fill;
        } else {
            fills.push(fill);
        }
    }

    fn registry_state(&self, trade: TradeId) -> Option<ApplicationState> {
        let state = self.private.state.lock().unwrap();
        let registry = state.registry.lock().unwrap();
        registry.state(self.client_id, trade)
    }

    async fn shutdown(self) {
        let _kept = (&self.ws_events, &self.command_sender, &self.event_sender);
        self.ws.stop().await.unwrap();
        self.http_task.abort();
        self.ws_task.abort();
    }
}

struct Counts {
    manager: Arc<AtomicU64>,
    positives: Arc<AtomicU64>,
    declines: Arc<AtomicU64>,
    adapter: u64,
}

impl Counts {
    fn new() -> Self {
        Self {
            manager: Arc::new(AtomicU64::new(0)),
            positives: Arc::new(AtomicU64::new(0)),
            declines: Arc::new(AtomicU64::new(0)),
            adapter: 0,
        }
    }
}

struct Owner {
    engine: Rc<RefCell<ExecutionEngine>>,
    cache: Rc<RefCell<Cache>>,
    // Kept so `handle_event` stays registered for the life of the pass.
    _manager: Rc<RefCell<OrderManager>>,
    filled: TypedHandler<OrderEventAny>,
    declined: TypedHandler<OrderEventAny>,
    strategy: TypedHandler<OrderEventAny>,
    strategy_topic: String,
}

impl Owner {
    fn new(peer: &ProofPeer, counts: &Counts, install_order: bool) -> Self {
        let clock = Rc::new(RefCell::new(VirtualClock::new()));
        let cache = Rc::new(RefCell::new(Cache::default()));
        cache
            .borrow_mut()
            .add_instrument(
                peer.private
                    .definitions
                    .read()
                    .unwrap()
                    .get(&peer.instrument_id)
                    .unwrap()
                    .clone()
                    .into(),
            )
            .unwrap();
        if install_order {
            cache
                .borrow_mut()
                .add_order(peer.cached_order.clone(), None, None, false)
                .unwrap();
        }
        let total = Money::new(100.0, Currency::USD());
        let zero = Money::zero(Currency::USD());
        cache
            .borrow_mut()
            .add_account(AccountAny::from(AccountState::new(
                peer.account_id,
                AccountType::Cash,
                vec![AccountBalance::new(total, zero, total)],
                Vec::new(),
                true,
                nautilus_core::UUID4::new(),
                UnixNanos::from(1),
                UnixNanos::from(2),
                Some(Currency::USD()),
            )))
            .unwrap();
        let engine = Rc::new(RefCell::new(ExecutionEngine::new(
            Rc::clone(&clock) as Rc<RefCell<dyn Clock>>,
            Rc::clone(&cache),
            None,
        )));
        let manager = Rc::new(RefCell::new(OrderManager::new(
            Rc::clone(&clock) as Rc<RefCell<dyn Clock>>,
            Rc::clone(&cache),
            false,
        )));
        let registry = Arc::clone(&peer.private.state.lock().unwrap().registry);
        let ready = Arc::clone(&peer.private.ready);
        let positive_count = Arc::clone(&counts.positives);
        let positive_registry = Arc::clone(&registry);
        let account = peer.account_id;
        let venue = peer.instrument_id.venue;
        let filled = TypedHandler::from(move |event: &OrderEventAny| {
            let OrderEventAny::Filled(fill) = event else {
                return;
            };
            if fill.account_id != account || fill.instrument_id.venue != venue {
                return;
            }
            positive_count.fetch_add(1, Ordering::SeqCst);
            let mut registry = positive_registry.lock().expect("registry");
            if registry.record_publication(fill) {
                ready.store(false, Ordering::Release);
            }
        });
        let decline_count = Arc::clone(&counts.declines);
        let decline_registry = registry;
        let decline_cache = Rc::clone(&cache);
        let declined = TypedHandler::from(move |event: &OrderEventAny| {
            let OrderEventAny::Filled(fill) = event else {
                return;
            };
            decline_count.fetch_add(1, Ordering::SeqCst);
            let prepared = match decline_cache.try_borrow() {
                Err(_) => Err(CacheLookup::Unavailable),
                Ok(cache) => match cache.order(&fill.client_order_id) {
                    None => Err(CacheLookup::Missing),
                    Some(order) => Ok(order.clone()),
                },
            };
            let mut registry = decline_registry.lock().expect("registry");
            let lookup = match &prepared {
                Err(lookup) => *lookup,
                Ok(order) => registry.decline_receipt(order, fill).0,
            };
            registry.record_decline(
                fill.client_order_id,
                fill.trade_id,
                fill.event_id,
                lookup,
                fill.ts_event,
                Some(fill.venue_order_id),
                Some(fill.instrument_id),
            );
        });
        let manager_count = Arc::clone(&counts.manager);
        let manager_for_handler = Rc::clone(&manager);
        let strategy = TypedHandler::from(move |event: &OrderEventAny| {
            if matches!(event, OrderEventAny::Filled(_)) {
                manager_count.fetch_add(1, Ordering::SeqCst);
            }
            manager_for_handler.borrow_mut().handle_event(event);
        });
        let strategy_topic = format!("events.order.{}", peer.strategy_id);
        msgbus::subscribe_order_events("events.order_filled.*".into(), filled.clone(), None);
        msgbus::subscribe_order_events(
            "events.order_fill_declined.*".into(),
            declined.clone(),
            None,
        );
        msgbus::subscribe_order_events(strategy_topic.clone().into(), strategy.clone(), None);
        Self {
            engine,
            cache,
            _manager: manager,
            filled,
            declined,
            strategy,
            strategy_topic,
        }
    }

    fn read(&self, peer: &ProofPeer, trade: TradeId, complete: bool, counts: &Counts) -> Reading {
        let state = peer.private.state.lock().expect("private state");
        let registry = state.registry.lock().expect("fill registry");
        let cache = self.cache.borrow();
        let order = cache.order(&peer.client_id);
        let position = cache
            .positions_open(None, Some(&peer.instrument_id), None, None, None)
            .into_iter()
            .map(|position| position.signed_qty)
            .sum();
        let cash = cache.account(&peer.account_id).and_then(|account| {
            account.last_event().and_then(|event| {
                event
                    .balances
                    .first()
                    .map(|balance| balance.total.as_decimal())
            })
        });
        Reading {
            complete,
            ready: peer.private.ready.load(Ordering::Acquire),
            generation: state.epoch,
            session: state.session.clone(),
            window: state.start,
            state: registry.state(peer.client_id, trade),
            attempt: registry.attempt_id(peer.client_id, trade),
            proof: registry.proof_of(peer.client_id, trade),
            accepted: registry.accepted_trades(peer.client_id),
            rest_debt: registry.rest_rows().contains_key(&trade),
            notice: registry.notices().contains_key(&trade),
            lookback: registry.lookback_of(peer.client_id, trade),
            manager: counts.manager.load(Ordering::SeqCst),
            adapter_fills: counts.adapter,
            positives: counts.positives.load(Ordering::SeqCst),
            declines: counts.declines.load(Ordering::SeqCst),
            cache_trades: order
                .as_ref()
                .map(|order| order.trade_ids().len())
                .unwrap_or(0),
            filled: order
                .as_ref()
                .map(|order| order.filled_qty().as_decimal())
                .unwrap_or(Decimal::ZERO),
            leaves: order
                .as_ref()
                .map(|order| order.leaves_qty().as_decimal())
                .unwrap_or(Decimal::ZERO),
            position,
            cash,
        }
    }
}

impl Drop for Owner {
    fn drop(&mut self) {
        let _kept = &self._manager;
        msgbus::unsubscribe_order_events("events.order_filled.*".into(), &self.filled);
        msgbus::unsubscribe_order_events("events.order_fill_declined.*".into(), &self.declined);
        msgbus::unsubscribe_order_events(self.strategy_topic.as_str().into(), &self.strategy);
    }
}

fn is_complete(outcome: &RecoveryOutcome) -> bool {
    matches!(outcome, RecoveryOutcome::Complete)
}

/// Recovery publishes a replacement Cash mark and stays closed until `drain` latches it.
/// The same retained pass then opens. No second REST collection.
fn open_observed_replay(peer: &mut ProofPeer, closed: &RecoveryOutcome) {
    assert!(
        !is_complete(closed),
        "the replacement account keeps the replay closed: {closed:?}"
    );

    let opened = peer.private.finish_retained(&mut peer.receiver);
    assert!(
        is_complete(&opened.outcome),
        "the observed account opens the replay: {opened:?}"
    );
}

fn count_trade(events: &[nautilus_common::messages::ExecutionEvent], trade: TradeId) -> u64 {
    events
        .iter()
        .filter(|event| match event {
            nautilus_common::messages::ExecutionEvent::Order(OrderEventAny::Filled(fill)) => {
                fill.trade_id == trade
            }
            _ => false,
        })
        .count() as u64
}

fn split_held(
    events: Vec<nautilus_common::messages::ExecutionEvent>,
    trade: TradeId,
) -> (Vec<OrderEventAny>, Option<OrderEventAny>) {
    let mut others = Vec::new();
    let mut held = None;
    for event in events {
        match event {
            nautilus_common::messages::ExecutionEvent::Order(order_event) => {
                if let OrderEventAny::Filled(fill) = &order_event {
                    if fill.trade_id == trade {
                        assert!(held.is_none(), "one fill belongs to one order");
                        held = Some(order_event);
                        continue;
                    }
                }
                others.push(order_event);
            }
            nautilus_common::messages::ExecutionEvent::Account(_) => {}
            _ => {}
        }
    }
    (others, held)
}

fn assert_closed_pending(pre: &Reading) {
    assert!(!pre.complete, "held T keeps the pass closed");
    assert!(!pre.ready, "admission stays closed while T is held");
    assert_eq!(pre.state, Some(ApplicationState::Pending));
    assert!(
        pre.attempt.is_some(),
        "the pending attempt id is the real event"
    );
    assert!(pre.proof.is_none());
    assert!(pre.accepted.is_empty(), "final set is empty before process");
    assert!(
        !pre.rest_debt,
        "the REST row was adopted onto the bound key"
    );
    assert!(!pre.notice, "REST-only debt is not a websocket notice");
    assert!(pre.lookback.is_some(), "REST-only lookback is pinned");
    assert_eq!(pre.manager, 0);
    assert_eq!(pre.adapter_fills, 1);
    assert_eq!(pre.positives, 0);
    assert_eq!(pre.declines, 0);
    assert_eq!(pre.cache_trades, 0);
    assert_eq!(pre.filled, Decimal::ZERO);
    assert_eq!(pre.position, Decimal::ZERO);
    assert!(pre.generation.is_some());
    assert!(!pre.session.is_empty());
    assert_eq!(pre.window, UnixNanos::default());
    assert!(pre.cash.is_some(), "the account mark is in Cache before T");
}

fn assert_after_process(mid: &Reading, trade: TradeId) {
    assert!(
        !mid.complete,
        "the original pass stays Incomplete until the worker"
    );
    assert!(!mid.ready, "process does not open admission");
    assert_eq!(mid.state, Some(ApplicationState::Accepted));
    assert_eq!(mid.proof, Some(ProofSource::Publication));
    assert_eq!(mid.accepted, vec![trade]);
    assert_eq!(mid.manager, 1);
    assert_eq!(mid.positives, 1);
    assert_eq!(mid.declines, 0);
    assert_eq!(mid.cache_trades, 1);
    assert_eq!(mid.filled, Decimal::ONE);
    assert_eq!(mid.leaves, Decimal::ONE);
    assert_eq!(mid.position, Decimal::ONE);
}

/// Cases 1 and 5. REST first, one held fill, worker gated, then released with no new REST.
async fn rest_first(install_order: bool) -> (Reading, Reading, Reading, nautilus_core::UUID4) {
    let mut peer = ProofPeer::open().await;
    assert!(peer.registry_state(peer.trade_id).is_none());
    let outcome = peer.recover().await;
    let events = peer.drain();
    let adapter = count_trade(&events, peer.trade_id);
    let counts = Counts::new();
    let mut counts = counts;
    counts.adapter = adapter;
    let owner = Owner::new(&peer, &counts, install_order);
    let (others, held) = split_held(events, peer.trade_id);
    for event in &others {
        owner.engine.borrow_mut().process(event);
    }
    let held = held.expect("held T");
    let attempt = owner
        .read(&peer, peer.trade_id, is_complete(&outcome), &counts)
        .attempt
        .expect("attempt");
    let event_id = match &held {
        OrderEventAny::Filled(fill) => fill.event_id,
        _ => panic!("held event is the fill"),
    };
    assert_eq!(attempt, event_id, "the attempt is the emitted event id");
    let pre = owner.read(&peer, peer.trade_id, is_complete(&outcome), &counts);
    owner.engine.borrow_mut().process(&held);
    let mid = owner.read(&peer, peer.trade_id, is_complete(&outcome), &counts);
    let finish = peer.private.finish_retained(&mut peer.receiver);
    let post = owner.read(&peer, peer.trade_id, is_complete(&finish.outcome), &counts);
    assert_eq!(finish.continuation, PassContinuation::Settled);
    drop(owner);
    let replay = peer.recover().await;
    let replay_events = peer.drain();
    assert_eq!(count_trade(&replay_events, peer.trade_id), 0);
    open_observed_replay(&mut peer, &replay);
    peer.shutdown().await;
    (pre, mid, post, event_id)
}

#[tokio::test]
async fn proof_case_01_rest_first_three_readings() {
    {
        let (pre, mid, post, _event) = rest_first(true).await;
        assert_closed_pending(&pre);
        assert_after_process(&mid, TradeId::from(TRADE));
        assert!(post.complete, "releasing the worker opens this pass");
        assert!(post.ready);
        assert_eq!(post.state, Some(ApplicationState::Accepted));
        assert_eq!(post.manager, 1);
        assert_eq!(post.adapter_fills, 1);
        assert!(!post.rest_debt);
        assert_eq!(post.window, UnixNanos::default());
        assert!(post.lookback.is_some());
        assert_eq!(post.proof, Some(ProofSource::Publication));
    }
}

/// Case 5. The same held pass opens when the worker is released and the next REST body is not required.
#[tokio::test]
async fn proof_case_05_positive_after_enqueue_three_readings() {
    {
        let (pre, mid, post, event_id) = rest_first(true).await;
        assert_closed_pending(&pre);
        assert_eq!(pre.attempt, Some(event_id));
        assert_after_process(&mid, TradeId::from(TRADE));
        assert!(
            mid.attempt.is_none(),
            "acceptance retires the outstanding attempt"
        );
        assert!(!mid.ready, "the worker is still gated");
        assert!(
            post.complete && post.ready,
            "this pass opens without another REST read"
        );
        assert!(post.attempt.is_none());
        assert_eq!(post.accepted, vec![TradeId::from(TRADE)]);
        assert_eq!(post.manager, 1);
        assert_eq!(post.adapter_fills, 1);
    }
}

#[tokio::test]
async fn proof_case_06_first_decline_three_readings() {
    let mut peer = ProofPeer::open().await;
    let outcome = peer.recover().await;
    let events = peer.drain();
    let counts = Counts {
        adapter: count_trade(&events, peer.trade_id),
        ..Counts::new()
    };
    // The closed order is gone from Cache. The late fill is a real decline.
    let owner = Owner::new(&peer, &counts, false);
    let (_others, held) = split_held(events, peer.trade_id);
    let held = held.expect("held T");
    let pre = owner.read(&peer, peer.trade_id, is_complete(&outcome), &counts);
    assert!(!pre.complete && !pre.ready);
    assert_eq!(pre.state, Some(ApplicationState::Pending));
    assert_eq!(pre.manager, 0);
    assert_eq!(pre.cache_trades, 0);
    let first_attempt = pre.attempt.expect("pending attempt");
    owner.engine.borrow_mut().process(&held);
    let mid = owner.read(&peer, peer.trade_id, is_complete(&outcome), &counts);
    assert_eq!(mid.state, Some(ApplicationState::Declined));
    assert_eq!(mid.declines, 1);
    assert_eq!(mid.positives, 0);
    assert_eq!(mid.manager, 0);
    assert_eq!(mid.cache_trades, 0);
    assert_eq!(mid.position, Decimal::ZERO);
    assert_eq!(mid.filled, Decimal::ZERO);
    let finish = peer.private.finish_retained(&mut peer.receiver);
    assert!(
        !is_complete(&finish.outcome),
        "a decline does not open admission"
    );
    assert!(!peer.private.ready.load(Ordering::Acquire));
    drop(owner);
    let again = peer.recover().await;
    let retry_events = peer.drain();
    let retry = count_trade(&retry_events, peer.trade_id);
    assert_eq!(retry, 1, "a fresh scoped row sends one new attempt");
    let (_others, retry_held) = split_held(retry_events, peer.trade_id);
    let retry_held = retry_held.expect("retry fill");
    let retry_id = match &retry_held {
        OrderEventAny::Filled(fill) => fill.event_id,
        _ => panic!("retry is a fill"),
    };
    assert_ne!(
        retry_id, first_attempt,
        "the new attempt has a new event id"
    );
    let owner = Owner::new(&peer, &counts, false);
    owner.engine.borrow_mut().process(&retry_held);
    let after = owner.read(&peer, peer.trade_id, is_complete(&again), &counts);
    assert_eq!(after.state, Some(ApplicationState::Declined));
    assert_eq!(after.manager, 0);
    assert_eq!(after.positives, 0);
    assert!(!after.complete);
    let closed = peer.private.finish_retained(&mut peer.receiver);
    assert!(!is_complete(&closed.outcome));
    assert!(!peer.private.ready.load(Ordering::Acquire));
    drop(owner);
    peer.shutdown().await;
}

#[tokio::test]
async fn proof_case_10_duplicate_while_gated_three_readings() {
    let mut peer = ProofPeer::open().await;
    let outcome = peer.recover().await;
    let events = peer.drain();
    let counts = Counts {
        adapter: count_trade(&events, peer.trade_id),
        ..Counts::new()
    };
    let owner = Owner::new(&peer, &counts, true);
    let (_others, held) = split_held(events, peer.trade_id);
    let held = held.expect("held T");
    let pre = owner.read(&peer, peer.trade_id, is_complete(&outcome), &counts);
    assert_closed_pending(&pre);
    owner.engine.borrow_mut().process(&held);
    let mid = owner.read(&peer, peer.trade_id, is_complete(&outcome), &counts);
    assert_after_process(&mid, peer.trade_id);
    owner.engine.borrow_mut().process(&held);
    let dup = owner.read(&peer, peer.trade_id, is_complete(&outcome), &counts);
    assert_eq!(dup.state, Some(ApplicationState::Accepted));
    // The duplicate decline's exact Cache receipt is the later proof. Design:45-46, root 6.
    assert_eq!(dup.proof, Some(ProofSource::CacheReceipt));
    assert_eq!(dup.manager, 1, "a duplicate decline is not a strategy fill");
    assert_eq!(dup.positives, 1);
    assert_eq!(dup.declines, 1);
    assert_eq!(dup.cache_trades, 1);
    assert_eq!(dup.filled, Decimal::ONE);
    assert_eq!(dup.position, Decimal::ONE);
    assert!(!dup.ready);
    let finish = peer.private.finish_retained(&mut peer.receiver);
    let post = owner.read(&peer, peer.trade_id, is_complete(&finish.outcome), &counts);
    assert!(
        post.complete && post.ready,
        "only the released worker opens"
    );
    assert_eq!(post.manager, 1);
    assert_eq!(post.adapter_fills, 1);
    drop(owner);
    peer.shutdown().await;
}

#[tokio::test]
async fn proof_case_10_duplicate_after_open_three_readings() {
    let mut peer = ProofPeer::open().await;
    let outcome = peer.recover().await;
    let events = peer.drain();
    let counts = Counts {
        adapter: count_trade(&events, peer.trade_id),
        ..Counts::new()
    };
    let owner = Owner::new(&peer, &counts, true);
    let (_others, held) = split_held(events, peer.trade_id);
    let held = held.expect("held T");
    owner.engine.borrow_mut().process(&held);
    let finish = peer.private.finish_retained(&mut peer.receiver);
    let open = owner.read(&peer, peer.trade_id, is_complete(&finish.outcome), &counts);
    assert!(open.complete && open.ready);
    assert_eq!(open.manager, 1);
    assert!(
        open.attempt.is_none(),
        "the notice is retired once the pass opens"
    );
    owner.engine.borrow_mut().process(&held);
    let dup = owner.read(&peer, peer.trade_id, is_complete(&finish.outcome), &counts);
    assert!(
        dup.ready,
        "a duplicate after open does not revoke the grant"
    );
    assert_eq!(dup.state, Some(ApplicationState::Accepted));
    assert_eq!(dup.manager, 1);
    assert_eq!(dup.positives, 1);
    assert_eq!(dup.declines, 1);
    assert_eq!(dup.filled, Decimal::ONE);
    assert_eq!(dup.position, Decimal::ONE);
    assert_eq!(dup.cache_trades, 1);
    drop(owner);
    let replay = peer.recover().await;
    assert_eq!(count_trade(&peer.drain(), peer.trade_id), 0);
    open_observed_replay(&mut peer, &replay);
    let _ = outcome;
    peer.shutdown().await;
}

// The same owner stays across the second read. A fresh cache would apply T1 again
// and the raw manager count would no longer be one invocation per fill. Design:144.
#[tokio::test(flavor = "current_thread")]
async fn proof_case_03_later_partial_three_readings() {
    let mut peer = ProofPeer::open().await;
    let outcome = peer.recover().await;
    let events = peer.drain();
    let counts = Counts {
        adapter: count_trade(&events, peer.trade_id),
        ..Counts::new()
    };
    let owner = Owner::new(&peer, &counts, true);
    let (_others, held) = split_held(events, peer.trade_id);
    let held = held.expect("held T1");
    // T2 is already received and absent from this REST snapshot.
    peer.notice_trade("fill-b", 1_760_672_500);
    let pre = owner.read(&peer, peer.trade_id, is_complete(&outcome), &counts);
    assert!(!pre.complete && !pre.ready);
    assert_eq!(pre.state, Some(ApplicationState::Pending));
    assert_eq!(pre.manager, 0);
    assert_eq!(pre.cache_trades, 0);
    let t2 = TradeId::from("fill-b");
    assert_eq!(
        peer.registry_state(t2),
        None,
        "T2 is not bound until REST covers it"
    );
    assert!(
        peer.private
            .state
            .lock()
            .unwrap()
            .registry
            .lock()
            .unwrap()
            .notices()
            .contains_key(&t2),
        "T2 stays pinned as a notice"
    );
    owner.engine.borrow_mut().process(&held);
    let mid = owner.read(&peer, peer.trade_id, is_complete(&outcome), &counts);
    assert_eq!(mid.state, Some(ApplicationState::Accepted));
    assert_eq!(mid.manager, 1);
    assert_eq!(mid.cache_trades, 1);
    let finish = peer.private.finish_retained(&mut peer.receiver);
    assert!(
        !is_complete(&finish.outcome),
        "T2 blocks every completion, including an intervening one"
    );
    assert!(!peer.private.ready.load(Ordering::Acquire));
    let window = peer.private.state.lock().unwrap().start;
    assert_eq!(window, UnixNanos::default(), "the window cannot pass T2");

    {
        let mut books = peer.books.lock().expect("books");
        books.orders["orders"][0]["fill_count_fp"] = "2.00".into();
        books.orders["orders"][0]["remaining_count_fp"] = "0.00".into();
        books.positions["market_positions"][0]["position_fp"] = "2.00".into();
        let mut second = books.fills["fills"][0].clone();
        second["fill_id"] = "fill-b".into();
        second["trade_id"] = "fill-b".into();
        second["created_time"] = "2026-10-17T03:31:40Z".into();
        books.fills["fills"].as_array_mut().unwrap().push(second);
    }
    let covered = peer.recover().await;
    let more = peer.drain();
    assert_eq!(count_trade(&more, peer.trade_id), 0, "T1 is not sent again");
    assert_eq!(count_trade(&more, t2), 1, "T2 is the one new emission");
    let (_others, t2_held) = split_held(more, t2);
    let t2_held = t2_held.expect("held T2");
    let before_t2 = owner.read(&peer, t2, is_complete(&covered), &counts);
    assert_eq!(before_t2.state, Some(ApplicationState::Pending));
    assert!(!before_t2.complete);
    assert_eq!(before_t2.manager, 1, "T1 is the only strategy fill so far");
    assert_eq!(before_t2.cache_trades, 1);
    owner.engine.borrow_mut().process(&t2_held);
    let after_t2 = owner.read(&peer, t2, is_complete(&covered), &counts);
    assert_eq!(after_t2.state, Some(ApplicationState::Accepted));
    assert_eq!(after_t2.manager, 2);
    assert_eq!(after_t2.cache_trades, 2);
    let opened = peer.private.finish_retained(&mut peer.receiver);
    let end = owner.read(&peer, t2, is_complete(&opened.outcome), &counts);
    assert!(
        end.complete && end.ready,
        "both fills are covered: {opened:?}"
    );
    assert_eq!(end.manager, 2);
    assert_eq!(
        peer.registry_state(peer.trade_id),
        Some(ApplicationState::Accepted)
    );
    drop(owner);
    peer.shutdown().await;
}

/// Case 2. A named notice, then its legacy replay, before REST has the fill.
/// Coverage later sends one event. B's distinct fill is covered while A is not.
/// Design:55, Design:144, root 3.
#[tokio::test]
async fn proof_case_02_ws_before_and_during_rest_three_readings() {
    b_covered_while_a_is_missing().await;
    let mut peer = ProofPeer::open().await;
    let template = peer.books.lock().unwrap().fills["fills"][0].clone();
    peer.set_fill("0.00", "2.00", "0.00");
    peer.notice_trade(TRADE, 1_760_672_490);
    let original = notice_facts(&peer, TRADE).unwrap();
    peer.queue_legacy_notice(TRADE, 1_760_672_491);
    let outcome = peer.recover().await;
    assert_eq!(notice_facts(&peer, TRADE), Some(original));
    let events = peer.drain();
    assert_eq!(
        count_trade(&events, peer.trade_id),
        0,
        "uncovered TA sends nothing"
    );
    assert!(!is_complete(&outcome), "the pass stays closed: {outcome:?}");
    assert!(!peer.private.ready.load(Ordering::Acquire));
    assert_eq!(peer.registry_state(peer.trade_id), None);
    assert_eq!(
        peer.notice_order(TRADE)
            .as_ref()
            .map(|id| id.as_str().to_owned()),
        Some(VENUE_ORDER.to_owned()),
        "a legacy replay keeps the named venue id"
    );
    let counts = Counts::new();
    let owner = Owner::new(&peer, &counts, true);
    let pre = owner.read(&peer, peer.trade_id, is_complete(&outcome), &counts);
    assert_eq!(pre.manager, 0);
    assert_eq!(pre.cache_trades, 0);
    assert_eq!(pre.adapter_fills, 0);
    assert!(!pre.ready);

    {
        let mut books = peer.books.lock().unwrap();
        books.orders["orders"][0]["fill_count_fp"] = "1.00".into();
        books.orders["orders"][0]["remaining_count_fp"] = "1.00".into();
        books.positions["market_positions"][0]["position_fp"] = "1.00".into();
        books.fills["fills"].as_array_mut().unwrap().push(template);
    }
    let covered = peer.recover().await;
    let more = peer.drain();
    assert_eq!(count_trade(&more, peer.trade_id), 1);
    let mut counts = counts;
    counts.adapter = 1;
    let (_others, held) = split_held(more, peer.trade_id);
    let held = held.expect("held TA");
    let held_reading = owner.read(&peer, peer.trade_id, is_complete(&covered), &counts);
    assert_eq!(held_reading.state, Some(ApplicationState::Pending));
    assert!(!held_reading.complete);
    assert_eq!(held_reading.manager, 0);
    owner.engine.borrow_mut().process(&held);
    let mid = owner.read(&peer, peer.trade_id, is_complete(&covered), &counts);
    assert_eq!(mid.state, Some(ApplicationState::Accepted));
    assert_eq!(mid.manager, 1);
    assert_eq!(mid.cache_trades, 1);
    assert_eq!(mid.positives, 1);
    let finish = peer.private.finish_retained(&mut peer.receiver);
    let post = owner.read(&peer, peer.trade_id, is_complete(&finish.outcome), &counts);
    assert!(
        post.complete && post.ready,
        "coverage opens after the one fill: {finish:?}"
    );
    assert_eq!(post.manager, 1);
    drop(owner);
    let replay = peer.recover().await;
    assert_eq!(count_trade(&peer.drain(), peer.trade_id), 0);
    open_observed_replay(&mut peer, &replay);
    peer.shutdown().await;
}

#[rstest]
fn maker_notice_requires_matching_rest_venue_order() {
    use serde_json::{Value, json};

    let fixtures: Value =
        serde_json::from_str(include_str!("../../test_data/rest_responses.json")).unwrap();
    let frames: Value =
        serde_json::from_str(include_str!("../../test_data/websocket_messages.json")).unwrap();
    let mut frame = frames["fill_native"].clone();
    let ticker = "KXBTC15M-26OCT162330-30";
    let time: jiff::Timestamp = "2026-10-16T01:02:03Z".parse().unwrap();
    let terms = json!({
        "trade_id": "current-fill", "fill_id": "current-fill", "market_ticker": ticker,
        "count_fp": "0.25", "book_side": "bid", "outcome_side": "yes", "is_taker": false,
        "yes_price_dollars": "0.600000", "no_price_dollars": "0.400000", "fee_cost": "0.000000",
        "ts": time.as_second(),
    });
    let mut fill = fixtures["fills"]["fills"][0].clone();
    for (key, value) in terms.as_object().unwrap() {
        frame["msg"][key] = value.clone();
        fill[key] = value.clone();
    }
    frame["msg"]["ts_ms"] = time.as_millisecond().into();
    fill["ticker"] = ticker.into();
    fill["created_time"] = time.to_string().into();

    let mut state = PrivateState::new();
    state
        .test_notice(&serde_json::from_value(frame).unwrap(), false)
        .unwrap();
    let mut snapshot = KalshiExecutionSnapshot {
        orders: Vec::new(),
        fills: vec![serde_json::from_value(fill).unwrap()],
        positions: Vec::new(),
        positions_settled: Vec::new(),
        cutoff: serde_json::from_value(fixtures["cutoff"].clone()).unwrap(),
        lookback_start: None,
        ts_init: timestamp(&Field::Value(time)).unwrap(),
    };
    let notices = RecoveryNotices::default();
    for (venue, trade, covered) in [
        ("unmatched-order", "current-fill", false),
        ("order-a", "current-fill", true),
        ("order-a", "different-trade", false),
        ("order-a", "current-fill", true),
    ] {
        snapshot.fills[0].order_id = venue.into();
        snapshot.fills[0].trade_id = trade.into();
        let result = state.check_notices(&snapshot, &[], &notices, u64::MAX);
        assert_eq!(result.is_ok(), covered, "{venue}, {trade}: {result:?}");
    }
}

/// Case 4. An amend rejection between prepare and commit drops the plan.
/// Named, legacy, and REST-only intake each stay Noticed and closed.
/// Design:33, Design:55, Design:144, root 3.
#[tokio::test]
async fn proof_case_04_stale_amend_three_readings() {
    for mode in ["rest", "named", "legacy"] {
        stale_amend(mode).await;
    }
}

async fn stale_amend(mode: &str) {
    let mut peer = ProofPeer::open().await;
    // Flat position read. The fill is still in the snapshot. Design:33, root 3.
    peer.set_fill("1.00", "1.00", "0.00");
    match mode {
        "named" => assert!(peer.notice_trade(TRADE, 1_760_672_490)),
        "legacy" => peer.queue_legacy_notice(TRADE, 1_760_672_490),
        _ => {}
    }
    let prepared = peer
        .private
        .prepare_pass(&mut peer.receiver, &mut peer.requests, &peer.refresh_again)
        .await
        .expect("prepare");
    {
        let mut state = peer.private.state.lock().unwrap();
        let context = state.orders.get_mut(&peer.client_id).unwrap();
        let rejected = nautilus_model::events::OrderModifyRejected::new(
            context.order.trader_id(),
            context.order.strategy_id(),
            context.order.instrument_id(),
            context.order.client_order_id(),
            ustr::Ustr::from("amend rejected before commit"),
            nautilus_core::UUID4::new(),
            UnixNanos::from(10),
            UnixNanos::from(10),
            false,
            context.order.venue_order_id(),
            Some(peer.account_id),
        );
        context
            .order
            .apply(OrderEventAny::ModifyRejected(rejected))
            .unwrap();
    }
    // Intake already recorded the row. The stale plan is dropped, so nothing is sent
    // and finish stays Incomplete. Design:33, root 3.
    let outcome = peer
        .private
        .apply_collected(&mut peer.receiver, prepared, &peer.refresh_again)
        .await
        .unwrap_or_else(|error| panic!("{mode} apply: {error}"));
    let events = peer.drain();
    assert_eq!(
        count_trade(&events, peer.trade_id),
        0,
        "{mode}: a stale plan sends nothing"
    );
    assert!(
        !is_complete(&outcome),
        "{mode}: a dropped plan stays closed: {outcome:?}"
    );
    assert!(!peer.private.ready.load(Ordering::Acquire), "{mode}");
    assert_eq!(
        peer.registry_state(peer.trade_id),
        Some(ApplicationState::Noticed),
        "{mode}"
    );
    let counts = Counts::new();
    let owner = Owner::new(&peer, &counts, true);
    let pre = owner.read(&peer, peer.trade_id, false, &counts);
    assert_eq!(pre.manager, 0, "{mode}");
    assert_eq!(pre.cache_trades, 0, "{mode}");
    assert_eq!(pre.state, Some(ApplicationState::Noticed), "{mode}");
    assert!(
        pre.lookback.is_some() || pre.rest_debt || pre.notice,
        "{mode}"
    );

    // Fresh coverage explains the same fill and sends it once.
    peer.set_fill("1.00", "1.00", "1.00");
    let again = peer.recover().await;
    let more = peer.drain();
    assert_eq!(
        count_trade(&more, peer.trade_id),
        1,
        "{mode}: fresh coverage sends one fill"
    );
    let mut counts = counts;
    counts.adapter = 1;
    let (_others, held) = split_held(more, peer.trade_id);
    let held = held.expect("held T");
    let held_reading = owner.read(&peer, peer.trade_id, is_complete(&again), &counts);
    assert_eq!(
        held_reading.state,
        Some(ApplicationState::Pending),
        "{mode}"
    );
    assert!(!held_reading.complete, "{mode}");
    assert_eq!(held_reading.manager, 0, "{mode}");
    owner.engine.borrow_mut().process(&held);
    let mid = owner.read(&peer, peer.trade_id, is_complete(&again), &counts);
    assert_eq!(mid.state, Some(ApplicationState::Accepted), "{mode}");
    assert_eq!(mid.manager, 1, "{mode}");
    assert_eq!(mid.positives, 1, "{mode}");
    let finish = peer.private.finish_retained(&mut peer.receiver);
    let post = owner.read(&peer, peer.trade_id, is_complete(&finish.outcome), &counts);
    assert!(post.complete && post.ready, "{mode}: {finish:?}");
    assert_eq!(post.manager, 1, "{mode}");
    drop(owner);
    peer.shutdown().await;
}

/// Case 7. Three orderings of a later positive against the old size.
/// Design:108, Design:144, root 2.
#[tokio::test]
async fn proof_case_07_later_positive_three_readings() {
    later_positive_before_decline().await;
    later_positive_after_decline(false).await;
    later_positive_after_retry_enqueued().await;
}

/// The overfill declines. OrderUpdated then lets that same fill apply once.
/// Design:108, root 2.
async fn later_positive_after_decline(verify_cash_retry: bool) {
    let mut peer = ProofPeer::open_book("4.00", "1.00", "3.00").await;
    peer.resize_cached("2.00");
    let outcome = peer.recover().await;
    let events = peer.drain();
    let counts = Counts {
        adapter: count_trade(&events, peer.trade_id),
        ..Counts::new()
    };
    let owner = Owner::new(&peer, &counts, true);
    let (_others, held) = split_held(events, peer.trade_id);
    let held = held.expect("first fill");
    owner.engine.borrow_mut().process(&held);
    let first = owner.read(&peer, peer.trade_id, is_complete(&outcome), &counts);
    assert_eq!(first.state, Some(ApplicationState::Accepted));
    assert_eq!(first.manager, 1);
    assert_eq!(first.filled, Decimal::ONE);
    let fee = owner
        .cache
        .borrow()
        .order(&peer.client_id)
        .unwrap()
        .commissions()[&Currency::USD()];

    peer.push_fill("fill-late", "2.00", "2026-10-17T03:31:40Z");
    {
        let mut books = peer.books.lock().unwrap();
        books.orders["orders"][0]["fill_count_fp"] = "3.00".into();
        books.orders["orders"][0]["remaining_count_fp"] = "1.00".into();
        books.positions["market_positions"][0]["position_fp"] = "3.00".into();
    }
    if verify_cash_retry {
        assert!(peer.notice_trade("fill-late", 1_792_207_900));
        assert!(!peer.notice_trade("fill-late", 1_792_207_900));
    }
    let second = peer.recover().await;
    let more = peer.drain();
    let late = TradeId::from("fill-late");
    assert_eq!(count_trade(&more, peer.trade_id), 0);
    assert_eq!(count_trade(&more, late), 1);
    let (_others, late_held) = split_held(more, late);
    let late_held = late_held.expect("overfill");
    let before = owner.read(&peer, late, is_complete(&second), &counts);
    assert_eq!(before.state, Some(ApplicationState::Pending));
    assert!(!before.complete);
    assert_eq!(before.manager, 1);
    owner.engine.borrow_mut().process(&late_held);
    let unsettled = || {
        peer.private
            .state
            .lock()
            .unwrap()
            .ledger
            .unsettled_amount()
            .unwrap()
    };
    let reserved = unsettled();
    assert_eq!(reserved, Decimal::new(18002, 4));
    let declined = owner.read(&peer, late, is_complete(&second), &counts);
    assert_eq!(declined.state, Some(ApplicationState::Declined));
    assert_eq!(declined.declines, 1);
    assert_eq!(declined.manager, 1, "the overfill is not a strategy fill");
    assert_eq!(declined.filled, Decimal::ONE);
    assert_eq!(unsettled(), reserved);
    assert_eq!(
        owner
            .cache
            .borrow()
            .order(&peer.client_id)
            .unwrap()
            .commissions()[&Currency::USD()],
        fee,
        "the earlier fee stays"
    );
    let order = owner.cache.borrow().order(&peer.client_id).unwrap().clone();
    let ts = UnixNanos::from(order.ts_last().as_u64().saturating_add(1_000_000));
    let updated = nautilus_model::events::OrderUpdated::new(
        order.trader_id(),
        order.strategy_id(),
        order.instrument_id(),
        order.client_order_id(),
        Quantity::from("4.00"),
        nautilus_core::UUID4::new(),
        ts,
        ts,
        false,
        order.venue_order_id(),
        Some(peer.account_id),
        Some(Price::from("0.600000")),
        None,
        None,
        false,
    );
    owner
        .engine
        .borrow_mut()
        .process(&OrderEventAny::Updated(updated));
    assert_eq!(
        owner
            .cache
            .borrow()
            .order(&peer.client_id)
            .unwrap()
            .quantity(),
        Quantity::from("4.00"),
        "the update raises the old size before the same fill is applied"
    );
    if verify_cash_retry {
        assert_eq!(unsettled(), reserved);
        let _ = peer.recover().await;
        let events = peer.drain();
        assert_eq!(count_trade(&events, late), 1);
        let (_, retry) = split_held(events, late);
        owner
            .engine
            .borrow_mut()
            .process(&retry.expect("retry of the validated venue fill"));
    } else {
        owner.engine.borrow_mut().process(&late_held);
    }
    let positive = owner.read(&peer, late, is_complete(&second), &counts);
    assert_eq!(positive.state, Some(ApplicationState::Accepted));
    assert_eq!(positive.manager, 2, "exactly one additional strategy fill");
    assert_eq!(positive.positives, 2);
    assert_eq!(positive.filled, Decimal::from(3));
    let finish = peer.private.finish_retained(&mut peer.receiver);
    let post = owner.read(&peer, late, is_complete(&finish.outcome), &counts);
    assert!(post.complete && post.ready, "{finish:?}");
    assert_eq!(
        peer.private
            .state
            .lock()
            .unwrap()
            .ledger
            .unsettled_amount()
            .unwrap(),
        reserved
    );
    {
        let mut state = peer.private.state.lock().unwrap();
        state
            .ledger
            .install_total(
                Decimal::from(100),
                UnixNanos::from(BALANCE_VENUE_NANOS),
                UnixNanos::from(BALANCE_VENUE_NANOS),
                UnixNanos::from(BALANCE_VENUE_NANOS),
                &[peer.trade_id, late].into(),
            )
            .unwrap();
    }
    assert_eq!(
        peer.private
            .state
            .lock()
            .unwrap()
            .ledger
            .unsettled_amount()
            .unwrap(),
        Decimal::ZERO
    );
    drop(owner);
    let replay = peer.recover().await;
    assert_eq!(
        peer.private
            .state
            .lock()
            .unwrap()
            .ledger
            .unsettled_amount()
            .unwrap(),
        Decimal::ZERO
    );
    assert_eq!(
        count_trade(&peer.drain(), late),
        0,
        "no retry after the positive"
    );
    open_observed_replay(&mut peer, &replay);
    peer.shutdown().await;
}

/// A later reconciliation fill already covers the net. `reconcile_fill_report` then puts
/// T on the original order without an instrument positive. Design:45-46, Design:144, root 6.
fn snapshot_cover(owner: &Owner, peer: &ProofPeer, held: &OrderEventAny) -> Decimal {
    let OrderEventAny::Filled(fill) = held else {
        panic!("held event is the fill");
    };
    let snapshot_id = ClientOrderId::from("client-snapshot");
    let mut snapshot = OrderTestBuilder::new(OrderType::Market)
        .trader_id(fill.trader_id)
        .strategy_id(StrategyId::external())
        .instrument_id(peer.instrument_id)
        .client_order_id(snapshot_id)
        .side(OrderSide::Buy)
        .quantity(Quantity::from("1.00"))
        .tags(vec![ustr::Ustr::from(
            nautilus_execution::reconciliation::RECONCILIATION_ORDER_TAG,
        )])
        .build();
    snapshot
        .apply(OrderEventAny::Submitted(OrderSubmitted::new(
            snapshot.trader_id(),
            snapshot.strategy_id(),
            peer.instrument_id,
            snapshot_id,
            peer.account_id,
            nautilus_core::UUID4::new(),
            UnixNanos::from(1),
            UnixNanos::from(1),
        )))
        .unwrap();
    owner
        .cache
        .borrow_mut()
        .add_order(snapshot, None, None, false)
        .unwrap();
    let mut covering = fill.clone();
    covering.client_order_id = snapshot_id;
    covering.strategy_id = StrategyId::external();
    covering.trade_id = TradeId::from("fill-snapshot");
    covering.venue_order_id = "order-snapshot".into();
    covering.event_id = nautilus_core::UUID4::new();
    covering.ts_event = UnixNanos::from(fill.ts_event.as_u64().saturating_add(1_000_000_000));
    covering.ts_init = covering.ts_event;
    covering.reconciliation = true;
    covering.order_type = OrderType::Market;
    owner
        .engine
        .borrow_mut()
        .process(&OrderEventAny::Filled(covering));
    let covered_net: Decimal = owner
        .cache
        .borrow()
        .positions_open(None, Some(&peer.instrument_id), None, None, None)
        .into_iter()
        .map(|position| position.signed_qty)
        .sum();
    let report = nautilus_model::reports::FillReport::new(
        fill.account_id,
        fill.instrument_id,
        fill.venue_order_id,
        fill.trade_id,
        fill.order_side,
        fill.last_qty,
        fill.last_px,
        fill.commission.expect("adapter fill carries the fee"),
        fill.liquidity_side,
        Some(fill.client_order_id),
        None,
        fill.ts_event,
        fill.ts_init,
        None,
    );
    owner.engine.borrow_mut().reconcile_fill_report(&report);
    covered_net
}

/// Case 8. The cache receipt is exact, so the adapter's duplicate decline does not roll back.
/// A positive recorded before reservation emits no adapter copy.
/// Design:42, Design:45-46, Design:144, roots 1 and 6.
#[tokio::test]
async fn proof_case_08_exact_receipt_beats_duplicate_decline_three_readings() {
    positive_before_reservation_emits_nothing().await;
    snapshot_covered_copy_applies_once().await;
}

async fn snapshot_covered_copy_applies_once() {
    let mut peer = ProofPeer::open().await;
    let outcome = peer.recover().await;
    let events = peer.drain();
    let counts = Counts {
        adapter: count_trade(&events, peer.trade_id),
        ..Counts::new()
    };
    let owner = Owner::new(&peer, &counts, true);
    let (_others, held) = split_held(events, peer.trade_id);
    let held = held.expect("held T");
    let pre = owner.read(&peer, peer.trade_id, is_complete(&outcome), &counts);
    assert_eq!(pre.state, Some(ApplicationState::Pending));
    assert!(!pre.complete && !pre.ready);
    assert_eq!(pre.manager, 0);
    assert_eq!(pre.cache_trades, 0);
    let positives_before = pre.positives;
    let covered_net = snapshot_cover(&owner, &peer, &held);
    let covered = owner.read(&peer, peer.trade_id, is_complete(&outcome), &counts);
    assert_eq!(
        covered.state,
        Some(ApplicationState::Pending),
        "the copy is still held"
    );
    assert_eq!(covered.manager, 1, "the strategy sees the reconciled fill");
    assert_eq!(covered.cache_trades, 1);
    assert_eq!(
        covered.positives,
        positives_before + 1,
        "only the setup fill is an instrument positive; T adds none"
    );
    assert_eq!(
        covered.position, covered_net,
        "the covered net does not move"
    );
    assert!(!covered.complete && !covered.ready);
    owner.engine.borrow_mut().process(&held);
    let mid = owner.read(&peer, peer.trade_id, is_complete(&outcome), &counts);
    assert_eq!(mid.state, Some(ApplicationState::Accepted));
    assert_eq!(mid.proof, Some(ProofSource::CacheReceipt));
    assert_eq!(
        mid.manager, 1,
        "the duplicate is not a second strategy fill"
    );
    assert_eq!(mid.declines, 1);
    assert_eq!(mid.cache_trades, 1);
    assert_eq!(mid.filled, Decimal::ONE);
    {
        let OrderEventAny::Filled(delivered) = &held else {
            unreachable!()
        };
        let cache = owner.cache.borrow();
        let order = cache.order(&peer.client_id).unwrap();
        let receipt = order
            .events_ref()
            .iter()
            .find_map(|event| match event {
                OrderEventAny::Filled(fill) if fill.trade_id == peer.trade_id => Some(fill),
                _ => None,
            })
            .unwrap();
        assert_eq!(receipt.commission, delivered.commission);
        assert_eq!(receipt.ts_event, delivered.ts_event);
        assert_eq!(mid.position, covered_net);
    }
    let registry = piece6_registry(&peer);
    assert!(registry.lock().unwrap().hard_trade_fault().is_none());
    let finish = peer.private.finish_retained(&mut peer.receiver);
    let post = owner.read(&peer, peer.trade_id, is_complete(&finish.outcome), &counts);
    assert!(post.complete && post.ready, "{finish:?}");
    assert_eq!(post.manager, 1);
    drop(owner);
    let replay = peer.recover().await;
    assert_eq!(count_trade(&peer.drain(), peer.trade_id), 0);
    open_observed_replay(&mut peer, &replay);
    peer.shutdown().await;
}

/// Case 9. Reconnect hydration promotes the exact cache receipt. The held copy declines later.
/// Design:45-46, Design:57, Design:144, root 6.
#[tokio::test]
async fn proof_case_09_receipt_across_reconnect_three_readings() {
    let mut peer = ProofPeer::open().await;
    let outcome = peer.recover().await;
    let events = peer.drain();
    let counts = Counts {
        adapter: count_trade(&events, peer.trade_id),
        ..Counts::new()
    };
    let owner = Owner::new(&peer, &counts, true);
    let (_others, held) = split_held(events, peer.trade_id);
    let held = held.expect("held T");
    let pre = owner.read(&peer, peer.trade_id, is_complete(&outcome), &counts);
    assert_eq!(pre.state, Some(ApplicationState::Pending));
    assert_eq!(pre.manager, 0);
    snapshot_cover(&owner, &peer, &held);
    let covered = owner.read(&peer, peer.trade_id, is_complete(&outcome), &counts);
    assert_eq!(covered.state, Some(ApplicationState::Pending));
    assert_eq!(covered.manager, 1);
    assert_eq!(covered.cache_trades, 1);
    assert_eq!(
        covered.positives, 1,
        "the setup fill is the only instrument positive"
    );
    let positives = covered.positives;
    peer.ws.stop().await.unwrap();
    peer.ws.connect().await.unwrap();
    // Same hydration `restore_cache` runs after reconnect. Design:57, root 6.
    {
        let state = peer.private.state.lock().unwrap();
        let cache = owner.cache.borrow();
        state.observe_cached(&cache, peer.account_id);
    }
    let hydrated = owner.read(&peer, peer.trade_id, false, &counts);
    assert_eq!(hydrated.state, Some(ApplicationState::Accepted));
    assert_eq!(hydrated.proof, Some(ProofSource::CacheReceipt));
    assert_eq!(hydrated.manager, 1);
    assert_eq!(hydrated.positives, positives, "hydration emits nothing");
    let again = peer.recover().await;
    assert!(
        !is_complete(&again),
        "the replacement account keeps hydration closed: {again:?}"
    );
    assert_eq!(
        count_trade(&peer.drain(), peer.trade_id),
        0,
        "no fresh T emission"
    );
    let opened_pass = peer.private.finish_retained(&mut peer.receiver);
    let opened = owner.read(
        &peer,
        peer.trade_id,
        is_complete(&opened_pass.outcome),
        &counts,
    );
    assert_eq!(opened.positives, positives);
    assert!(
        opened.complete && opened.ready,
        "hydration plus coverage opens: {opened_pass:?}"
    );
    owner.engine.borrow_mut().process(&held);
    let after = owner.read(&peer, peer.trade_id, is_complete(&again), &counts);
    assert_eq!(after.state, Some(ApplicationState::Accepted));
    assert_eq!(after.proof, Some(ProofSource::CacheReceipt));
    assert_eq!(after.manager, 1);
    assert_eq!(after.filled, Decimal::ONE);
    assert_eq!(after.cache_trades, 1);
    assert!(after.ready, "the late decline keeps the grant");
    // The covering pass already settled, so a second finish has nothing to retire.
    let finish = peer.private.finish_retained(&mut peer.receiver);
    assert!(!is_complete(&finish.outcome), "{finish:?}");
    assert!(peer.private.ready.load(Ordering::Acquire));
    assert_eq!(after.manager, 1);
    drop(owner);
    peer.shutdown().await;
}

/// Case 11. B is applied once. B's duplicate and an off-strategy decline leave A alone.
/// Design:45-46, Design:144, root 6.
#[tokio::test]
async fn proof_case_11_unrelated_decline_three_readings() {
    let mut peer = ProofPeer::open().await;
    let outcome = peer.recover().await;
    let events = peer.drain();
    let counts = Counts {
        adapter: count_trade(&events, peer.trade_id),
        ..Counts::new()
    };
    let owner = Owner::new(&peer, &counts, true);
    let (_others, held) = split_held(events, peer.trade_id);
    let held = held.expect("held A");
    let pre = owner.read(&peer, peer.trade_id, is_complete(&outcome), &counts);
    assert_eq!(pre.state, Some(ApplicationState::Pending));
    assert_eq!(pre.manager, 0);
    let OrderEventAny::Filled(fill) = &held else {
        panic!("held event is the fill");
    };
    // B/U is applied once on the same strategy before any duplicate. Design:45-46, root 6.
    let client_b = ClientOrderId::from("client-b");
    install_sibling(&owner, &peer, client_b, "order-b", "1.00");
    let mut first_u = fill.clone();
    first_u.client_order_id = client_b;
    first_u.trade_id = TradeId::from("fill-u");
    first_u.venue_order_id = "order-b".into();
    first_u.event_id = nautilus_core::UUID4::new();
    owner
        .engine
        .borrow_mut()
        .process(&OrderEventAny::Filled(first_u.clone()));
    let applied_b = owner.read(&peer, peer.trade_id, is_complete(&outcome), &counts);
    assert_eq!(
        applied_b.state,
        Some(ApplicationState::Pending),
        "A stays pending"
    );
    assert_eq!(applied_b.manager, 1, "B/U is one strategy fill");
    assert_eq!(applied_b.cache_trades, 0, "A has no receipt yet");
    let mut duplicate_u = first_u.clone();
    duplicate_u.event_id = nautilus_core::UUID4::new();
    owner
        .engine
        .borrow_mut()
        .process(&OrderEventAny::Filled(duplicate_u));
    let after_duplicate = owner.read(&peer, peer.trade_id, is_complete(&outcome), &counts);
    assert_eq!(
        after_duplicate.manager, 1,
        "B's duplicate is not a second fill"
    );
    assert_eq!(after_duplicate.state, Some(ApplicationState::Pending));
    assert!(!after_duplicate.ready);
    let mut foreign = fill.clone();
    foreign.client_order_id = ClientOrderId::from("client-foreign");
    foreign.trade_id = TradeId::from("fill-foreign");
    foreign.strategy_id = StrategyId::from("OTHER-001");
    foreign.account_id = AccountId::from("KALSHI-OTHER");
    foreign.event_id = nautilus_core::UUID4::new();
    owner
        .engine
        .borrow_mut()
        .process(&OrderEventAny::Filled(foreign));
    let after_foreign = owner.read(&peer, peer.trade_id, is_complete(&outcome), &counts);
    assert_eq!(after_foreign.state, Some(ApplicationState::Pending));
    assert_eq!(after_foreign.manager, 1);
    assert!(!after_foreign.ready);
    owner.engine.borrow_mut().process(&held);
    let mid = owner.read(&peer, peer.trade_id, is_complete(&outcome), &counts);
    assert_eq!(mid.state, Some(ApplicationState::Accepted));
    assert_eq!(mid.manager, 2, "only A/T adds A's strategy fill");
    let mut after_open = first_u.clone();
    after_open.event_id = nautilus_core::UUID4::new();
    owner
        .engine
        .borrow_mut()
        .process(&OrderEventAny::Filled(after_open));
    let still = owner.read(&peer, peer.trade_id, is_complete(&outcome), &counts);
    assert_eq!(still.manager, 2);
    assert_eq!(still.state, Some(ApplicationState::Accepted));
    let finish = peer.private.finish_retained(&mut peer.receiver);
    let post = owner.read(&peer, peer.trade_id, is_complete(&finish.outcome), &counts);
    // B's publication arrived after this collection.
    // The retained pass still needs venue evidence for B.
    assert_eq!(post.state, Some(ApplicationState::Accepted));

    assert_eq!(
        post.manager, 2,
        "the extra B fill is not another A delivery"
    );
    {
        let state = peer.private.state.lock().expect("private state");
        let registry = state.registry.lock().expect("fill registry");
        let u = TradeId::from("fill-u");
        assert_eq!(
            registry.state(client_b, u),
            Some(ApplicationState::Accepted)
        );
    }
    assert_eq!(finish.continuation, PassContinuation::NeedsVenue);
    assert!(
        !post.complete && !post.ready,
        "a missing Accepted projection keeps the grant closed: {finish:?}"
    );
    drop(owner);
    peer.shutdown().await;
}

/// Case 12. All six release orders of 3, 3 and 4, then one response whose
/// execution times run opposite the trade ids. Design:106, Design:144, roots 1 and 2.
#[tokio::test]
async fn proof_case_12_distinct_partials_three_readings() {
    let fills = [
        ("fill-a", 3_i64, "2026-10-17T03:31:30Z"),
        ("fill-b", 3_i64, "2026-10-17T03:31:40Z"),
        ("fill-c", 4_i64, "2026-10-17T03:31:50Z"),
    ];
    let perms = [
        [0, 1, 2],
        [0, 2, 1],
        [1, 0, 2],
        [1, 2, 0],
        [2, 0, 1],
        [2, 1, 0],
    ];
    for perm in perms {
        release_permutation(&fills, perm).await;
    }
    opposite_execution_time_completes_without_another_read().await;
    b_fill_between_a_releases().await;
}

/// Case 13. Stop, apply the held fill, and read Accepted before reconnect.
/// The other ordering parks the new worker and opens only after release.
/// Design:102, Design:144, root 8.
#[tokio::test]
async fn proof_case_13_accepted_final_drain_three_readings() {
    accepted_drain_while_stopped().await;
    accepted_drain_on_the_new_worker().await;
}

async fn accepted_drain_while_stopped() {
    let mut peer = ProofPeer::open().await;
    let outcome = peer.recover().await;
    let events = peer.drain();
    let counts = Counts {
        adapter: count_trade(&events, peer.trade_id),
        ..Counts::new()
    };
    let owner = Owner::new(&peer, &counts, true);
    let (_others, held) = split_held(events, peer.trade_id);
    let held = held.expect("held T");
    let pre = owner.read(&peer, peer.trade_id, is_complete(&outcome), &counts);
    assert_eq!(pre.state, Some(ApplicationState::Pending));
    assert_eq!(pre.manager, 0);
    assert!(!pre.complete && !pre.ready);
    peer.ws.stop().await.unwrap();
    owner.engine.borrow_mut().process(&held);
    let stopped = owner.read(&peer, peer.trade_id, false, &counts);
    assert_eq!(
        stopped.state,
        Some(ApplicationState::Accepted),
        "accepted before reconnect"
    );
    assert_eq!(stopped.manager, 1);
    assert_eq!(stopped.cache_trades, 1);
    assert!(
        !peer.private.ready.load(Ordering::Acquire),
        "no grant while stopped"
    );
    peer.ws.connect().await.unwrap();
    let again = peer.recover().await;
    assert_eq!(
        count_trade(&peer.drain(), peer.trade_id),
        0,
        "reconnect does not resend T"
    );
    let post = owner.read(&peer, peer.trade_id, is_complete(&again), &counts);
    assert_eq!(post.manager, 1);
    assert_eq!(post.state, Some(ApplicationState::Accepted));
    drop(owner);
    peer.shutdown().await;
}

/// Case 14. A purged order declines while stopped, and again on the new watch.
/// Design:108, Design:144, roots 2 and 8.
#[tokio::test]
async fn proof_case_14_declined_final_drain_three_readings() {
    declined_while_stopped().await;
    declined_on_the_new_watch().await;
}

async fn declined_while_stopped() {
    let mut peer = ProofPeer::open().await;
    let outcome = peer.recover().await;
    let events = peer.drain();
    let counts = Counts {
        adapter: count_trade(&events, peer.trade_id),
        ..Counts::new()
    };
    let owner = Owner::new(&peer, &counts, false);
    let (_others, held) = split_held(events, peer.trade_id);
    let held = held.expect("held T");
    let pre = owner.read(&peer, peer.trade_id, is_complete(&outcome), &counts);
    assert_eq!(pre.state, Some(ApplicationState::Pending));
    assert_eq!(pre.manager, 0);
    let lookback = pre.lookback;
    peer.ws.stop().await.unwrap();
    owner.engine.borrow_mut().process(&held);
    let stopped = owner.read(&peer, peer.trade_id, false, &counts);
    assert_eq!(stopped.state, Some(ApplicationState::Declined));
    assert_eq!(stopped.manager, 0);
    assert_eq!(stopped.positives, 0);
    assert_eq!(stopped.lookback, lookback, "the lower bound stays pinned");
    assert!(!peer.private.ready.load(Ordering::Acquire));
    peer.ws.connect().await.unwrap();
    let again = peer.recover().await;
    let retry = peer.drain();
    assert_eq!(
        count_trade(&retry, peer.trade_id),
        1,
        "a fresh row sends one new attempt"
    );
    let (_others, retry_held) = split_held(retry, peer.trade_id);
    let retry_held = retry_held.expect("retry");
    owner.engine.borrow_mut().process(&retry_held);
    let after = owner.read(&peer, peer.trade_id, is_complete(&again), &counts);
    assert_eq!(after.state, Some(ApplicationState::Declined));
    assert_eq!(after.manager, 0);
    let closed = peer.private.finish_retained(&mut peer.receiver);
    assert!(!is_complete(&closed.outcome));
    assert!(!peer.private.ready.load(Ordering::Acquire));
    drop(owner);
    peer.shutdown().await;
}

fn raise_cached(owner: &Owner, peer: &ProofPeer, qty: &str) {
    let order = owner.cache.borrow().order(&peer.client_id).unwrap().clone();
    let ts = UnixNanos::from(order.ts_last().as_u64().saturating_add(1_000_000));
    let updated = nautilus_model::events::OrderUpdated::new(
        order.trader_id(),
        order.strategy_id(),
        order.instrument_id(),
        order.client_order_id(),
        Quantity::from(qty),
        nautilus_core::UUID4::new(),
        ts,
        ts,
        false,
        order.venue_order_id(),
        Some(peer.account_id),
        Some(Price::from("0.600000")),
        None,
        None,
        false,
    );
    owner
        .engine
        .borrow_mut()
        .process(&OrderEventAny::Updated(updated));
}

fn install_sibling(
    owner: &Owner,
    peer: &ProofPeer,
    client_id: ClientOrderId,
    venue: &str,
    qty: &str,
) {
    let mut order = OrderTestBuilder::new(OrderType::Limit)
        .trader_id(peer.private.emitter.trader_id())
        .strategy_id(peer.strategy_id)
        .instrument_id(peer.instrument_id)
        .client_order_id(client_id)
        .side(OrderSide::Buy)
        .quantity(Quantity::from(qty))
        .price(Price::from("0.600000"))
        .build();
    order
        .apply(OrderEventAny::Submitted(OrderSubmitted::new(
            order.trader_id(),
            order.strategy_id(),
            peer.instrument_id,
            client_id,
            peer.account_id,
            nautilus_core::UUID4::new(),
            UnixNanos::from(1),
            UnixNanos::from(1),
        )))
        .unwrap();
    order
        .apply(OrderEventAny::Accepted(OrderAccepted::new(
            order.trader_id(),
            order.strategy_id(),
            peer.instrument_id,
            client_id,
            venue.into(),
            peer.account_id,
            nautilus_core::UUID4::new(),
            UnixNanos::from(2),
            UnixNanos::from(2),
            false,
        )))
        .unwrap();
    owner
        .cache
        .borrow_mut()
        .add_order(order, None, None, false)
        .unwrap();
}

fn restore_sibling(peer: &ProofPeer, client: &str, venue: &str, qty: &str) -> ClientOrderId {
    let client_id = ClientOrderId::from(client);
    let mut order = OrderTestBuilder::new(OrderType::Limit)
        .trader_id(peer.private.emitter.trader_id())
        .strategy_id(peer.strategy_id)
        .instrument_id(peer.instrument_id)
        .client_order_id(client_id)
        .side(OrderSide::Buy)
        .quantity(Quantity::from(qty))
        .price(Price::from("0.600000"))
        .build();
    order
        .apply(OrderEventAny::Submitted(OrderSubmitted::new(
            order.trader_id(),
            order.strategy_id(),
            peer.instrument_id,
            client_id,
            peer.account_id,
            nautilus_core::UUID4::new(),
            UnixNanos::from(1),
            UnixNanos::from(1),
        )))
        .unwrap();
    order
        .apply(OrderEventAny::Accepted(OrderAccepted::new(
            order.trader_id(),
            order.strategy_id(),
            peer.instrument_id,
            client_id,
            venue.into(),
            peer.account_id,
            nautilus_core::UUID4::new(),
            UnixNanos::from(2),
            UnixNanos::from(2),
            false,
        )))
        .unwrap();
    peer.private.state.lock().unwrap().restore(order);
    client_id
}

/// B's fill is in the REST snapshot. A's named fill is not, so A sends nothing.
/// Design:55, Design:144, root 3.
async fn b_covered_while_a_is_missing() {
    let mut peer = ProofPeer::open().await;
    let template = peer.books.lock().unwrap().fills["fills"][0].clone();
    peer.set_fill("0.00", "2.00", "0.00");
    let client_b = restore_sibling(&peer, "client-b", "order-b", "1.00");
    {
        let mut books = peer.books.lock().unwrap();
        let mut row = books.orders["orders"][0].clone();
        row["client_order_id"] = "client-b".into();
        row["order_id"] = "order-b".into();
        row["fill_count_fp"] = "1.00".into();
        row["remaining_count_fp"] = "0.00".into();
        row["initial_count_fp"] = "1.00".into();
        books.orders["orders"].as_array_mut().unwrap().push(row);
        let mut fill = template;
        fill["fill_id"] = "fill-b".into();
        fill["trade_id"] = "fill-b".into();
        fill["order_id"] = "order-b".into();
        fill["count_fp"] = "1.00".into();
        books.fills["fills"].as_array_mut().unwrap().push(fill);
        books.positions["market_positions"][0]["position_fp"] = "1.00".into();
    }
    peer.notice_trade(TRADE, 1_760_672_490);
    peer.queue_legacy_notice(TRADE, 1_760_672_491);
    let outcome = peer.recover().await;
    let events = peer.drain();
    let tb = TradeId::from("fill-b");
    assert_eq!(
        count_trade(&events, peer.trade_id),
        0,
        "uncovered TA sends nothing"
    );
    assert_eq!(count_trade(&events, tb), 1, "REST covers TB");
    assert!(
        !is_complete(&outcome),
        "A's notice keeps the pass closed: {outcome:?}"
    );
    assert!(!peer.private.ready.load(Ordering::Acquire));
    assert_eq!(
        peer.registry_state(peer.trade_id),
        None,
        "A has no final key"
    );
    assert_eq!(
        peer.notice_order(TRADE)
            .as_ref()
            .map(|id| id.as_str().to_owned()),
        Some(VENUE_ORDER.to_owned()),
        "the legacy replay keeps A's named venue id"
    );
    let b_state = {
        let state = peer.private.state.lock().unwrap();
        let registry = state.registry.lock().unwrap();
        registry.state(client_b, tb)
    };
    assert_eq!(
        b_state,
        Some(ApplicationState::Pending),
        "TB is the covered send"
    );
    let counts = Counts::new();
    let owner = Owner::new(&peer, &counts, true);
    let pre = owner.read(&peer, peer.trade_id, is_complete(&outcome), &counts);
    assert_eq!(pre.manager, 0);
    assert_eq!(pre.cache_trades, 0);
    assert!(!pre.complete && !pre.ready);
    drop(owner);
    peer.shutdown().await;
}

/// OrderUpdated lands before the overfill is processed, so there is no decline.
/// Design:108, Design:144, root 2.
async fn later_positive_before_decline() {
    let mut peer = ProofPeer::open_book("4.00", "1.00", "3.00").await;
    peer.resize_cached("2.00");
    let outcome = peer.recover().await;
    let events = peer.drain();
    let counts = Counts {
        adapter: count_trade(&events, peer.trade_id),
        ..Counts::new()
    };
    let owner = Owner::new(&peer, &counts, true);
    let (_others, held) = split_held(events, peer.trade_id);
    owner
        .engine
        .borrow_mut()
        .process(&held.expect("first fill"));
    let first = owner.read(&peer, peer.trade_id, is_complete(&outcome), &counts);
    assert_eq!(first.manager, 1);
    assert_eq!(first.filled, Decimal::ONE);
    peer.push_fill("fill-late", "2.00", "2026-10-17T03:31:40Z");
    {
        let mut books = peer.books.lock().unwrap();
        books.orders["orders"][0]["fill_count_fp"] = "3.00".into();
        books.orders["orders"][0]["remaining_count_fp"] = "1.00".into();
        books.positions["market_positions"][0]["position_fp"] = "3.00".into();
    }
    let second = peer.recover().await;
    let more = peer.drain();
    let late = TradeId::from("fill-late");
    assert_eq!(count_trade(&more, late), 1);
    let (_others, late_held) = split_held(more, late);
    let late_held = late_held.expect("late fill");
    let before = owner.read(&peer, late, is_complete(&second), &counts);
    assert_eq!(before.state, Some(ApplicationState::Pending));
    assert_eq!(before.manager, 1);
    assert!(!before.complete);
    raise_cached(&owner, &peer, "4.00");
    owner.engine.borrow_mut().process(&late_held);
    let positive = owner.read(&peer, late, is_complete(&second), &counts);
    assert_eq!(positive.state, Some(ApplicationState::Accepted));
    assert_eq!(positive.declines, 0, "the update removes the overfill");
    assert_eq!(positive.manager, 2);
    assert_eq!(positive.filled, Decimal::from(3));
    let finish = peer.private.finish_retained(&mut peer.receiver);
    let post = owner.read(&peer, late, is_complete(&finish.outcome), &counts);
    assert!(post.complete && post.ready, "{finish:?}");
    drop(owner);
    let replay = peer.recover().await;
    assert_eq!(count_trade(&peer.drain(), late), 0);
    open_observed_replay(&mut peer, &replay);
    peer.shutdown().await;
}

/// The decline is rolled back, a fresh attempt is already queued, then the update accepts it.
/// Design:108, Design:144, root 2.
async fn later_positive_after_retry_enqueued() {
    let mut peer = ProofPeer::open_book("4.00", "1.00", "3.00").await;
    peer.resize_cached("2.00");
    let _first = peer.recover().await;
    let events = peer.drain();
    let counts = Counts {
        adapter: count_trade(&events, peer.trade_id),
        ..Counts::new()
    };
    let owner = Owner::new(&peer, &counts, true);
    let (_others, held) = split_held(events, peer.trade_id);
    owner
        .engine
        .borrow_mut()
        .process(&held.expect("first fill"));
    peer.push_fill("fill-late", "2.00", "2026-10-17T03:31:40Z");
    {
        let mut books = peer.books.lock().unwrap();
        books.orders["orders"][0]["fill_count_fp"] = "3.00".into();
        books.orders["orders"][0]["remaining_count_fp"] = "1.00".into();
        books.positions["market_positions"][0]["position_fp"] = "3.00".into();
    }
    let second = peer.recover().await;
    let more = peer.drain();
    let late = TradeId::from("fill-late");
    let (_others, late_held) = split_held(more, late);
    let late_held = late_held.expect("overfill");
    let pending = owner.read(&peer, late, is_complete(&second), &counts);
    let first_attempt = pending.attempt.expect("first late attempt");
    owner.engine.borrow_mut().process(&late_held);
    let declined = owner.read(&peer, late, is_complete(&second), &counts);
    assert_eq!(declined.state, Some(ApplicationState::Declined));
    assert_eq!(declined.manager, 1);
    assert_eq!(declined.filled, Decimal::ONE);
    let retry_pass = peer.recover().await;
    let retry_events = peer.drain();
    assert_eq!(
        count_trade(&retry_events, late),
        1,
        "one retry is already queued"
    );
    let (_others, retry_held) = split_held(retry_events, late);
    let retry_held = retry_held.expect("retry");
    let retry_id = match &retry_held {
        OrderEventAny::Filled(fill) => fill.event_id,
        _ => panic!("retry is a fill"),
    };
    assert_ne!(retry_id, first_attempt, "the retry has a new event id");
    let queued = owner.read(&peer, late, is_complete(&retry_pass), &counts);
    assert_eq!(queued.state, Some(ApplicationState::Pending));
    assert!(!queued.complete);
    assert_eq!(queued.manager, 1);
    raise_cached(&owner, &peer, "4.00");
    owner.engine.borrow_mut().process(&retry_held);
    let positive = owner.read(&peer, late, is_complete(&retry_pass), &counts);
    assert_eq!(positive.state, Some(ApplicationState::Accepted));
    assert_eq!(
        positive.manager, 2,
        "the queued retry is the one additional fill"
    );
    assert_eq!(positive.filled, Decimal::from(3));
    owner.engine.borrow_mut().process(&retry_held);
    let duplicate = owner.read(&peer, late, is_complete(&retry_pass), &counts);
    assert_eq!(duplicate.state, Some(ApplicationState::Accepted));
    assert_eq!(
        duplicate.manager, 2,
        "the later duplicate decline adds no fill"
    );
    assert!(duplicate.declines >= 1);
    let finish = peer.private.finish_retained(&mut peer.receiver);
    let post = owner.read(&peer, late, is_complete(&finish.outcome), &counts);
    assert!(post.complete && post.ready, "{finish:?}");
    drop(owner);
    let replay = peer.recover().await;
    assert_eq!(count_trade(&peer.drain(), late), 0);
    open_observed_replay(&mut peer, &replay);
    peer.shutdown().await;
}

/// A strategy positive is already on the key, so the worker sends no copy.
/// Design:42, Design:144, root 1.
async fn positive_before_reservation_emits_nothing() {
    let mut peer = ProofPeer::open().await;
    let counts = Counts::new();
    let owner = Owner::new(&peer, &counts, true);
    let order = owner.cache.borrow().order(&peer.client_id).unwrap().clone();
    let ts = piece6_ns("2026-10-17T03:31:30Z");
    let fee = piece6_money("0.0001");
    let fill = nautilus_model::events::OrderFilled::new(
        order.trader_id(),
        order.strategy_id(),
        order.instrument_id(),
        order.client_order_id(),
        order.venue_order_id().expect("venue id"),
        peer.account_id,
        peer.trade_id,
        order.order_side(),
        order.order_type(),
        Quantity::from("1.00"),
        Price::from("0.600000"),
        Currency::USD(),
        nautilus_model::enums::LiquiditySide::Taker,
        nautilus_core::UUID4::new(),
        ts,
        ts,
        false,
        None,
        Some(fee),
        None,
    );
    owner
        .engine
        .borrow_mut()
        .process(&OrderEventAny::Filled(fill));
    let pre = owner.read(&peer, peer.trade_id, false, &counts);
    assert_eq!(pre.state, Some(ApplicationState::Accepted));
    assert_eq!(pre.manager, 1);
    assert_eq!(pre.proof, Some(ProofSource::Publication));
    let outcome = peer.recover().await;
    let events = peer.drain();
    assert_eq!(
        count_trade(&events, peer.trade_id),
        0,
        "a positive before reservation emits no adapter copy"
    );
    let post = owner.read(&peer, peer.trade_id, is_complete(&outcome), &counts);
    assert_eq!(post.manager, 1);
    assert_eq!(post.state, Some(ApplicationState::Accepted));
    assert_eq!(post.adapter_fills, 0);
    assert_eq!(post.proof, Some(ProofSource::Publication));
    assert_eq!(post.accepted, vec![peer.trade_id]);
    assert_eq!(post.positives, 1);
    assert_eq!(post.declines, 0);
    assert_eq!(post.cache_trades, 1);
    assert_eq!(post.filled, Decimal::ONE);
    assert_eq!(post.position, Decimal::ONE);
    let receipt = piece6_cache(
        &owner.cache,
        &peer.client_id,
        peer.trade_id,
        &peer.instrument_id,
    );
    assert_eq!(receipt.fee, fee.as_decimal());
    assert_eq!(receipt.ts_event, Some(ts));
    assert!(
        piece6_registry(&peer)
            .lock()
            .expect("registry")
            .hard_trade_fault()
            .is_none()
    );
    drop(owner);
    peer.shutdown().await;
}

async fn release_permutation(fills: &[(&str, i64, &str); 3], order: [usize; 3]) {
    let mut peer = ProofPeer::open_book("10.00", "0.00", "10.00").await;
    peer.set_fill("0.00", "10.00", "0.00");
    let counts = Counts::new();
    let owner = Owner::new(&peer, &counts, true);
    let mut cumulative = 0_i64;
    let mut seen = Vec::new();
    for (index, step) in order.iter().enumerate() {
        let (trade, qty, created) = fills[*step];
        cumulative += qty;
        peer.push_fill(trade, &format!("{qty}.00"), created);
        {
            let mut books = peer.books.lock().unwrap();
            books.orders["orders"][0]["fill_count_fp"] = format!("{cumulative}.00").into();
            books.orders["orders"][0]["remaining_count_fp"] =
                format!("{}.00", 10 - cumulative).into();
            books.positions["market_positions"][0]["position_fp"] =
                format!("{cumulative}.00").into();
        }
        let outcome = peer.recover().await;
        let events = peer.drain();
        let id = TradeId::from(trade);
        assert_eq!(count_trade(&events, id), 1, "{trade} perm {order:?}");
        for earlier in &seen {
            assert_eq!(
                count_trade(&events, TradeId::from(*earlier)),
                0,
                "{earlier} resent in {order:?}"
            );
        }
        let (_others, held) = split_held(events, id);
        let held = held.expect(trade);
        let pre = owner.read(&peer, id, is_complete(&outcome), &counts);
        assert_eq!(
            pre.state,
            Some(ApplicationState::Pending),
            "{trade} {order:?}"
        );
        assert!(!pre.complete && !pre.ready, "{trade} {order:?}");
        assert_eq!(pre.manager, index as u64, "{trade} {order:?}");
        assert_eq!(
            pre.filled,
            Decimal::from(cumulative - qty),
            "{trade} {order:?}"
        );
        owner.engine.borrow_mut().process(&held);
        let mid = owner.read(&peer, id, is_complete(&outcome), &counts);
        assert_eq!(
            mid.state,
            Some(ApplicationState::Accepted),
            "{trade} {order:?}"
        );
        assert_eq!(mid.manager, index as u64 + 1, "{trade} {order:?}");
        assert_eq!(mid.filled, Decimal::from(cumulative), "{trade} {order:?}");
        seen.push(trade);
    }
    let finish = peer.private.finish_retained(&mut peer.receiver);
    let end = owner.read(
        &peer,
        TradeId::from(seen[2]),
        is_complete(&finish.outcome),
        &counts,
    );
    assert!(end.complete && end.ready, "{order:?} {finish:?}");
    assert_eq!(end.manager, 3, "{order:?}");
    assert_eq!(end.cache_trades, 3, "{order:?}");
    assert_eq!(end.filled, Decimal::from(10), "{order:?}");
    drop(owner);
    let replay = peer.recover().await;
    let replay_events = peer.drain();
    for (trade, _, _) in fills {
        assert_eq!(
            count_trade(&replay_events, TradeId::from(*trade)),
            0,
            "{trade} {order:?}"
        );
    }
    open_observed_replay(&mut peer, &replay);
    peer.shutdown().await;
}

/// One REST response holds every partial. Trade ids sort opposite execution time.
/// The original pass completes without another HTTP read. Design:108, Design:144, root 2.
async fn opposite_execution_time_completes_without_another_read() {
    let mut peer = ProofPeer::open_book("10.00", "0.00", "10.00").await;
    peer.set_fill("0.00", "10.00", "0.00");
    peer.push_fill("fill-c", "4.00", "2026-10-17T03:31:30Z");
    peer.push_fill("fill-b", "3.00", "2026-10-17T03:31:40Z");
    peer.push_fill("fill-a", "3.00", "2026-10-17T03:31:50Z");
    {
        let mut books = peer.books.lock().unwrap();
        books.orders["orders"][0]["fill_count_fp"] = "10.00".into();
        books.orders["orders"][0]["remaining_count_fp"] = "0.00".into();
        books.positions["market_positions"][0]["position_fp"] = "10.00".into();
    }
    let outcome = peer.recover().await;
    let events = peer.drain();
    for trade in ["fill-a", "fill-b", "fill-c"] {
        assert_eq!(count_trade(&events, TradeId::from(trade)), 1, "{trade}");
    }
    assert!(
        !is_complete(&outcome),
        "holding the response keeps P closed: {outcome:?}"
    );
    let counts = Counts::new();
    let owner = Owner::new(&peer, &counts, true);
    let mut held_events = Vec::new();
    for event in events {
        if let nautilus_common::messages::ExecutionEvent::Order(order_event) = event {
            if let OrderEventAny::Filled(_) = &order_event {
                held_events.push(order_event);
            }
        }
    }
    let mut manager = 0_u64;
    for trade in ["fill-c", "fill-b", "fill-a"] {
        let id = TradeId::from(trade);
        let pre = owner.read(&peer, id, false, &counts);
        assert_eq!(pre.state, Some(ApplicationState::Pending), "{trade}");
        assert_eq!(pre.manager, manager, "{trade}");
        let held = held_events
            .iter()
            .find(|event| matches!(event, OrderEventAny::Filled(fill) if fill.trade_id == id))
            .unwrap_or_else(|| panic!("{trade}"));
        owner.engine.borrow_mut().process(held);
        manager += 1;
        let mid = owner.read(&peer, id, false, &counts);
        assert_eq!(mid.state, Some(ApplicationState::Accepted), "{trade}");
        assert_eq!(mid.manager, manager, "{trade}");
    }
    let finish = peer.private.finish_retained(&mut peer.receiver);
    let end = owner.read(
        &peer,
        TradeId::from("fill-a"),
        is_complete(&finish.outcome),
        &counts,
    );
    assert!(
        end.complete && end.ready,
        "P completes while the next read is unsent: {finish:?}"
    );
    assert_eq!(end.manager, 3);
    assert_eq!(end.filled, Decimal::from(10));
    assert_eq!(end.cache_trades, 3);
    drop(owner);
    peer.shutdown().await;
}

/// B's own one-lot fill is released between A's partials. Design:106, Design:144, root 2.
async fn b_fill_between_a_releases() {
    let mut peer = ProofPeer::open_book("10.00", "3.00", "7.00").await;
    let counts = Counts::new();
    let owner = Owner::new(&peer, &counts, true);
    let outcome = peer.recover().await;
    let events = peer.drain();
    assert_eq!(count_trade(&events, peer.trade_id), 1);
    let (_others, held) = split_held(events, peer.trade_id);
    owner.engine.borrow_mut().process(&held.expect("fill-a"));
    let first = owner.read(&peer, peer.trade_id, is_complete(&outcome), &counts);
    assert_eq!(first.manager, 1);
    assert_eq!(first.filled, Decimal::from(3));

    let client_b = restore_sibling(&peer, "client-b", "order-b", "1.00");
    install_sibling(&owner, &peer, client_b, "order-b", "1.00");
    {
        let mut books = peer.books.lock().unwrap();
        let mut row = books.orders["orders"][0].clone();
        row["client_order_id"] = "client-b".into();
        row["order_id"] = "order-b".into();
        row["fill_count_fp"] = "1.00".into();
        row["remaining_count_fp"] = "0.00".into();
        row["initial_count_fp"] = "1.00".into();
        books.orders["orders"].as_array_mut().unwrap().push(row);
        let mut fill = books.fills["fills"][0].clone();
        fill["fill_id"] = "fill-u".into();
        fill["trade_id"] = "fill-u".into();
        fill["order_id"] = "order-b".into();
        fill["count_fp"] = "1.00".into();
        fill["created_time"] = "2026-10-17T03:31:35Z".into();
        books.fills["fills"].as_array_mut().unwrap().push(fill);
        books.positions["market_positions"][0]["position_fp"] = "4.00".into();
    }
    let covered_b = peer.recover().await;
    let b_events = peer.drain();
    let fill_u = TradeId::from("fill-u");
    assert_eq!(count_trade(&b_events, peer.trade_id), 0, "A is not resent");
    assert_eq!(
        count_trade(&b_events, fill_u),
        1,
        "B/U is the fill between A's releases"
    );
    let (_others, u_held) = split_held(b_events, fill_u);
    let before_u = owner.read(&peer, fill_u, is_complete(&covered_b), &counts);
    assert_eq!(before_u.manager, 1);
    assert!(!before_u.complete);
    owner.engine.borrow_mut().process(&u_held.expect("fill-u"));
    let after_u = owner.read(&peer, fill_u, is_complete(&covered_b), &counts);
    assert_eq!(after_u.manager, 2);

    let rest = [
        (
            "fill-b",
            "3.00",
            "6.00",
            "4.00",
            "7.00",
            "2026-10-17T03:31:40Z",
        ),
        (
            "fill-c",
            "4.00",
            "10.00",
            "0.00",
            "11.00",
            "2026-10-17T03:31:50Z",
        ),
    ];
    let mut manager = 2_u64;
    for (trade, qty, filled, remaining, position, created) in rest {
        peer.push_fill(trade, qty, created);
        {
            let mut books = peer.books.lock().unwrap();
            books.orders["orders"][0]["fill_count_fp"] = filled.into();
            books.orders["orders"][0]["remaining_count_fp"] = remaining.into();
            books.positions["market_positions"][0]["position_fp"] = position.into();
        }
        let step = peer.recover().await;
        let step_events = peer.drain();
        let id = TradeId::from(trade);
        assert_eq!(count_trade(&step_events, id), 1, "{trade}");
        assert_eq!(count_trade(&step_events, fill_u), 0, "{trade}");
        let (_others, step_held) = split_held(step_events, id);
        let pre = owner.read(&peer, id, is_complete(&step), &counts);
        assert_eq!(pre.manager, manager, "{trade}");
        assert!(!pre.complete, "{trade}");
        owner.engine.borrow_mut().process(&step_held.expect(trade));
        manager += 1;
        let mid = owner.read(&peer, id, is_complete(&step), &counts);
        assert_eq!(mid.state, Some(ApplicationState::Accepted), "{trade}");
        assert_eq!(mid.manager, manager, "{trade}");
    }
    let finish = peer.private.finish_retained(&mut peer.receiver);
    let end = owner.read(
        &peer,
        TradeId::from("fill-c"),
        is_complete(&finish.outcome),
        &counts,
    );
    assert!(end.complete && end.ready, "{finish:?}");
    assert_eq!(end.manager, 4, "three A fills plus B's one");
    assert_eq!(end.filled, Decimal::from(10));
    assert_eq!(end.cache_trades, 3);
    let b_filled = owner.cache.borrow().order(&client_b).unwrap().filled_qty();
    assert_eq!(b_filled, Quantity::from("1.00"));
    drop(owner);
    let replay = peer.recover().await;
    let replay_events = peer.drain();
    assert_eq!(count_trade(&replay_events, TradeId::from("fill-a")), 0);
    assert_eq!(count_trade(&replay_events, TradeId::from("fill-b")), 0);
    assert_eq!(count_trade(&replay_events, TradeId::from("fill-c")), 0);
    assert_eq!(count_trade(&replay_events, fill_u), 0);
    open_observed_replay(&mut peer, &replay);
    peer.shutdown().await;
}

/// Bootstrap keeps the original fill held. The new worker opens only after release.
/// Design:102, Design:144, root 8.
async fn accepted_drain_on_the_new_worker() {
    let mut peer = ProofPeer::open().await;
    let outcome = peer.recover().await;
    let events = peer.drain();
    let counts = Counts {
        adapter: count_trade(&events, peer.trade_id),
        ..Counts::new()
    };
    let owner = Owner::new(&peer, &counts, true);
    let (_others, held) = split_held(events, peer.trade_id);
    let held = held.expect("held T");
    let pre = owner.read(&peer, peer.trade_id, is_complete(&outcome), &counts);
    assert_eq!(pre.state, Some(ApplicationState::Pending));
    assert_eq!(pre.manager, 0);
    assert!(!pre.complete && !pre.ready);
    peer.ws.stop().await.unwrap();
    peer.ws.connect().await.unwrap();
    let parked = peer.recover().await;
    assert_eq!(
        count_trade(&peer.drain(), peer.trade_id),
        0,
        "bootstrap with T held sends nothing new"
    );
    let waiting = owner.read(&peer, peer.trade_id, is_complete(&parked), &counts);
    assert_eq!(waiting.state, Some(ApplicationState::Pending));
    assert_eq!(waiting.manager, 0);
    assert!(
        !waiting.complete && !waiting.ready,
        "the new worker stays parked: {parked:?}"
    );
    owner.engine.borrow_mut().process(&held);
    let accepted = owner.read(&peer, peer.trade_id, is_complete(&parked), &counts);
    assert_eq!(accepted.state, Some(ApplicationState::Accepted));
    assert_eq!(accepted.manager, 1);
    assert_eq!(accepted.cache_trades, 1);
    assert!(!accepted.ready, "process does not open the parked worker");
    let finish = peer.private.finish_retained(&mut peer.receiver);
    let post = owner.read(&peer, peer.trade_id, is_complete(&finish.outcome), &counts);
    assert!(
        post.complete && post.ready,
        "releasing the new worker opens: {finish:?}"
    );
    assert_eq!(post.manager, 1);
    drop(owner);
    let replay = peer.recover().await;
    assert_eq!(count_trade(&peer.drain(), peer.trade_id), 0);
    open_observed_replay(&mut peer, &replay);
    peer.shutdown().await;
}

/// The first rejection is delivered on the watch that reconnects. Design:108, Design:144, root 8.
async fn declined_on_the_new_watch() {
    let mut peer = ProofPeer::open().await;
    peer.books.lock().unwrap().orders["orders"][0]["status"] = "canceled".into();
    let outcome = peer.recover().await;
    let events = peer.drain();
    let counts = Counts {
        adapter: count_trade(&events, peer.trade_id),
        ..Counts::new()
    };
    let owner = Owner::new(&peer, &counts, false);
    let (_others, held) = split_held(events, peer.trade_id);
    let held = held.expect("held T");
    let pre = owner.read(&peer, peer.trade_id, is_complete(&outcome), &counts);
    assert_eq!(pre.state, Some(ApplicationState::Pending));
    assert_eq!(pre.manager, 0);
    let lookback = pre.lookback;
    peer.ws.stop().await.unwrap();
    peer.ws.connect().await.unwrap();
    let parked = peer.recover().await;
    assert_eq!(
        count_trade(&peer.drain(), peer.trade_id),
        0,
        "the held attempt is not resent"
    );
    owner.engine.borrow_mut().process(&held);
    let declined = owner.read(&peer, peer.trade_id, is_complete(&parked), &counts);
    assert_eq!(declined.state, Some(ApplicationState::Declined));
    assert_eq!(declined.manager, 0);
    assert_eq!(declined.positives, 0);
    assert_eq!(declined.lookback, lookback);
    assert!(!declined.ready);
    let again = peer.recover().await;
    let retry = peer.drain();
    assert_eq!(
        count_trade(&retry, peer.trade_id),
        1,
        "a fresh scoped row reoffers once"
    );
    let (_others, retry_held) = split_held(retry, peer.trade_id);
    owner
        .engine
        .borrow_mut()
        .process(&retry_held.expect("retry"));
    let after = owner.read(&peer, peer.trade_id, is_complete(&again), &counts);
    assert_eq!(after.state, Some(ApplicationState::Declined));
    assert_eq!(after.manager, 0);
    let closed = peer.private.finish_retained(&mut peer.receiver);
    assert!(!is_complete(&closed.outcome));
    assert!(!peer.private.ready.load(Ordering::Acquire));
    drop(owner);
    peer.shutdown().await;
}

/// One fence test at a time. The fence slot is process-wide, and these three tests arm it.
/// Drop clears the slot so the next test cannot inherit a closed sender or a wait.
struct FenceGuard {
    _serial: std::sync::MutexGuard<'static, ()>,
}

impl FenceGuard {
    fn enter() -> Self {
        static LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
        Self {
            _serial: LOCK.lock().unwrap_or_else(|error| error.into_inner()),
        }
    }
}

impl Drop for FenceGuard {
    fn drop(&mut self) {
        crate::execution::context::disarm_send_fence();
    }
}

fn arm_closed_sender(peer: &ProofPeer) {
    let mut emitter = peer.private.emitter.clone();
    let registry = Arc::clone(&peer.private.state.lock().expect("state").registry);
    // Design:42, Design:56, root 1. The hook runs after `begin_send` and before `try_send`,
    // while the registry lock is held. Closing the sender there is the channel failure.
    // The fence is bound to this registry so a parallel test cannot enter it.
    crate::execution::context::arm_send_failure(&registry, move || {
        let (sender, receiver) = tokio::sync::mpsc::unbounded_channel();
        drop(receiver);
        emitter.set_sender(sender);
    });
}

fn replace_sender(peer: &mut ProofPeer) {
    let (sender, receiver) = tokio::sync::mpsc::unbounded_channel();
    peer.private.emitter.set_sender(sender);
    peer.emitted = receiver;
}

fn wait_until(mut ready: impl FnMut() -> bool, label: &str) {
    let start = std::time::Instant::now();
    while !ready() {
        assert!(
            start.elapsed() < std::time::Duration::from_secs(8),
            "{label}"
        );
        std::thread::yield_now();
    }
}

/// Gap 2. A failed first send restores Noticed, keeps an earlier Pending send, and emits nothing
/// for the failed trade. A later pass with a live sender needs a fresh scoped row.
/// Design:42, Design:56, root 1.
#[tokio::test]
async fn proof_send_channel_failure_restores_noticed_three_readings() {
    let _fence = FenceGuard::enter();
    let mut peer = ProofPeer::open_book("3.00", "1.00", "2.00").await;
    let first = peer.recover().await;
    let first_events = peer.drain();
    assert_eq!(count_trade(&first_events, peer.trade_id), 1);
    let counts = Counts {
        adapter: 1,
        ..Counts::new()
    };
    let owner = Owner::new(&peer, &counts, true);
    let (_others, held) = split_held(first_events, peer.trade_id);
    let held_first = held.expect("fill-a stays held");
    let before_fail = owner.read(&peer, peer.trade_id, is_complete(&first), &counts);
    assert_eq!(before_fail.state, Some(ApplicationState::Pending));
    assert_eq!(before_fail.manager, 0);
    let first_partial_attempt = before_fail
        .attempt
        .expect("earlier send keeps its event id");
    let preserved_lookback = before_fail.lookback;

    peer.push_fill("fill-b", "1.00", "2026-10-17T03:31:40Z");
    {
        let mut books = peer.books.lock().expect("books");
        books.orders["orders"][0]["fill_count_fp"] = "2.00".into();
        books.orders["orders"][0]["remaining_count_fp"] = "1.00".into();
        books.positions["market_positions"][0]["position_fp"] = "2.00".into();
    }
    let fill_b = TradeId::from("fill-b");
    arm_closed_sender(&peer);
    let failed = peer
        .private
        .recover(&mut peer.receiver, &mut peer.requests, &peer.refresh_again)
        .await;
    let error = failed.expect_err("the closed sender restores the predecessor");
    assert!(format!("{error:#}").contains("Failed to send"), "{error:#}");
    let closed_channel = peer.private.note_pass_error(&error);
    assert!(
        !closed_channel,
        "an order-event send failure is not a closed command channel"
    );
    let failed_events = peer.drain();
    assert_eq!(
        count_trade(&failed_events, fill_b),
        0,
        "the failed send emits nothing"
    );
    assert_eq!(
        count_trade(&failed_events, peer.trade_id),
        0,
        "the earlier send is not repeated"
    );
    let pre = owner.read(&peer, fill_b, false, &counts);
    assert_eq!(
        pre.state,
        Some(ApplicationState::Noticed),
        "channel failure restores Noticed"
    );
    assert!(pre.lookback.is_some(), "lookback survives the failed send");

    assert_eq!(pre.manager, 0);
    assert!(!pre.ready);
    assert!(
        pre.generation.is_none(),
        "the failed plan revokes the grant"
    );
    let preserved = owner.read(&peer, peer.trade_id, false, &counts);
    assert_eq!(preserved.state, Some(ApplicationState::Pending));
    assert_eq!(preserved.attempt, Some(first_partial_attempt));
    assert_eq!(preserved.lookback, preserved_lookback);
    let finish = peer.private.finish_retained(&mut peer.receiver);
    assert!(!is_complete(&finish.outcome), "{finish:?}");
    let mid = owner.read(&peer, fill_b, is_complete(&finish.outcome), &counts);
    assert_eq!(mid.state, Some(ApplicationState::Noticed));
    assert_eq!(mid.manager, 0);
    assert_eq!(mid.adapter_fills, 1);
    // No event was emitted for fill-b. Processing the earlier held fill must not change fill-b.
    owner.engine.borrow_mut().process(&held_first);
    let after_process = owner.read(&peer, fill_b, is_complete(&finish.outcome), &counts);
    assert_eq!(after_process.state, Some(ApplicationState::Noticed));
    assert_eq!(
        after_process.manager, 1,
        "only the earlier fill reaches the manager"
    );
    assert_eq!(
        owner.read(&peer, peer.trade_id, false, &counts).state,
        Some(ApplicationState::Accepted)
    );

    replace_sender(&mut peer);
    let retried = peer.recover().await;
    let retry_events = peer.drain();
    assert_eq!(
        count_trade(&retry_events, fill_b),
        1,
        "fresh scoped evidence sends once"
    );
    assert_eq!(
        count_trade(&retry_events, peer.trade_id),
        0,
        "the accepted fill is not resent"
    );
    let (_others, retry_held) = split_held(retry_events, fill_b);
    let retry_held = retry_held.expect("fill-b retry");
    let retry_id = match &retry_held {
        OrderEventAny::Filled(fill) => fill.event_id,
        _ => panic!("retry is a fill"),
    };
    assert_ne!(retry_id, first_partial_attempt);
    let retry_pre = owner.read(&peer, fill_b, is_complete(&retried), &counts);
    assert_eq!(retry_pre.state, Some(ApplicationState::Pending));
    assert!(!retry_pre.complete && !retry_pre.ready);
    owner.engine.borrow_mut().process(&retry_held);
    let retry_mid = owner.read(&peer, fill_b, is_complete(&retried), &counts);
    assert_eq!(retry_mid.state, Some(ApplicationState::Accepted));
    assert_eq!(retry_mid.manager, 2);
    let retry_finish = peer.private.finish_retained(&mut peer.receiver);
    let retry_post = owner.read(&peer, fill_b, is_complete(&retry_finish.outcome), &counts);
    assert!(retry_post.complete && retry_post.ready, "{retry_finish:?}");
    assert_eq!(retry_post.manager, 2);
    drop(owner);
    peer.shutdown().await;
}

/// Gap 2. A failed retry send restores Declined and emits nothing. Design:42, Design:56, root 1.
#[tokio::test]
async fn proof_retry_channel_failure_restores_declined_three_readings() {
    let _fence = FenceGuard::enter();
    let mut peer = ProofPeer::open().await;
    let outcome = peer.recover().await;
    let events = peer.drain();
    let counts = Counts {
        adapter: count_trade(&events, peer.trade_id),
        ..Counts::new()
    };
    let owner = Owner::new(&peer, &counts, false);
    let (_others, held) = split_held(events, peer.trade_id);
    owner
        .engine
        .borrow_mut()
        .process(&held.expect("first decline"));
    let declined = owner.read(&peer, peer.trade_id, is_complete(&outcome), &counts);
    assert_eq!(declined.state, Some(ApplicationState::Declined));
    assert_eq!(declined.manager, 0);
    assert_eq!(declined.declines, 1);
    let lookback = declined.lookback;
    let first_attempt = declined.attempt;

    arm_closed_sender(&peer);
    let failed = peer
        .private
        .recover(&mut peer.receiver, &mut peer.requests, &peer.refresh_again)
        .await;
    let error = failed.expect_err("the retry sender is closed");
    assert!(format!("{error:#}").contains("Failed to send"), "{error:#}");
    let _ = peer.private.note_pass_error(&error);
    let failed_events = peer.drain();
    assert_eq!(count_trade(&failed_events, peer.trade_id), 0);
    let pre = owner.read(&peer, peer.trade_id, false, &counts);
    assert_eq!(
        pre.state,
        Some(ApplicationState::Declined),
        "channel failure restores Declined"
    );
    assert_eq!(pre.lookback, lookback);
    assert_eq!(pre.manager, 0);
    assert_eq!(pre.declines, 1);
    assert_eq!(pre.positives, 0);
    assert!(!pre.ready);
    let finish = peer.private.finish_retained(&mut peer.receiver);
    assert!(!is_complete(&finish.outcome), "{finish:?}");
    let mid = owner.read(&peer, peer.trade_id, is_complete(&finish.outcome), &counts);
    assert_eq!(mid.state, Some(ApplicationState::Declined));
    assert_eq!(mid.manager, 0);
    assert_eq!(mid.attempt, first_attempt);
    let after = owner.read(&peer, peer.trade_id, is_complete(&finish.outcome), &counts);
    assert_eq!(after.state, mid.state);
    assert_eq!(after.manager, 0);
    assert_eq!(after.lookback, lookback);

    replace_sender(&mut peer);
    let again = peer.recover().await;
    let retry_events = peer.drain();
    assert_eq!(
        count_trade(&retry_events, peer.trade_id),
        1,
        "fresh evidence reoffers once"
    );
    let (_others, retry_held) = split_held(retry_events, peer.trade_id);
    let retry_held = retry_held.expect("retry");
    let retry_id = match &retry_held {
        OrderEventAny::Filled(fill) => fill.event_id,
        _ => panic!("retry is a fill"),
    };
    assert_ne!(Some(retry_id), first_attempt);
    let retry_pre = owner.read(&peer, peer.trade_id, is_complete(&again), &counts);
    assert_eq!(retry_pre.state, Some(ApplicationState::Pending));
    assert_eq!(retry_pre.manager, 0);
    owner.engine.borrow_mut().process(&retry_held);
    let retry_mid = owner.read(&peer, peer.trade_id, is_complete(&again), &counts);
    assert_eq!(retry_mid.state, Some(ApplicationState::Declined));
    assert_eq!(retry_mid.manager, 0);
    assert_eq!(retry_mid.declines, 2);
    let closed = peer.private.finish_retained(&mut peer.receiver);
    assert!(!is_complete(&closed.outcome));
    assert!(!peer.private.ready.load(Ordering::Acquire));
    drop(owner);
    peer.shutdown().await;
}

/// Gap 2. Both allowed lock orderings. A positive that wins before reservation emits no copy.
/// Worker-first still sends once, then the three readings follow the real event.
/// Design:42, Design:45-46, Design:56, root 1.
#[tokio::test]
async fn proof_contended_lock_orderings_three_readings() {
    let _fence = FenceGuard::enter();
    {
        let mut peer = ProofPeer::open().await;
        let state = Arc::clone(&peer.private.state);
        let registry = Arc::clone(&state.lock().expect("state").registry);
        let client = peer.client_id;
        let trade = peer.trade_id;
        crate::execution::context::arm_owner_first(&registry);
        let owner_thread = std::thread::spawn(move || {
            wait_until(
                || crate::execution::context::send_fence_entered(),
                "owner-first fence",
            );
            assert!(
                state.try_lock().is_err(),
                "the worker holds private state; the owner must not take it"
            );
            let mut guard = registry.lock().expect("registry");
            crate::execution::context::release_send_fence();
            wait_until(
                || crate::execution::context::registry_wait_started(),
                "worker did not block on the registry lock",
            );
            std::thread::sleep(std::time::Duration::from_millis(20));
            assert!(
                crate::execution::context::registry_wait_started(),
                "the worker is blocked on the registry lock the owner holds"
            );
            guard.record_positive(
                client,
                trade,
                ProofSource::Publication,
                UnixNanos::from(1),
                true,
            );
            drop(guard);
        });
        let outcome = peer.recover().await;
        owner_thread.join().expect("owner-first thread");
        let events = peer.drain();
        assert_eq!(
            count_trade(&events, peer.trade_id),
            0,
            "a positive before reservation emits nothing"
        );
        let counts = Counts::new();
        let owner = Owner::new(&peer, &counts, true);
        let pre = owner.read(&peer, peer.trade_id, is_complete(&outcome), &counts);
        assert_eq!(pre.state, Some(ApplicationState::Accepted));
        assert_eq!(pre.proof, Some(ProofSource::Publication));
        assert_eq!(pre.manager, 0);
        assert_eq!(pre.adapter_fills, 0);
        assert_eq!(pre.positives, 0);
        let finish = peer.private.finish_retained(&mut peer.receiver);
        let post = owner.read(&peer, peer.trade_id, is_complete(&finish.outcome), &counts);
        assert_eq!(post.state, Some(ApplicationState::Accepted));
        assert_eq!(post.manager, 0, "no engine event ran");
        assert_eq!(post.adapter_fills, 0);
        assert_eq!(post.filled, pre.filled);
        assert_eq!(post.cache_trades, 0);
        drop(owner);
        peer.shutdown().await;
    }

    {
        let mut peer = ProofPeer::open().await;
        let state = Arc::clone(&peer.private.state);
        let registry = Arc::clone(&state.lock().expect("state").registry);
        crate::execution::context::arm_send_contention(&registry);
        let owner_thread = std::thread::spawn(move || {
            wait_until(
                || crate::execution::context::send_fence_entered(),
                "worker-first fence",
            );
            let state_held = state.try_lock().is_err();
            let registry_held = registry.try_lock().is_err();
            crate::execution::context::release_send_fence();
            assert!(state_held, "worker-first holds private state");
            assert!(registry_held, "worker-first holds the registry");
        });
        let outcome = peer.recover().await;
        owner_thread.join().expect("worker-first thread");
        let events = peer.drain();
        assert_eq!(count_trade(&events, peer.trade_id), 1);
        let counts = Counts {
            adapter: 1,
            ..Counts::new()
        };
        let owner = Owner::new(&peer, &counts, true);
        let (_others, held) = split_held(events, peer.trade_id);
        let held = held.expect("held fill");
        let pre = owner.read(&peer, peer.trade_id, is_complete(&outcome), &counts);
        assert_eq!(pre.state, Some(ApplicationState::Pending));
        assert!(!pre.complete && !pre.ready);
        assert_eq!(pre.manager, 0);
        assert!(pre.attempt.is_some());
        owner.engine.borrow_mut().process(&held);
        let mid = owner.read(&peer, peer.trade_id, is_complete(&outcome), &counts);
        assert_eq!(mid.state, Some(ApplicationState::Accepted));
        assert_eq!(mid.manager, 1);
        assert_eq!(mid.proof, Some(ProofSource::Publication));
        assert!(!mid.ready);
        let finish = peer.private.finish_retained(&mut peer.receiver);
        let post = owner.read(&peer, peer.trade_id, is_complete(&finish.outcome), &counts);
        assert!(post.complete && post.ready, "{finish:?}");
        assert_eq!(post.manager, 1);
        assert_eq!(post.adapter_fills, 1);
        drop(owner);
        peer.shutdown().await;
    }
}

/// Gap 3. Explicit Refresh at both receive sites while the retained pass is Waiting.
/// Exactly one covering read, and it emits nothing new. Design:100, root 7.
#[tokio::test]
async fn proof_explicit_refresh_waiting_both_sites_three_readings() {
    let mut peer = ProofPeer::open().await;
    let outcome = peer.recover().await;
    let events = peer.drain();
    assert_eq!(count_trade(&events, peer.trade_id), 1);
    let counts = Counts {
        adapter: 1,
        ..Counts::new()
    };
    let owner = Owner::new(&peer, &counts, true);
    let (_others, held) = split_held(events, peer.trade_id);
    let held = held.expect("held fill");
    let pre = owner.read(&peer, peer.trade_id, is_complete(&outcome), &counts);
    assert_closed_pending(&pre);

    let burst_read = peer
        .private
        .burst_needs_rest(
            CommandBurst {
                application: true,
                refresh: true,
                ..Default::default()
            },
            &mut peer.receiver,
        )
        .await;
    assert!(
        burst_read,
        "Refresh plus Application asks for one covering read"
    );
    assert_eq!(
        peer.private
            .finish_retained(&mut peer.receiver)
            .continuation,
        PassContinuation::Waiting,
        "the retained pass is still waiting on delivery"
    );
    let application_only = peer
        .private
        .burst_needs_rest(
            CommandBurst {
                application: true,
                ..Default::default()
            },
            &mut peer.receiver,
        )
        .await;
    assert!(
        !application_only,
        "Application alone reads nothing while Waiting"
    );
    assert!(
        !peer.private.refresh_needs_rest(&mut peer.receiver).await,
        "the timer does not re-read a Waiting pass"
    );
    let refresh_again = AtomicBool::new(false);
    peer.private
        .on_inflight_command(
            PrivateStreamCommand::Refresh,
            &refresh_again,
            &mut peer.receiver,
        )
        .await;
    peer.private
        .on_inflight_command(
            PrivateStreamCommand::Refresh,
            &refresh_again,
            &mut peer.receiver,
        )
        .await;
    assert!(
        refresh_again.load(Ordering::Acquire),
        "two parked Refresh commands are one flag"
    );
    refresh_again.store(false, Ordering::Release);
    peer.private
        .on_inflight_command(
            PrivateStreamCommand::Application,
            &refresh_again,
            &mut peer.receiver,
        )
        .await;
    assert!(
        !refresh_again.load(Ordering::Acquire),
        "Application while parked does not request a follow-up read"
    );

    let covered = peer.recover().await;
    assert_eq!(
        count_trade(&peer.drain(), peer.trade_id),
        0,
        "the one read emits nothing new"
    );
    assert!(!is_complete(&covered));
    let held_reading = owner.read(&peer, peer.trade_id, is_complete(&covered), &counts);
    assert_eq!(held_reading.state, Some(ApplicationState::Pending));
    assert_eq!(held_reading.manager, 0);
    assert!(!held_reading.ready);
    owner.engine.borrow_mut().process(&held);
    let mid = owner.read(&peer, peer.trade_id, is_complete(&covered), &counts);
    assert_after_process(&mid, peer.trade_id);
    let finish = peer.private.finish_retained(&mut peer.receiver);
    let post = owner.read(&peer, peer.trade_id, is_complete(&finish.outcome), &counts);
    assert!(post.complete && post.ready, "{finish:?}");
    assert_eq!(post.manager, 1);
    assert_eq!(post.adapter_fills, 1);
    drop(owner);
    peer.shutdown().await;
}

/// Gap 3. Both receive sites when the retained pass can Complete.
/// The timer reads nothing. A Refresh beside that pass is one follow-up and emits nothing.
/// Design:100, root 7.
#[tokio::test]
async fn proof_explicit_refresh_complete_both_sites_three_readings() {
    {
        let mut peer = ProofPeer::open().await;
        let outcome = peer.recover().await;
        let events = peer.drain();
        let counts = Counts {
            adapter: count_trade(&events, peer.trade_id),
            ..Counts::new()
        };
        let owner = Owner::new(&peer, &counts, true);
        let (_others, held) = split_held(events, peer.trade_id);
        let held = held.expect("held fill");
        let pre = owner.read(&peer, peer.trade_id, is_complete(&outcome), &counts);
        assert_eq!(pre.state, Some(ApplicationState::Pending));
        assert_eq!(pre.manager, 0);
        assert!(!pre.complete);
        owner.engine.borrow_mut().process(&held);
        let mid = owner.read(&peer, peer.trade_id, is_complete(&outcome), &counts);
        assert_eq!(mid.state, Some(ApplicationState::Accepted));
        assert_eq!(mid.manager, 1);
        assert!(!mid.ready, "process does not open admission");
        let burst_read = peer
            .private
            .burst_needs_rest(
                CommandBurst {
                    application: true,
                    refresh: true,
                    ..Default::default()
                },
                &mut peer.receiver,
            )
            .await;
        assert!(burst_read);
        assert!(
            peer.private.ready.load(Ordering::Acquire),
            "the burst finished Complete"
        );
        let again = peer.recover().await;
        assert!(
            !is_complete(&again),
            "the replacement account keeps the replay closed: {again:?}"
        );
        assert_eq!(count_trade(&peer.drain(), peer.trade_id), 0);
        let opened = peer.private.finish_retained(&mut peer.receiver);
        let post = owner.read(&peer, peer.trade_id, is_complete(&opened.outcome), &counts);
        assert_eq!(post.state, Some(ApplicationState::Accepted));
        assert_eq!(post.manager, 1);
        assert_eq!(post.adapter_fills, 1);
        assert!(
            post.complete && post.ready,
            "the observed account opens the replay: {opened:?}"
        );
        let application_only = peer
            .private
            .burst_needs_rest(
                CommandBurst {
                    application: true,
                    ..Default::default()
                },
                &mut peer.receiver,
            )
            .await;
        assert!(
            !application_only,
            "Application alone after Complete reads nothing"
        );
        assert_eq!(count_trade(&peer.drain(), peer.trade_id), 0);
        drop(owner);
        peer.shutdown().await;
    }

    {
        let mut peer = ProofPeer::open().await;
        let outcome = peer.recover().await;
        let events = peer.drain();
        let counts = Counts {
            adapter: count_trade(&events, peer.trade_id),
            ..Counts::new()
        };
        let owner = Owner::new(&peer, &counts, true);
        let (_others, held) = split_held(events, peer.trade_id);
        owner.engine.borrow_mut().process(&held.expect("held fill"));
        let mid = owner.read(&peer, peer.trade_id, is_complete(&outcome), &counts);
        assert_eq!(mid.state, Some(ApplicationState::Accepted));
        assert_eq!(mid.manager, 1);
        assert!(!mid.ready);
        assert!(
            !peer.private.refresh_needs_rest(&mut peer.receiver).await,
            "a timer re-evaluates the retained Complete and does not read"
        );
        let post = owner.read(&peer, peer.trade_id, true, &counts);
        assert!(post.ready);
        assert_eq!(post.state, Some(ApplicationState::Accepted));
        assert_eq!(post.manager, 1);
        assert_eq!(post.cache_trades, 1);
        drop(owner);
        peer.shutdown().await;
    }
    {
        let mut peer = ProofPeer::open().await;
        let outcome = peer.recover().await;
        let events = peer.drain();
        let counts = Counts {
            adapter: count_trade(&events, peer.trade_id),
            ..Counts::new()
        };
        let owner = Owner::new(&peer, &counts, true);
        let (_others, held) = split_held(events, peer.trade_id);
        let pre = owner.read(&peer, peer.trade_id, is_complete(&outcome), &counts);
        assert_eq!(pre.state, Some(ApplicationState::Pending));
        assert_eq!(pre.manager, 0);
        owner.engine.borrow_mut().process(&held.expect("held fill"));
        let mid = owner.read(&peer, peer.trade_id, is_complete(&outcome), &counts);
        assert_eq!(mid.state, Some(ApplicationState::Accepted));
        assert_eq!(mid.manager, 1);
        let refresh_again = AtomicBool::new(false);
        peer.private
            .on_inflight_command(
                PrivateStreamCommand::Application,
                &refresh_again,
                &mut peer.receiver,
            )
            .await;
        assert!(!refresh_again.load(Ordering::Acquire));
        assert!(
            peer.private.ready.load(Ordering::Acquire),
            "parked Application completed the pass"
        );
        peer.private
            .on_inflight_command(
                PrivateStreamCommand::Refresh,
                &refresh_again,
                &mut peer.receiver,
            )
            .await;
        peer.private
            .on_inflight_command(
                PrivateStreamCommand::Refresh,
                &refresh_again,
                &mut peer.receiver,
            )
            .await;
        assert!(refresh_again.load(Ordering::Acquire), "one follow-up flag");
        let follow_up = peer.recover().await;
        assert_eq!(
            count_trade(&peer.drain(), peer.trade_id),
            0,
            "the follow-up emits nothing"
        );
        let post = owner.read(&peer, peer.trade_id, is_complete(&follow_up), &counts);
        assert_eq!(post.state, Some(ApplicationState::Accepted));
        assert_eq!(post.manager, 1);
        assert_eq!(post.filled, Decimal::ONE);
        assert_eq!(post.adapter_fills, 1);
        drop(owner);
        peer.shutdown().await;
    }
}

fn guard_outstanding(peer: &ProofPeer) -> Vec<Vec<String>> {
    peer.private
        .state
        .lock()
        .expect("state")
        .batches_blocking_admission
        .iter()
        .map(|guard| guard.outstanding.iter().map(|id| id.to_string()).collect())
        .collect()
}

/// Gap 3. Partial chunks, overlapping guards, and a 429-style outstanding set.
/// Only a covering `finish` reopens. Design:70, Design:72, roots 4 and 5.
///
/// `resolve_submissions` keeps every child on HTTP 429 and does not call `resolve_child`.
/// This pass is that membership. It does not poll `is_connected`.
#[tokio::test]
async fn proof_partial_chunks_and_429_guard_three_readings() {
    let mut peer = ProofPeer::open().await;
    let outcome = peer.recover().await;
    let events = peer.drain();
    let counts = Counts {
        adapter: count_trade(&events, peer.trade_id),
        ..Counts::new()
    };
    let owner = Owner::new(&peer, &counts, true);
    let (_others, held) = split_held(events, peer.trade_id);
    let pre = owner.read(&peer, peer.trade_id, is_complete(&outcome), &counts);
    assert_eq!(pre.state, Some(ApplicationState::Pending));
    assert_eq!(pre.manager, 0);
    assert!(!pre.complete && !pre.ready);
    owner.engine.borrow_mut().process(&held.expect("held fill"));
    let mid = owner.read(&peer, peer.trade_id, is_complete(&outcome), &counts);
    assert_eq!(mid.state, Some(ApplicationState::Accepted));
    assert_eq!(mid.manager, 1);
    assert!(!mid.ready);
    assert!(
        !peer
            .private
            .state
            .lock()
            .expect("state")
            .registry
            .lock()
            .expect("registry")
            .has_unresolved_owned(),
        "the accepted fill is not what keeps the next decision closed"
    );

    let child_a = ClientOrderId::from("child-a");
    let child_b = ClientOrderId::from("child-b");
    let child_c = ClientOrderId::from("child-c");
    let first = UUID4::new();
    let overlapping = UUID4::new();
    let rate_limited = UUID4::new();
    {
        let mut state = peer.private.state.lock().expect("state");
        state.insert_batch_guard(first, 0, vec![child_a, child_b]);
        state.insert_batch_guard(overlapping, 1, vec![child_b, child_c]);
        // The 429 chunk. No child is resolved, matching the rate-limit arm. Design:72, root 5.
        state.insert_batch_guard(rate_limited, 2, vec![child_a, child_c]);
    }
    // The flag is forced true so this decision, not a manual clear, is what revokes it.
    peer.private.ready.store(true, Ordering::Release);
    let blocked = peer.private.finish_retained(&mut peer.receiver);
    assert_eq!(blocked.continuation, PassContinuation::NeedsVenue);
    assert!(!is_complete(&blocked.outcome), "{blocked:?}");
    assert!(!peer.private.ready.load(Ordering::Acquire));
    let blocked_reading = owner.read(&peer, peer.trade_id, false, &counts);
    assert_eq!(blocked_reading.state, Some(ApplicationState::Accepted));
    assert_eq!(blocked_reading.manager, 1);
    assert_eq!(blocked_reading.cache_trades, 1);
    assert_eq!(
        guard_outstanding(&peer),
        vec![
            vec!["child-a".to_string(), "child-b".to_string()],
            vec!["child-b".to_string(), "child-c".to_string()],
            vec!["child-a".to_string(), "child-c".to_string()],
        ]
    );

    {
        let mut state = peer.private.state.lock().expect("state");
        state.resolve_guard_child(first, 0, child_a);
    }
    let still = peer.private.finish_retained(&mut peer.receiver);
    assert!(
        !is_complete(&still.outcome),
        "the missing child keeps the chunk closed"
    );
    assert!(!peer.private.ready.load(Ordering::Acquire));
    assert_eq!(owner.read(&peer, peer.trade_id, false, &counts).manager, 1);

    {
        let mut state = peer.private.state.lock().expect("state");
        state.resolve_guard_child(first, 0, child_b);
        state.resolve_guard_child(overlapping, 1, child_b);
    }
    let overlap = peer.private.finish_retained(&mut peer.receiver);
    assert!(
        !is_complete(&overlap.outcome),
        "child-c and the 429 chunk are still outstanding"
    );
    assert!(
        guard_outstanding(&peer)
            .iter()
            .any(|guard| guard.iter().any(|id| id == "child-c"))
    );
    assert_eq!(owner.read(&peer, peer.trade_id, false, &counts).manager, 1);

    {
        let mut state = peer.private.state.lock().expect("state");
        state.resolve_guard_child(overlapping, 1, child_c);
        state.resolve_guard_child(rate_limited, 2, child_a);
        state.resolve_guard_child(rate_limited, 2, child_c);
    }
    let opened = peer.private.finish_retained(&mut peer.receiver);
    let post = owner.read(&peer, peer.trade_id, is_complete(&opened.outcome), &counts);
    assert!(
        post.complete && post.ready,
        "the covering decision reopens: {opened:?}"
    );
    assert_eq!(post.state, Some(ApplicationState::Accepted));
    assert_eq!(post.manager, 1);
    assert_eq!(post.adapter_fills, 1);
    assert!(guard_outstanding(&peer).is_empty());
    drop(owner);
    peer.shutdown().await;
}

fn guard_submission(peer: &ProofPeer, client_order_id: &str) -> super::super::submit::Submission {
    guard_order(peer, client_order_id, "1.00", None)
}

fn guard_order(
    peer: &ProofPeer,
    client_order_id: &str,
    quantity: &str,
    expire_time: Option<UnixNanos>,
) -> super::super::submit::Submission {
    use nautilus_model::{
        enums::TimeInForce,
        types::{Price, Quantity},
    };
    let definition = peer
        .private
        .definitions
        .read()
        .unwrap()
        .get(&peer.instrument_id)
        .unwrap()
        .clone();
    let mut builder = OrderTestBuilder::new(OrderType::Limit);
    builder
        .trader_id(peer.private.emitter.trader_id())
        .strategy_id(peer.strategy_id)
        .instrument_id(peer.instrument_id)
        .client_order_id(ClientOrderId::from(client_order_id))
        .side(OrderSide::Buy)
        .quantity(Quantity::from(quantity))
        .price(Price::from("0.600000"))
        .time_in_force(if expire_time.is_some() {
            TimeInForce::Gtd
        } else {
            TimeInForce::Gtc
        });
    if let Some(expire_time) = expire_time {
        builder.expire_time(expire_time);
    }
    let order = builder.build();
    let request = super::super::submit::request(&order, None, 3, 0).unwrap();
    let (refresh, _ignored) = tokio::sync::mpsc::unbounded_channel();
    let mut submission = super::super::submit::Submission {
        order,
        position_qty: None,
        definition,
        request,
        http: peer.private.http.clone(),
        state: Arc::clone(&peer.private.state),
        emitter: peer.private.emitter.clone(),
        ready: Arc::clone(&peer.private.ready),
        ws_client: peer.private.ws_client.clone(),
        epoch: peer.private.ws_client.connection_epoch().unwrap_or((1, 1)),
        refresh,
        accounting_base: peer.private.state.lock().unwrap().accounting_base(),
        cancellation: tokio_util::sync::CancellationToken::new(),
    };
    submission
        .state
        .lock()
        .unwrap()
        .submit(
            &mut submission.order,
            Decimal::new(6, 1),
            None,
            &submission.emitter,
        )
        .unwrap();
    submission
}

fn rfc3339(ts: UnixNanos) -> String {
    jiff::Timestamp::from_nanosecond(i128::from(ts.as_u64()))
        .expect("venue timestamp")
        .to_string()
}

/// Venue times follow the child's own `Order::ts_last` when `fresh` is set.
/// A stale row is one second earlier, so it cannot outlive a later cancel.
/// Finding 7. No fixed future clock.
fn child_venue_times(peer: &ProofPeer, client: &str, fresh: bool) -> (String, String) {
    let id = ClientOrderId::from(client);
    let anchor = peer.private.state.lock().expect("state").orders[&id]
        .order
        .ts_last()
        .as_u64();
    let (created, updated) = if fresh {
        (
            anchor.saturating_add(1_000_000_000),
            anchor.saturating_add(2_000_000_000),
        )
    } else {
        (
            anchor.saturating_sub(2_000_000_000),
            anchor.saturating_sub(1_000_000_000),
        )
    };
    (
        rfc3339(UnixNanos::from(created)),
        rfc3339(UnixNanos::from(updated)),
    )
}

fn push_venue_order(
    peer: &ProofPeer,
    client: &str,
    venue: &str,
    status: &str,
    remaining: &str,
    filled: &str,
) {
    push_child_row(
        peer, client, venue, status, remaining, filled, "1.00", "limit", None, true,
    );
}

#[allow(clippy::too_many_arguments)]
fn push_child_row(
    peer: &ProofPeer,
    client: &str,
    venue: &str,
    status: &str,
    remaining: &str,
    filled: &str,
    initial: &str,
    order_type: &str,
    expiration: Option<&str>,
    fresh: bool,
) {
    let (created, updated) = child_venue_times(peer, client, fresh);
    let mut books = peer.books.lock().expect("books");
    let mut row = books.orders["orders"][0].clone();
    row["client_order_id"] = client.into();
    row["order_id"] = venue.into();
    row["status"] = status.into();
    row["type"] = order_type.into();
    row["fill_count_fp"] = filled.into();
    row["remaining_count_fp"] = remaining.into();
    row["initial_count_fp"] = initial.into();
    row["yes_price_dollars"] = "0.600000".into();
    row["no_price_dollars"] = "0.400000".into();
    // The child was submitted at the realtime clock. Venue times follow that
    // event so OrderAccepted / OrderCanceled can apply. Finding 7.
    row["created_time"] = created.into();
    row["last_update_time"] = updated.into();
    if let Some(expiration) = expiration {
        row["expiration_time"] = expiration.into();
    } else if let Some(object) = row.as_object_mut() {
        object.remove("expiration_time");
    }
    books.orders["orders"].as_array_mut().unwrap().push(row);
}

fn replace_row_client_id(peer: &ProofPeer, venue: &str, client: &str) {
    let mut books = peer.books.lock().expect("books");
    let orders = books.orders["orders"].as_array_mut().unwrap();
    let row = orders
        .iter_mut()
        .find(|row| row["order_id"] == venue)
        .expect("venue row");
    row["client_order_id"] = client.into();
}

fn fills_for(
    events: &[nautilus_common::messages::ExecutionEvent],
    client: &ClientOrderId,
) -> usize {
    events
        .iter()
        .filter(|event| {
            matches!(
                event,
                nautilus_common::messages::ExecutionEvent::Order(OrderEventAny::Filled(fill))
                    if &fill.client_order_id == client
            )
        })
        .count()
}

/// Gap 3. HTTP 429 leaves both children outstanding. A later collection that shows
/// the first child terminal and omits the second does not cover the guard.
/// Design:70, Design:72, root 5. Split piece 4.
///
/// The response handler is `resolve_submissions`. The decision is ordinary `recover`.
#[tokio::test]
async fn proof_batch_429_omitted_sibling_stays_outstanding() {
    let mut peer = ProofPeer::open().await;
    let outcome = peer.recover().await;
    assert!(
        !is_complete(&outcome),
        "the held fill is still outstanding: {outcome:?}"
    );
    let events = peer.drain();
    let counts = Counts {
        adapter: count_trade(&events, peer.trade_id),
        ..Counts::new()
    };
    let owner = Owner::new(&peer, &counts, true);
    let (_others, held) = split_held(events, peer.trade_id);
    owner.engine.borrow_mut().process(&held.expect("held fill"));
    let armed = owner.read(&peer, peer.trade_id, false, &counts);
    assert_eq!(armed.manager, 1);
    assert_eq!(armed.state, Some(ApplicationState::Accepted));

    let child_a = ClientOrderId::from("chunk-a");
    let child_b = ClientOrderId::from("chunk-b");
    let command = UUID4::new();
    let first = guard_submission(&peer, "chunk-a");
    let second = guard_submission(&peer, "chunk-b");
    assert!(first.state.lock().unwrap().batches.insert(command));
    // Register the real children before the pass. Cache::order(A) is the
    // canonical witness after ExecutionEngine::process. Finding 5, Finding 7.
    owner
        .cache
        .borrow_mut()
        .add_order(first.order.clone(), None, None, false)
        .unwrap();
    owner
        .cache
        .borrow_mut()
        .add_order(second.order.clone(), None, None, false)
        .unwrap();
    let chunk = [first, second];
    let admission = super::super::batch::BatchAdmissionBlock::new(&chunk, 0, command);
    assert!(!super::super::batch::resolve_submissions(
        &chunk,
        Err(crate::http::error::KalshiHttpError::Status(429)),
        &admission,
    ));
    drop(admission);
    let _ = peer.drain();

    push_venue_order(
        &peer,
        "chunk-a",
        "venue-chunk-a",
        "canceled",
        "0.00",
        "0.00",
    );
    let window = peer.private.state.lock().unwrap().start;
    let outcome = peer.recover().await;
    let pass_events = peer.drain();
    for event in &pass_events {
        if let nautilus_common::messages::ExecutionEvent::Order(event) = event
            && event.client_order_id() == child_a
        {
            owner.engine.borrow_mut().process(event);
        }
    }
    let reading = owner.read(&peer, peer.trade_id, is_complete(&outcome), &counts);

    assert!(
        !is_complete(&outcome),
        "omitted sibling keeps the worker Incomplete: {outcome:?}"
    );
    assert!(!reading.complete);
    assert!(
        !peer.private.ready.load(Ordering::Acquire),
        "public admission stays closed"
    );
    assert_eq!(
        peer.private.state.lock().unwrap().start,
        window,
        "no window advance"
    );
    let state = peer.private.state.lock().unwrap();
    let guard = state
        .batches_blocking_admission
        .iter()
        .find(|guard| guard.command == command && guard.ordinal == 0)
        .expect("429 guard remains");
    // The whole guard stays outstanding until both children qualify. Finding 7.
    assert_eq!(guard.children, vec![child_a, child_b]);
    assert_eq!(guard.outstanding, vec![child_a, child_b]);
    assert_eq!(
        state.orders[&child_a].order.status(),
        nautilus_model::enums::OrderStatus::Canceled
    );
    assert!(
        !state.ledger.holds_client(child_a),
        "A's own hold is released"
    );
    assert_eq!(
        state.orders[&child_b].order.status(),
        nautilus_model::enums::OrderStatus::Submitted
    );
    assert!(state.ledger.holds_client(child_b), "B still has its hold");
    assert!(state.orders[&child_b].order.venue_order_id().is_none());
    drop(state);
    let cached_a = owner.cache.borrow().order(&child_a).unwrap().clone();
    assert_eq!(
        cached_a.status(),
        nautilus_model::enums::OrderStatus::Canceled,
        "Cache::order(A) is the engine-applied cancel"
    );
    assert_eq!(
        owner.cache.borrow().order(&child_b).unwrap().status(),
        nautilus_model::enums::OrderStatus::Submitted,
        "B has no engine-applied lifecycle"
    );
    assert_eq!(
        reading.manager, 1,
        "no fill is attributed to the omitted child"
    );
    assert_eq!(fills_for(&pass_events, &child_b), 0);
    assert_eq!(fills_for(&pass_events, &child_a), 0);
    drop(owner);
    peer.shutdown().await;
}

/// Gap 3. A partial batch response supplies no proof for the omitted child.
/// Design:70, Design:72, root 5. Split piece 4.
///
/// The child is released only by a later collection that actually contains it.
#[tokio::test]
async fn proof_partial_chunk_omitted_child_needs_a_covering_collection() {
    let mut peer = ProofPeer::open().await;
    let outcome = peer.recover().await;
    assert!(
        !is_complete(&outcome),
        "the held fill is still outstanding: {outcome:?}"
    );
    let events = peer.drain();
    let counts = Counts {
        adapter: count_trade(&events, peer.trade_id),
        ..Counts::new()
    };
    let owner = Owner::new(&peer, &counts, true);
    let (_others, held) = split_held(events, peer.trade_id);
    owner.engine.borrow_mut().process(&held.expect("held fill"));
    assert_eq!(owner.read(&peer, peer.trade_id, false, &counts).manager, 1);

    let child_a = ClientOrderId::from("part-a");
    let child_b = ClientOrderId::from("part-b");
    let command = UUID4::new();
    let first = guard_submission(&peer, "part-a");
    let second = guard_submission(&peer, "part-b");
    assert!(first.state.lock().unwrap().batches.insert(command));
    let item = crate::http::models::BatchCreateOrder {
        order_id: crate::http::models::Field::Missing,
        client_order_id: crate::http::models::Field::Value(child_a.to_string()),
        fill_count: crate::http::models::Field::Missing,
        remaining_count: crate::http::models::Field::Missing,
        average_fill_price: crate::http::models::Field::Missing,
        average_fee_paid: crate::http::models::Field::Missing,
        ts_ms: crate::http::models::Field::Missing,
        error: crate::http::models::Field::Value(crate::http::models::VenueError {
            code: crate::http::models::Field::Value("market_closed".into()),
            message: crate::http::models::Field::Missing,
            details: crate::http::models::Field::Missing,
        }),
    };
    let response = crate::http::models::BatchCreateResponse { orders: vec![item] };
    // The real child B is in the owner Cache before its lifecycle is delivered.
    // Finding 5. A queued event is not Cache::order(B).
    owner
        .cache
        .borrow_mut()
        .add_order(second.order.clone(), None, None, false)
        .unwrap();
    let chunk = [first, second];
    let admission = super::super::batch::BatchAdmissionBlock::new(&chunk, 0, command);
    assert!(!super::super::batch::resolve_submissions(
        &chunk,
        Ok(response),
        &admission,
    ));
    drop(admission);
    let _ = peer.drain();

    let window = peer.private.state.lock().unwrap().start;
    let outcome = peer.recover().await;
    let pass_events = peer.drain();
    let reading = owner.read(&peer, peer.trade_id, is_complete(&outcome), &counts);
    assert!(
        !is_complete(&outcome),
        "a missing child is not proof: {outcome:?}"
    );
    assert!(!reading.complete);
    assert!(!peer.private.ready.load(Ordering::Acquire));
    assert_eq!(peer.private.state.lock().unwrap().start, window);
    {
        let state = peer.private.state.lock().unwrap();
        let guard = state
            .batches_blocking_admission
            .iter()
            .find(|guard| guard.command == command && guard.ordinal == 0)
            .expect("partial guard remains");
        assert_eq!(guard.children, vec![child_a, child_b]);
        assert_eq!(guard.outstanding, vec![child_b]);
        assert_eq!(
            state.orders[&child_a].order.status(),
            nautilus_model::enums::OrderStatus::Rejected
        );
    }
    assert_eq!(reading.manager, 1);
    assert_eq!(fills_for(&pass_events, &child_b), 0);

    // A fresh collection that contains the omitted child can release this guard.
    // Design:70. The earlier omission is not reused as proof. Zero-fill venue
    // coverage is the mapped row plus the checked hold. Finding 5.
    push_venue_order(&peer, "part-b", "venue-part-b", "resting", "1.00", "0.00");
    let covered = peer.recover().await;
    let covered_events = peer.drain();
    for event in &covered_events {
        if let nautilus_common::messages::ExecutionEvent::Order(event) = event
            && event.client_order_id() == child_b
        {
            owner.engine.borrow_mut().process(event);
        }
    }
    let covered_reading = owner.read(&peer, peer.trade_id, is_complete(&covered), &counts);
    assert!(
        peer.private
            .state
            .lock()
            .unwrap()
            .batches_blocking_admission
            .iter()
            .all(|guard| guard.command != command),
        "the fresh collection releases only this proved guard: {covered:?}"
    );
    let cached_b = owner.cache.borrow().order(&child_b).unwrap().clone();
    assert_eq!(
        cached_b.status(),
        nautilus_model::enums::OrderStatus::Accepted
    );
    assert_eq!(
        cached_b.venue_order_id(),
        Some(nautilus_model::identifiers::VenueOrderId::from(
            "venue-part-b"
        ))
    );
    assert_eq!(fills_for(&covered_events, &child_b), 0);
    assert_eq!(covered_reading.manager, 1);
    drop(owner);
    peer.shutdown().await;
}

fn guard_command(peer: &ProofPeer, client: &str) -> (ClientOrderId, UUID4) {
    let child = guard_submission(peer, client);
    let id = child.order.client_order_id();
    let command = UUID4::new();
    assert!(child.state.lock().unwrap().batches.insert(command));
    let chunk = [child];
    let admission = super::super::batch::BatchAdmissionBlock::new(&chunk, 0, command);
    assert!(!super::super::batch::resolve_submissions(
        &chunk,
        Err(crate::http::error::KalshiHttpError::Status(429)),
        &admission,
    ));
    drop(admission);
    (id, command)
}

fn guard_still(peer: &ProofPeer, command: UUID4) -> bool {
    peer.private
        .state
        .lock()
        .unwrap()
        .batches_blocking_admission
        .iter()
        .any(|guard| guard.command == command)
}

/// Finding 2. An unmapped child stays outstanding. A different covered guard
/// can retire. The whole-pass mapped flag still closes admission.
#[tokio::test]
async fn unmapped_child_stays_outstanding_and_does_not_veto_another_guard() {
    let mut peer = ProofPeer::open().await;
    let _ = peer.recover().await;
    let events = peer.drain();
    let counts = Counts {
        adapter: count_trade(&events, peer.trade_id),
        ..Counts::new()
    };
    let owner = Owner::new(&peer, &counts, true);
    let (_others, held) = split_held(events, peer.trade_id);
    owner.engine.borrow_mut().process(&held.expect("held fill"));

    let (unmapped, unmapped_command) = guard_command(&peer, "unmap-b");
    let (covered, covered_command) = guard_command(&peer, "cover-c");
    push_child_row(
        &peer,
        "unmap-b",
        "venue-unmap-b",
        "resting",
        "1.00",
        "0.00",
        "1.00",
        "stop_limit",
        None,
        true,
    );
    push_venue_order(&peer, "cover-c", "venue-cover-c", "resting", "1.00", "0.00");
    let outcome = peer.recover().await;
    let reading = owner.read(&peer, peer.trade_id, is_complete(&outcome), &counts);
    assert!(!is_complete(&outcome), "{outcome:?}");
    assert!(!reading.complete);
    assert!(!peer.private.ready.load(Ordering::Acquire));
    assert!(guard_still(&peer, unmapped_command));
    assert!(!guard_still(&peer, covered_command));
    assert_eq!(reading.manager, 1);
    let state = peer.private.state.lock().unwrap();
    let guard = state
        .batches_blocking_admission
        .iter()
        .find(|guard| guard.command == unmapped_command)
        .unwrap();
    assert_eq!(guard.outstanding, vec![unmapped]);
    assert_eq!(
        state.orders[&covered]
            .order
            .venue_order_id()
            .map(|id| id.to_string()),
        Some("venue-cover-c".into())
    );
    drop(state);
    drop(owner);
    peer.shutdown().await;
}

/// Finding 3. A dispatched amendment without an acknowledgement does not retire
/// on the old resting price. `PendingMutation::covered` is the witness.
#[tokio::test]
async fn outstanding_amendment_keeps_the_guard_on_old_terms() {
    let mut peer = ProofPeer::open().await;
    let _ = peer.recover().await;
    let _ = peer.drain();
    let (child, command) = guard_command(&peer, "amend-b");
    {
        let mut state = peer.private.state.lock().unwrap();
        state.mutations.insert(
            child,
            super::super::mutation::PendingMutation {
                command_id: UUID4::new(),
                started: UnixNanos::from(1),
                dispatched: true,
                acknowledgement: None,
                terms: Some((Quantity::from("1.00"), Price::from("0.700000"))),
            },
        );
    }
    push_venue_order(&peer, "amend-b", "venue-amend-b", "resting", "1.00", "0.00");
    let outcome = peer.recover().await;
    assert!(!is_complete(&outcome), "{outcome:?}");
    assert!(guard_still(&peer, command));
    let state = peer.private.state.lock().unwrap();
    assert!(state.mutations.contains_key(&child));
    assert_eq!(
        state.orders[&child].order.price(),
        Some(Price::from("0.600000"))
    );
    drop(state);
    peer.shutdown().await;
}

/// Finding 3. A GTD order whose resting row omits the expiry stays outstanding.
/// The same row with the order's `expire_time` can retire the guard.
#[tokio::test]
async fn missing_gtd_expiry_keeps_the_guard() {
    let mut peer = ProofPeer::open().await;
    let _ = peer.recover().await;
    let _ = peer.drain();
    // `submit::expiry` accepts only a whole-second GTD expiry that is still in the future.
    let now = get_atomic_clock_realtime().get_time_ns().as_u64();
    let expire = UnixNanos::from(
        now.div_ceil(1_000_000_000)
            .saturating_mul(1_000_000_000)
            .saturating_add(86_400_000_000_000),
    );
    let child = guard_order(&peer, "gtd-b", "1.00", Some(expire));
    let id = child.order.client_order_id();
    let command = UUID4::new();
    assert!(child.state.lock().unwrap().batches.insert(command));
    let chunk = [child];
    let admission = super::super::batch::BatchAdmissionBlock::new(&chunk, 0, command);
    assert!(!super::super::batch::resolve_submissions(
        &chunk,
        Err(crate::http::error::KalshiHttpError::Status(429)),
        &admission,
    ));
    drop(admission);
    push_venue_order(&peer, "gtd-b", "venue-gtd-b", "resting", "1.00", "0.00");
    let blocked = peer.recover().await;
    assert!(!is_complete(&blocked), "{blocked:?}");
    assert!(guard_still(&peer, command));
    {
        let mut books = peer.books.lock().unwrap();
        let orders = books.orders["orders"].as_array_mut().unwrap();
        let row = orders
            .iter_mut()
            .find(|row| row["order_id"] == "venue-gtd-b")
            .unwrap();
        row["expiration_time"] = rfc3339(expire).into();
    }
    let covered = peer.recover().await;
    assert!(
        !guard_still(&peer, command),
        "matching expire_time retires the guard: {covered:?}"
    );
    assert_eq!(
        peer.private.state.lock().unwrap().orders[&id]
            .order
            .time_in_force(),
        nautilus_model::enums::TimeInForce::Gtd
    );
    peer.shutdown().await;
}

/// Finding 4. A stale canceled row that omits the known fill does not discharge B.
/// No already-applied fill is replayed.
#[tokio::test]
async fn stale_terminal_row_omitting_a_known_fill_stays_outstanding() {
    let mut peer = ProofPeer::open().await;
    let outcome = peer.recover().await;
    let events = peer.drain();
    let counts = Counts {
        adapter: count_trade(&events, peer.trade_id),
        ..Counts::new()
    };
    let owner = Owner::new(&peer, &counts, true);
    let (_others, held) = split_held(events, peer.trade_id);
    owner.engine.borrow_mut().process(&held.expect("held fill"));
    assert!(!is_complete(&outcome));

    // Quantity 2 so the one-contract fill leaves the order open and `OrderCanceled` can apply.
    // A one-lot fill would close it as Filled. The stale row then omits that fill.
    let child = guard_order(&peer, "stale-b", "2.00", None);
    let id = child.order.client_order_id();
    {
        use nautilus_model::{
            enums::LiquiditySide,
            events::{OrderCanceled, OrderFilled},
            identifiers::VenueOrderId,
            types::Currency,
        };
        let mut state = peer.private.state.lock().unwrap();
        let context = state.orders.get_mut(&id).unwrap();
        let base = context.order.ts_last().as_u64();
        let trader = context.order.trader_id();
        let strategy = context.order.strategy_id();
        let instrument = context.order.instrument_id();
        let venue_id = VenueOrderId::from("venue-stale-b");
        context
            .order
            .apply(OrderEventAny::Accepted(OrderAccepted::new(
                trader,
                strategy,
                instrument,
                id,
                venue_id,
                peer.account_id,
                UUID4::new(),
                UnixNanos::from(base + 1_000_000),
                UnixNanos::from(base + 1_000_000),
                false,
            )))
            .unwrap();
        context
            .order
            .apply(OrderEventAny::Filled(OrderFilled::new(
                trader,
                strategy,
                instrument,
                id,
                venue_id,
                peer.account_id,
                TradeId::from("stale-b-fill"),
                OrderSide::Buy,
                OrderType::Limit,
                Quantity::from("1.00"),
                Price::from("0.600000"),
                Currency::USD(),
                LiquiditySide::Taker,
                UUID4::new(),
                UnixNanos::from(base + 2_000_000),
                UnixNanos::from(base + 2_000_000),
                false,
                None,
                Some(Money::from("0.0001 USD")),
                None,
            )))
            .unwrap();
        context
            .order
            .apply(OrderEventAny::Canceled(OrderCanceled::new(
                trader,
                strategy,
                instrument,
                id,
                UUID4::new(),
                UnixNanos::from(base + 3_000_000),
                UnixNanos::from(base + 3_000_000),
                false,
                Some(venue_id),
                Some(peer.account_id),
                None,
            )))
            .unwrap();
        assert_eq!(context.order.filled_qty(), Quantity::from("1.00"));
    }
    let command = UUID4::new();
    assert!(child.state.lock().unwrap().batches.insert(command));
    let chunk = [child];
    let admission = super::super::batch::BatchAdmissionBlock::new(&chunk, 0, command);
    assert!(!super::super::batch::resolve_submissions(
        &chunk,
        Err(crate::http::error::KalshiHttpError::Status(429)),
        &admission,
    ));
    drop(admission);
    push_child_row(
        &peer,
        "stale-b",
        "venue-stale-b",
        "canceled",
        "0.00",
        "0.00",
        "2.00",
        "limit",
        None,
        false,
    );
    let outcome = peer.recover().await;
    let pass_events = peer.drain();
    let reading = owner.read(&peer, peer.trade_id, is_complete(&outcome), &counts);
    assert!(!is_complete(&outcome), "{outcome:?}");
    assert!(guard_still(&peer, command));
    assert_eq!(
        peer.private.state.lock().unwrap().orders[&id]
            .order
            .filled_qty(),
        Quantity::from("1.00")
    );
    assert_eq!(fills_for(&pass_events, &id), 0);
    assert_eq!(reading.manager, 1);
    drop(owner);
    peer.shutdown().await;
}

/// Finding A. A resting child keeps its guard when the releasing collection
/// omits a fill the registry already bound. Admission is already closed.
/// This is batch compatibility coverage outside individual maker acceptance (B1-6 P1).
///
/// The partial response acknowledges B and omits A. The next collection
/// validates T and loses the opening check, so `(B, T)` stays `Noticed` and
/// B's order is not updated. The collection after that covers A's cancel and
/// repeats B's last installed zero-fill row without T. A later coherent
/// collection corroborates T and the guard can retire while delivery is still
/// pending. `ExecutionEngine::process(OrderEventAny::Filled)` is the
/// application path. `Cache::order(B)` and `Order::events` are the retained
/// receipt. Design:68, Design:70.
#[tokio::test]
async fn known_resting_fill_omitted_by_a_later_collection_keeps_the_guard() {
    let mut peer = ProofPeer::open().await;
    // Prior position is flat, and this pass records that opening. The later
    // buy is then one contract above a still-flat venue read.
    peer.set_fill("0.00", "2.00", "0.00");
    let bootstrap = peer.recover().await;
    assert!(
        !is_complete(&bootstrap),
        "the due account keeps the flat bootstrap closed: {bootstrap:?}"
    );
    let _ = peer.drain();
    let opened = peer.private.finish_retained(&mut peer.receiver);
    assert!(
        is_complete(&opened.outcome),
        "observing the due account opens the flat bootstrap: {opened:?}"
    );
    let counts = Counts::new();
    let owner = Owner::new(&peer, &counts, true);
    assert_eq!(counts.manager.load(Ordering::SeqCst), 0);

    let child_a = ClientOrderId::from("omit-a");
    let child_b = ClientOrderId::from("omit-b");
    let trade = TradeId::from("omit-b-fill");
    let venue = "venue-omit-b";
    let command = UUID4::new();
    let first = guard_order(&peer, "omit-a", "1.00", None);
    let second = guard_order(&peer, "omit-b", "2.00", None);
    assert!(first.state.lock().unwrap().batches.insert(command));
    owner
        .cache
        .borrow_mut()
        .add_order(first.order.clone(), None, None, false)
        .unwrap();
    owner
        .cache
        .borrow_mut()
        .add_order(second.order.clone(), None, None, false)
        .unwrap();
    let ts_ms = i64::try_from(second.order.ts_last().as_u64() / 1_000_000).unwrap() + 1;
    let item = crate::http::models::BatchCreateOrder {
        order_id: crate::http::models::Field::Value(venue.into()),
        client_order_id: crate::http::models::Field::Value(child_b.to_string()),
        fill_count: crate::http::models::Field::Value(crate::http::models::FixedPoint(
            Decimal::ZERO,
        )),
        remaining_count: crate::http::models::Field::Value(crate::http::models::FixedPoint(
            Decimal::from(2),
        )),
        average_fill_price: crate::http::models::Field::Missing,
        average_fee_paid: crate::http::models::Field::Missing,
        ts_ms: crate::http::models::Field::Value(ts_ms),
        error: crate::http::models::Field::Missing,
    };
    let chunk = [first, second];
    let admission = super::super::batch::BatchAdmissionBlock::new(&chunk, 0, command);
    assert!(!super::super::batch::resolve_submissions(
        &chunk,
        Ok(crate::http::models::BatchCreateResponse { orders: vec![item] }),
        &admission,
    ));
    drop(admission);
    let acknowledged = peer.drain();
    for event in &acknowledged {
        if let nautilus_common::messages::ExecutionEvent::Order(event) = event
            && event.client_order_id() == child_b
        {
            owner.engine.borrow_mut().process(event);
        }
    }
    {
        let state = peer.private.state.lock().unwrap();
        let guard = state
            .batches_blocking_admission
            .iter()
            .find(|guard| guard.command == command && guard.ordinal == 0)
            .expect("the zero-fill acknowledgement leaves the guard");
        assert_eq!(guard.children, vec![child_a, child_b]);
        assert_eq!(guard.outstanding, vec![child_a, child_b]);
        assert_eq!(
            state.orders[&child_b].order.filled_qty(),
            Quantity::from("0")
        );
        assert_eq!(
            state.orders[&child_b]
                .order
                .venue_order_id()
                .map(|id| id.to_string()),
            Some(venue.to_string())
        );
    }
    assert_eq!(
        owner.cache.borrow().order(&child_b).unwrap().status(),
        nautilus_model::enums::OrderStatus::Accepted,
        "Cache::order(B) is the engine-applied acknowledgement"
    );

    let accepted_at = {
        let state = peer.private.state.lock().unwrap();
        state.orders[&child_b].order.ts_last()
    };
    // Preserve the time ordering without relying on the deleted balance round trips
    // to move the collection's fill cutoff past a future venue timestamp.
    let fill_at = UnixNanos::from(accepted_at.as_u64() + 1);
    let lagged_update = UnixNanos::from(fill_at.as_u64() + 1);
    while get_atomic_clock_realtime().get_time_ns() < lagged_update {
        tokio::task::yield_now().await;
    }
    push_child_row(
        &peer, "omit-b", venue, "resting", "1.00", "1.00", "2.00", "limit", None, true,
    );
    patch_venue_times(&peer, venue, rfc3339(fill_at), rfc3339(lagged_update));
    peer.push_fill("omit-b-fill", "1.00", &rfc3339(fill_at));
    {
        let mut books = peer.books.lock().expect("books");
        let fills = books.fills["fills"].as_array_mut().unwrap();
        let fill = fills
            .iter_mut()
            .find(|row| row["trade_id"] == "omit-b-fill")
            .expect("T");
        fill["order_id"] = venue.into();
    }
    let lagged = peer
        .private
        .recover(&mut peer.receiver, &mut peer.requests, &peer.refresh_again)
        .await;
    let lagged_error = lagged.expect_err("the flat read cannot open the new buy");
    assert!(
        format!("{lagged_error:#}").contains("position cycle lacks cached opening authority"),
        "{lagged_error:#}"
    );
    assert_eq!(fills_for(&peer.drain(), &child_b), 0);
    {
        let state = peer.private.state.lock().unwrap();
        let registry = state.registry.lock().unwrap();
        assert_eq!(
            registry.state(child_b, trade),
            Some(ApplicationState::Noticed),
            "intake binds T before the opening check"
        );
        assert_eq!(
            state.orders[&child_b].order.filled_qty(),
            Quantity::from("0"),
            "the failed pass does not install T"
        );
        assert_eq!(state.orders[&child_b].order.ts_last(), accepted_at);
        assert!(
            state
                .batches_blocking_admission
                .iter()
                .any(|guard| guard.command == command)
        );
    }

    // A is canceled. B repeats the installed zero-fill row and the fill list
    // omits T. Both cumulative totals are zero. The equal timestamp is current.
    push_child_row(
        &peer,
        "omit-a",
        "venue-omit-a",
        "canceled",
        "0.00",
        "0.00",
        "1.00",
        "limit",
        None,
        true,
    );
    patch_venue_times(&peer, venue, rfc3339(accepted_at), rfc3339(accepted_at));
    patch_venue_counts(&peer, venue, "resting", "2.00", "0.00");
    clear_book_fills(&peer);
    let window = peer.private.state.lock().unwrap().start;
    let outcome = peer.recover().await;
    let pass_events = peer.drain();
    let manager = counts.manager.load(Ordering::SeqCst);
    assert!(
        !is_complete(&outcome),
        "unresolved T keeps the worker Incomplete: {outcome:?}"
    );
    assert!(
        !peer.private.ready.load(Ordering::Acquire),
        "public admission stays closed: {outcome:?}"
    );
    let (guard_children, guard_outstanding, noticed, filled) = {
        let state = peer.private.state.lock().unwrap();
        let registry = state.registry.lock().unwrap();
        let guard = state
            .batches_blocking_admission
            .iter()
            .find(|guard| guard.command == command && guard.ordinal == 0)
            .unwrap_or_else(|| {
                panic!("omitting T keeps the token while admission is closed: {outcome:?}")
            });
        (
            guard.children.clone(),
            guard.outstanding.clone(),
            registry.state(child_b, trade),
            state.orders[&child_b].order.filled_qty(),
        )
    };
    assert_eq!(peer.private.state.lock().unwrap().start, window);
    assert_eq!(guard_children, vec![child_a, child_b]);
    assert_eq!(guard_outstanding, vec![child_a, child_b]);
    assert_eq!(noticed, Some(ApplicationState::Noticed));
    assert_eq!(filled, Quantity::from("0"));
    assert_eq!(fills_for(&pass_events, &child_b), 0);
    assert_eq!(manager, 0, "OrderManager::handle_event saw no fill");
    for event in &pass_events {
        if let nautilus_common::messages::ExecutionEvent::Order(event) = event
            && event.client_order_id() == child_a
        {
            owner.engine.borrow_mut().process(event);
        }
    }
    let cached_a = owner.cache.borrow().order(&child_a).unwrap().clone();
    assert_eq!(
        cached_a.status(),
        nautilus_model::enums::OrderStatus::Canceled,
        "Cache::order(A) is the engine-applied cancel"
    );
    assert!(
        cached_a
            .events()
            .iter()
            .any(|event| matches!(event, OrderEventAny::Canceled(_)))
    );
    {
        let state = peer.private.state.lock().unwrap();
        assert!(!state.ledger.holds_client(child_a));
        assert!(state.ledger.holds_client(child_b));
    }

    // The same T, the resting order, a position of +1 and the open hold.
    patch_venue_times(&peer, venue, rfc3339(accepted_at), rfc3339(lagged_update));
    patch_venue_counts(&peer, venue, "resting", "1.00", "1.00");
    peer.push_fill("omit-b-fill", "1.00", &rfc3339(fill_at));
    {
        let mut books = peer.books.lock().expect("books");
        let fills = books.fills["fills"].as_array_mut().unwrap();
        let fill = fills
            .iter_mut()
            .find(|row| row["trade_id"] == "omit-b-fill")
            .expect("T");
        fill["order_id"] = venue.into();
        books.positions["market_positions"][0]["position_fp"] = "1.00".into();
    }
    let covered = peer.recover().await;
    let covered_events = peer.drain();
    let manager_before_delivery = counts.manager.load(Ordering::SeqCst);
    let pending = {
        let state = peer.private.state.lock().unwrap();
        let registry = state.registry.lock().unwrap();
        registry.state(child_b, trade)
    };
    assert!(
        !guard_still(&peer, command),
        "a row for T retires the guard while delivery is pending: {covered:?}"
    );
    assert!(
        !is_complete(&covered),
        "owner delivery is still pending: {covered:?}"
    );
    assert!(
        matches!(
            pending,
            Some(ApplicationState::Noticed | ApplicationState::Pending)
        ),
        "venue coverage does not require Accepted: {pending:?}"
    );
    assert_eq!(manager_before_delivery, 0);
    assert_eq!(fills_for(&covered_events, &child_b), 1);
    for event in &covered_events {
        if let nautilus_common::messages::ExecutionEvent::Order(event) = event
            && event.client_order_id() == child_b
        {
            owner.engine.borrow_mut().process(event);
        }
    }
    let cached_b = owner.cache.borrow().order(&child_b).unwrap().clone();
    assert!(
        cached_b.events().iter().any(|event| {
            matches!(event, OrderEventAny::Filled(fill) if fill.trade_id == trade)
        }),
        "Cache::order(B) retains the OrderFilled applied by ExecutionEngine::process"
    );
    assert_eq!(cached_b.filled_qty(), Quantity::from("1.00"));
    assert_eq!(counts.manager.load(Ordering::SeqCst), 1);
    drop(owner);
    peer.shutdown().await;
}

fn patch_venue_times(peer: &ProofPeer, venue: &str, created: String, updated: String) {
    let mut books = peer.books.lock().expect("books");
    let orders = books.orders["orders"].as_array_mut().unwrap();
    let row = orders
        .iter_mut()
        .find(|row| row["order_id"] == venue)
        .expect("venue row");
    row["created_time"] = created.into();
    row["last_update_time"] = updated.into();
}

fn patch_venue_counts(peer: &ProofPeer, venue: &str, status: &str, remaining: &str, filled: &str) {
    let mut books = peer.books.lock().expect("books");
    let orders = books.orders["orders"].as_array_mut().unwrap();
    let row = orders
        .iter_mut()
        .find(|row| row["order_id"] == venue)
        .expect("venue row");
    row["status"] = status.into();
    row["remaining_count_fp"] = remaining.into();
    row["fill_count_fp"] = filled.into();
}

fn clear_book_fills(peer: &ProofPeer) {
    peer.books.lock().expect("books").fills["fills"] = serde_json::json!([]);
}

/// Finding 8. A reduced-then-canceled child retires on its proved current
/// quantity. `initial_count_fp` stays the historical size.
#[tokio::test]
async fn reduced_canceled_child_retires_on_current_quantity() {
    let mut peer = ProofPeer::open().await;
    let _ = peer.recover().await;
    let _ = peer.drain();
    let child = guard_order(&peer, "sized-b", "5.75", None);
    let id = child.order.client_order_id();
    let command = UUID4::new();
    assert!(child.state.lock().unwrap().batches.insert(command));
    let chunk = [child];
    let admission = super::super::batch::BatchAdmissionBlock::new(&chunk, 0, command);
    assert!(!super::super::batch::resolve_submissions(
        &chunk,
        Err(crate::http::error::KalshiHttpError::Status(429)),
        &admission,
    ));
    drop(admission);
    push_child_row(
        &peer,
        "sized-b",
        "venue-sized-b",
        "canceled",
        "0.00",
        "0.00",
        "10.00",
        "limit",
        None,
        true,
    );
    let outcome = peer.recover().await;
    assert!(
        !guard_still(&peer, command),
        "current quantity 5.75 covers the canceled child: {outcome:?}"
    );
    let state = peer.private.state.lock().unwrap();
    assert_eq!(state.orders[&id].order.quantity(), Quantity::from("5.75"));
    assert_eq!(state.orders[&id].order.filled_qty(), Quantity::from("0"));
    assert_eq!(
        state.orders[&id].order.status(),
        nautilus_model::enums::OrderStatus::Canceled
    );
    assert!(!state.ledger.holds_client(id));
    drop(state);
    peer.shutdown().await;
}

/// Finding 9. An empty wire client id retires B when the venue binding is the
/// one the acknowledgement established. A conflicting client id does not.
#[tokio::test]
async fn empty_wire_client_id_retires_on_the_established_venue_binding() {
    let mut peer = ProofPeer::open().await;
    let _ = peer.recover().await;
    let _ = peer.drain();
    let child = guard_submission(&peer, "bind-b");
    let id = child.order.client_order_id();
    let command = UUID4::new();
    assert!(child.state.lock().unwrap().batches.insert(command));
    let ts_ms = i64::try_from(child.order.ts_last().as_u64() / 1_000_000).unwrap() + 1;
    let item = crate::http::models::BatchCreateOrder {
        order_id: crate::http::models::Field::Value("venue-bind-b".into()),
        client_order_id: crate::http::models::Field::Value(id.to_string()),
        fill_count: crate::http::models::Field::Value(crate::http::models::FixedPoint(
            Decimal::ZERO,
        )),
        remaining_count: crate::http::models::Field::Value(crate::http::models::FixedPoint(
            Decimal::ONE,
        )),
        average_fill_price: crate::http::models::Field::Missing,
        average_fee_paid: crate::http::models::Field::Missing,
        ts_ms: crate::http::models::Field::Value(ts_ms),
        error: crate::http::models::Field::Missing,
    };
    let chunk = [child];
    let admission = super::super::batch::BatchAdmissionBlock::new(&chunk, 0, command);
    assert!(super::super::batch::resolve_submissions(
        &chunk,
        Ok(crate::http::models::BatchCreateResponse { orders: vec![item] }),
        &admission,
    ));
    drop(admission);
    let _ = peer.drain();
    assert!(guard_still(&peer, command));
    assert_eq!(
        peer.private.state.lock().unwrap().orders[&id]
            .order
            .venue_order_id()
            .map(|venue| venue.to_string()),
        Some("venue-bind-b".into())
    );
    // Times come from bind-b. The wire client id is then replaced so the row
    // conflicts with the acknowledgement, and later cleared.
    push_venue_order(&peer, "bind-b", "venue-bind-b", "resting", "1.00", "0.00");
    replace_row_client_id(&peer, "venue-bind-b", "not-bind-b");
    let conflicted = peer
        .private
        .recover(&mut peer.receiver, &mut peer.requests, &peer.refresh_again)
        .await;
    assert!(
        conflicted.is_err() || guard_still(&peer, command),
        "a conflicting client id does not retire B"
    );
    assert!(guard_still(&peer, command));
    replace_row_client_id(&peer, "venue-bind-b", "");
    let covered = peer.recover().await;
    assert!(
        !guard_still(&peer, command),
        "the established venue binding retires B: {covered:?}"
    );
    peer.shutdown().await;
}

/// Gap 3. A flat poll against a timestamped +1 revokes the old grant and leaves the fill.
/// `recover` itself does not revoke. The run-loop arm does. Design:97-100, root 4.
#[tokio::test]
async fn proof_flat_poll_revokes_timestamped_grant_three_readings() {
    let mut peer = ProofPeer::open().await;
    // The first pass is still waiting on the held fill. The grant is the later finish.
    let _outcome = peer.recover().await;
    let events = peer.drain();
    let counts = Counts {
        adapter: count_trade(&events, peer.trade_id),
        ..Counts::new()
    };
    let owner = Owner::new(&peer, &counts, true);
    let (_others, held) = split_held(events, peer.trade_id);
    owner.engine.borrow_mut().process(&held.expect("held fill"));
    let finish = peer.private.finish_retained(&mut peer.receiver);
    let open = owner.read(&peer, peer.trade_id, is_complete(&finish.outcome), &counts);
    assert!(open.complete && open.ready, "{finish:?}");
    assert_eq!(open.state, Some(ApplicationState::Accepted));
    assert_eq!(open.manager, 1);
    assert_eq!(open.position, Decimal::ONE);
    assert!(open.generation.is_some());
    let session = open.session.clone();

    peer.books.lock().expect("books").positions["market_positions"][0]["position_fp"] =
        "0.00".into();
    let failed = peer
        .private
        .recover(&mut peer.receiver, &mut peer.requests, &peer.refresh_again)
        .await;
    let error = failed.expect_err("the flat poll contradicts the timestamped net");
    assert!(
        format!("{error:#}").contains("position cycle lacks cached opening authority"),
        "{error:#}"
    );
    assert!(
        peer.private.ready.load(Ordering::Acquire),
        "recover() alone leaves the old grant usable"
    );
    let still_open = owner.read(&peer, peer.trade_id, true, &counts);
    assert_eq!(still_open.state, Some(ApplicationState::Accepted));
    assert_eq!(still_open.manager, 1);
    assert_eq!(still_open.session, session);
    assert!(still_open.generation.is_some());
    assert_eq!(count_trade(&peer.drain(), peer.trade_id), 0);

    let closed_channel = peer.private.note_pass_error(&error);
    assert!(!closed_channel);
    let revoked = owner.read(&peer, peer.trade_id, false, &counts);
    assert!(!revoked.ready, "the run-loop arm revokes the grant");
    assert!(revoked.generation.is_none());
    assert_ne!(revoked.session, session);
    assert_eq!(
        revoked.state,
        Some(ApplicationState::Accepted),
        "the fill application is not undone"
    );
    assert_eq!(revoked.manager, 1);
    assert_eq!(revoked.filled, Decimal::ONE);
    assert_eq!(revoked.cache_trades, 1);
    let after_arm = peer.private.finish_retained(&mut peer.receiver);
    assert!(!is_complete(&after_arm.outcome), "{after_arm:?}");
    assert!(!peer.private.ready.load(Ordering::Acquire));
    let after_process = owner.read(
        &peer,
        peer.trade_id,
        is_complete(&after_arm.outcome),
        &counts,
    );
    assert_eq!(after_process.state, Some(ApplicationState::Accepted));
    assert_eq!(after_process.manager, 1);
    assert_eq!(after_process.adapter_fills, 1);
    assert!(!after_process.ready);
    drop(owner);
    peer.shutdown().await;
}

const TRADE_TWO: &str = "fill-a2";
const TRADE_TWO_TS: u64 = 1_760_672_500;
const YEAR_2100: u64 = 4_102_444_800_000_000_000;
const BALANCE_VENUE_NANOS: u64 = 1_792_800_000_000_000_000;

/// Drop subscribed and ready frames. A fill stays queued for the worker.
fn drain_socket_controls(events: &mut tokio::sync::mpsc::UnboundedReceiver<PrivateEvent>) {
    loop {
        match events.try_recv() {
            Ok(PrivateEvent::Notice(ExecutionNotice::Fill(..))) => {
                panic!("a fill was queued while draining socket controls");
            }
            Ok(_) => {}
            Err(tokio::sync::mpsc::error::TryRecvError::Empty) => break,
            Err(tokio::sync::mpsc::error::TryRecvError::Disconnected) => {
                panic!("execution socket closed");
            }
        }
    }
}

/// Wait until the socket has delivered its subscribe and ready frames.
async fn settle_socket(peer: &mut ProofPeer) {
    let start = std::time::Instant::now();
    let mut quiet = start;
    while start.elapsed() < std::time::Duration::from_secs(2) {
        match peer.ws_events.try_recv() {
            Ok(PrivateEvent::Notice(ExecutionNotice::Fill(..))) => {
                panic!("a fill arrived before the schedule sent one");
            }
            Ok(_) => quiet = std::time::Instant::now(),
            Err(tokio::sync::mpsc::error::TryRecvError::Empty) => {
                if quiet.elapsed() > std::time::Duration::from_millis(40) {
                    return;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
            Err(tokio::sync::mpsc::error::TryRecvError::Disconnected) => {
                panic!("execution socket closed");
            }
        }
    }
}

/// Ordinary recovery on the shipping execution receiver.
async fn recover_socket(peer: &mut ProofPeer) -> RecoveryOutcome {
    drain_socket_controls(&mut peer.ws_events);
    peer.private
        .recover(&mut peer.ws_events, &mut peer.requests, &peer.refresh_again)
        .await
        .expect("populated pass")
}

fn finish_socket(peer: &mut ProofPeer) -> PassFinish {
    peer.private.finish_retained(&mut peer.ws_events)
}

/// The fill registry sends its outcomes through the same command channel as connect.
fn install_worker_wake(peer: &ProofPeer) {
    let wake = peer.command_sender.clone();
    peer.private
        .state
        .lock()
        .expect("private state")
        .registry
        .lock()
        .expect("fill registry")
        .set_wake(Arc::new(move |application| {
            let command = if application {
                PrivateStreamCommand::Application
            } else {
                PrivateStreamCommand::Refresh
            };
            let _ = wake.send(command);
        }));
}

fn passive_connected(client: &super::super::KalshiExecutionClient) -> bool {
    use nautilus_common::clients::ExecutionClient;
    client.is_connected()
}

/// A real client sharing this pass's private state, ready flag, socket, and cache.
///
/// `ExecutionClient::is_connected` reads the core, the transport epoch, the ready
/// flag, and the cached account session. The cache is the one `install_account_watch`
/// and `Portfolio::update_account` share.
fn admission_client(
    peer: &ProofPeer,
    cache: Rc<RefCell<Cache>>,
) -> super::super::KalshiExecutionClient {
    use nautilus_model::enums::OmsType;
    let config = crate::config::KalshiExecutionClientConfig {
        account_id: peer.account_id,
        api_key_id: peer.transport.api_key_id.clone(),
        private_key: peer.transport.private_key.clone(),
        base_url_http: peer.transport.base_url_http.clone(),
        base_url_ws: peer.transport.base_url_ws.clone(),
        exchange_index: 3,
        ws_timeout_secs: 15,
        ..Default::default()
    };
    let core = nautilus_live::ExecutionClientCore::new(
        peer.private.emitter.trader_id(),
        "KALSHI".into(),
        *crate::common::consts::KALSHI_VENUE,
        OmsType::Netting,
        peer.account_id,
        AccountType::Cash,
        Some(Currency::USD()),
        Rc::clone(&cache),
    );
    let mut client =
        super::super::KalshiExecutionClient::new(core, config, Rc::clone(&cache).into())
            .expect("admission client");
    client.private = Arc::clone(&peer.private.state);
    client.emitter = peer.private.emitter.clone();
    client.ready = Arc::clone(&peer.private.ready);
    client.ws_client = Some(peer.ws.clone());
    client.refresh = Some(peer.command_sender.clone());
    client.core.set_connected();
    client.core.set_started();
    client
}

fn portfolio_on(cache: &Rc<RefCell<Cache>>) -> nautilus_portfolio::Portfolio {
    let clock = Rc::new(RefCell::new(VirtualClock::new()));
    let config = nautilus_portfolio::config::PortfolioConfig::builder()
        .equity_curve(false)
        .bar_updates(false)
        .use_mark_prices(false)
        .build()
        .expect("portfolio config");
    nautilus_portfolio::Portfolio::new(
        Rc::clone(&clock) as Rc<RefCell<dyn Clock>>,
        Rc::clone(cache),
        Some(config),
    )
}

/// Consume `count` owner wakes and call the production continuation.
///
/// The callback queues its observation for the worker to evaluate.
/// Refresh seen while those owner wakes are collected is put back afterwards.
/// Discarding it would hide work the worker still owes.
fn drive_wakes(
    private: &PrivateStream,
    requests: &mut tokio::sync::mpsc::UnboundedReceiver<PrivateStreamCommand>,
    events: &mut tokio::sync::mpsc::UnboundedReceiver<PrivateEvent>,
    requeue: &tokio::sync::mpsc::UnboundedSender<PrivateStreamCommand>,
    count: usize,
) -> Vec<PassFinish> {
    let mut finished = Vec::new();
    let mut refreshes = Vec::new();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    while finished.len() < count {
        match requests.try_recv() {
            Ok(PrivateStreamCommand::Application | PrivateStreamCommand::AccountObserved) => {
                finished.push(private.finish_retained(events));
            }
            Ok(PrivateStreamCommand::Refresh) => refreshes.push(PrivateStreamCommand::Refresh),
            Err(tokio::sync::mpsc::error::TryRecvError::Empty) => {
                assert!(
                    std::time::Instant::now() < deadline,
                    "the installed account watch did not send an owner wake"
                );
                std::thread::sleep(std::time::Duration::from_millis(1));
            }
            Err(tokio::sync::mpsc::error::TryRecvError::Disconnected) => {
                panic!("command channel closed");
            }
        }
    }
    for command in refreshes {
        requeue
            .send(command)
            .expect("requeue Refresh after the measured owner wakes");
    }
    finished
}

fn fill_frame(peer: &ProofPeer, trade: &str, ts: u64) -> String {
    serde_json::json!({
        "type": "fill",
        "sid": peer.fill_sid.load(Ordering::SeqCst),
        "msg": {
            "trade_id": trade,
            "fill_id": trade,
            "order_id": VENUE_ORDER,
            "market_ticker": peer.instrument_id.symbol.as_str(),
            "ts": ts,
            "exchange_index": 3, "subaccount": 0
        }
    })
    .to_string()
}

fn notice_facts(peer: &ProofPeer, trade: &str) -> Option<(u64, u64, bool, UnixNanos)> {
    let state = peer.private.state.lock().expect("private state");
    let registry = state.registry.lock().expect("fill registry");
    registry.notices().get(&TradeId::from(trade)).map(|notice| {
        (
            notice.version,
            notice.sequence,
            notice.rest_covered,
            notice.ts_event,
        )
    })
}

fn add_socket_partial(peer: &ProofPeer, net: &str) {
    let mut books = peer.books.lock().unwrap();
    books.orders["orders"][0]["fill_count_fp"] = "2.00".into();
    books.orders["orders"][0]["remaining_count_fp"] = "0.00".into();
    books.positions["market_positions"][0]["position_fp"] = net.into();
    let mut second = books.fills["fills"][0].clone();
    second["fill_id"] = TRADE_TWO.into();
    second["trade_id"] = TRADE_TWO.into();
    second["count_fp"] = "1.00".into();
    second["created_time"] = "2026-10-17T03:31:40Z".into();
    books.fills["fills"].as_array_mut().unwrap().push(second);
}

async fn send_socket_fill(peer: &ProofPeer, frame: String) {
    let queued = peer.ws_events.len();
    peer.notices.send(frame).unwrap();
    wait_queued(peer, queued + 1).await;
    peer.ws.with_producer_epoch(|_| ());
}

#[tokio::test]
async fn ws_fill_records_once_before_and_after_dequeue() {
    let mut peer = ProofPeer::open_fill_socket().await;
    let (_owner, _) = accept_socket(&mut peer).await;
    let targets = http_len(&peer);
    send_socket_fill(&peer, fill_frame(&peer, TRADE_TWO, TRADE_TWO_TS)).await;
    let before = notice_facts(&peer, TRADE_TWO).unwrap();
    assert_ne!(before.0, 0);
    assert_eq!(before.1, 0);
    assert_eq!(obligation_floor(&peer), Some(before.3));
    assert!(!peer.private.ready.load(Ordering::Acquire));

    let PrivateEvent::Notice(notice) = peer.ws_events.try_recv().unwrap() else {
        panic!("expected producer reference");
    };
    assert!(matches!(notice, ExecutionNotice::Fill(_, version, _) if version == before.0));
    assert!(peer.private.notice(notice, None).await.unwrap());
    let after = notice_facts(&peer, TRADE_TWO).unwrap();
    assert_eq!(after, (before.0, 1, before.2, before.3));
    assert_eq!(obligation_floor(&peer), Some(before.3));
    assert_eq!(http_len(&peer), targets);
    assert!(peer.ws_events.is_empty());
    assert!(
        !peer
            .private
            .notice(
                ExecutionNotice::Fill(TradeId::from(TRADE_TWO), before.0, false),
                None
            )
            .await
            .unwrap()
    );
    assert_eq!(notice_facts(&peer, TRADE_TWO), Some(after));
    assert_eq!(
        peer.private
            .state
            .lock()
            .unwrap()
            .registry
            .lock()
            .unwrap()
            .notices()
            .len(),
        1
    );
    peer.shutdown().await;
}

#[tokio::test]
async fn ws_duplicate_preserves_pending_and_retired_coverage() {
    let mut peer = ProofPeer::open_fill_socket().await;
    let (owner, counts) = accept_socket(&mut peer).await;
    let frame = fill_frame(&peer, TRADE_TWO, TRADE_TWO_TS);
    let mut changed: serde_json::Value = serde_json::from_str(&frame).unwrap();
    changed["msg"]["count_fp"] = "4.00".into();
    changed["msg"]["yes_price_dollars"] = "0.700000".into();
    changed["msg"]["fee_cost"] = "0.2000".into();

    let targets = http_len(&peer);
    send_socket_fill(&peer, frame.clone()).await;
    let recorded = notice_facts(&peer, TRADE_TWO).unwrap();
    send_socket_fill(&peer, changed.to_string()).await;
    assert_eq!(peer.ws_events.len(), 2);
    assert_eq!(notice_facts(&peer, TRADE_TWO), Some(recorded));
    assert_eq!(http_len(&peer), targets);
    let PrivateEvent::Notice(notice) = peer.ws_events.try_recv().unwrap() else {
        panic!("expected original fill");
    };
    assert!(peer.private.notice(notice, None).await.unwrap());
    drain_socket_controls(&mut peer.ws_events);
    add_socket_partial(&peer, "2.00");
    recover_socket(&mut peer).await;
    let second = TradeId::from(TRADE_TWO);
    let events = peer.drain();
    assert_eq!(count_trade(&events, second), 1);
    let (_, held) = split_held(events, second);
    let registry = Arc::clone(&peer.private.state.lock().unwrap().registry);
    let covered_version = || registry.lock().unwrap().notices()[&second].covered_version;
    let pending = notice_facts(&peer, TRADE_TWO).unwrap();
    let attempt = registry.lock().unwrap().attempt_id(peer.client_id, second);
    assert!(attempt.is_some());
    assert_eq!(covered_version(), Some(recorded.0));
    assert_eq!(pending.0, recorded.0);
    assert!(pending.2);
    assert_eq!(peer.registry_state(second), Some(ApplicationState::Pending));

    let targets = http_len(&peer);
    send_socket_fill(&peer, changed.to_string()).await;
    let (waiting, refresh) = peer.private.recheck_retained(&mut peer.ws_events).await;
    assert_eq!(waiting.continuation, PassContinuation::Waiting);
    assert!(!refresh);
    assert_eq!(notice_facts(&peer, TRADE_TWO), Some(pending));
    assert_eq!(covered_version(), Some(recorded.0));
    {
        let registry = registry.lock().unwrap();
        assert_eq!(registry.attempt_id(peer.client_id, second), attempt);
        assert_eq!(registry.notices().len(), 1);
    }
    assert_eq!(http_len(&peer), targets);
    assert!(peer.emitted.is_empty());
    owner.engine.borrow_mut().process(&held.unwrap());
    assert_eq!(
        finish_socket(&mut peer).continuation,
        PassContinuation::Settled
    );
    assert!(notice_facts(&peer, TRADE_TWO).is_none());

    send_socket_fill(&peer, frame).await;
    assert!(matches!(
        peer.ws_events.try_recv().unwrap(),
        PrivateEvent::Notice(ExecutionNotice::Ignored)
    ));
    let accepted = owner.read(&peer, second, true, &counts);
    assert!(accepted.ready);
    assert_eq!(accepted.manager, 2);
    assert_eq!(accepted.cache_trades, 2);
    assert_eq!(http_len(&peer), targets);
    assert!(peer.emitted.is_empty());
    assert!(obligation_floor(&peer).is_none());
    peer.shutdown().await;

    let mut peer = ProofPeer::open_book_scoped("2.00", "1.00", "1.00", true, true, true).await;
    let (owner, counts) = accept_socket(&mut peer).await;
    let corrected = fill_frame(&peer, TRADE_TWO, TRADE_TWO_TS);
    let mut malformed: serde_json::Value = serde_json::from_str(&corrected).unwrap();
    malformed["msg"]["market_ticker"] = "?".into();
    malformed["msg"]["ts"] = (TRADE_TWO_TS - 1).into();
    send_socket_fill(&peer, malformed.to_string()).await;
    let registry = Arc::clone(&peer.private.state.lock().unwrap().registry);
    let read_notice = || registry.lock().unwrap().notices()[&second].clone();
    let original = read_notice();
    assert_eq!(original.instrument, None);
    assert_eq!(original.ticker, "?");
    assert_eq!(original.order, Some(VENUE_ORDER.into()));
    assert_eq!(obligation_floor(&peer), Some(original.ts_event));
    assert!(!peer.private.ready.load(Ordering::Acquire));
    send_socket_fill(&peer, corrected.clone()).await;
    let notice = read_notice();
    assert_eq!(registry.lock().unwrap().notices().len(), 1);
    assert_eq!(notice.instrument, Some(peer.instrument_id));
    assert_eq!(notice.ticker, peer.instrument_id.symbol.as_str());
    assert_eq!(notice.order, original.order);
    assert_eq!(notice.contributed, original.contributed);
    assert_eq!(notice.ts_event, original.ts_event);
    assert!(notice.version > original.version);
    let strengthened = (notice.version, 0, false, original.ts_event);
    for (version, current) in [(original.version, false), (notice.version, true)] {
        let PrivateEvent::Notice(notice) = peer.ws_events.try_recv().unwrap() else {
            panic!("expected queued fill reference");
        };
        assert!(matches!(notice, ExecutionNotice::Fill(id, v, _) if id == second && v == version));
        assert_eq!(peer.private.notice(notice, None).await.unwrap(), current);
        if !current {
            assert_eq!(notice_facts(&peer, TRADE_TWO), Some(strengthened));
            assert_eq!(obligation_floor(&peer), Some(original.ts_event));
            assert!(!peer.private.ready.load(Ordering::Acquire));
        }
    }
    add_socket_partial(&peer, "2.00");
    recover_socket(&mut peer).await;
    let events = peer.drain();
    assert_eq!(count_trade(&events, second), 1);
    assert_eq!(read_notice().covered_version, Some(notice.version));
    let (_, held) = split_held(events, second);
    owner.engine.borrow_mut().process(&held.unwrap());
    let finish = finish_socket(&mut peer);
    assert_eq!(finish.continuation, PassContinuation::Settled);
    let check = |peer: &ProofPeer| {
        let reading = owner.read(peer, second, true, &counts);
        assert!(reading.ready && !reading.notice);
        assert_eq!(reading.state, Some(ApplicationState::Accepted));
        assert_eq!((reading.manager, reading.cache_trades), (2, 2));
        assert!(obligation_floor(peer).is_none());
    };
    check(&peer);
    let targets = http_len(&peer);
    send_socket_fill(&peer, corrected).await;
    assert!(matches!(
        peer.ws_events.try_recv().unwrap(),
        PrivateEvent::Notice(ExecutionNotice::Ignored)
    ));
    check(&peer);
    assert_eq!(http_len(&peer), targets);
    assert!(peer.emitted.is_empty());
    peer.shutdown().await;
}

async fn send_private_scope(peer: &ProofPeer, ticker: &str, shard: u32, account: u32) {
    for (kind, field) in [
        ("user_order", "ticker"),
        ("market_position", "market_ticker"),
        ("fill", "market_ticker"),
    ] {
        send_socket_fill(peer, serde_json::json!({
            "type": kind, "msg": {(field): ticker, "exchange_index": shard, "subaccount": account,
                "order_id": VENUE_ORDER, "trade_id": "foreign", "fill_count_fp": "1.00"}
        }).to_string()).await;
    }
}

#[tokio::test]
async fn foreign_private_messages_preserve_retained_pass() {
    let mut peer = ProofPeer::open_book_scoped("2.00", "1.00", "1.00", true, true, true).await;
    recover_socket(&mut peer).await;
    let events = peer.drain();
    let counts = Counts {
        adapter: count_trade(&events, peer.trade_id),
        ..Counts::new()
    };
    let owner = Owner::new(&peer, &counts, true);
    let (_, held) = split_held(events, peer.trade_id);
    let session = peer.private.state.lock().unwrap().session.clone();
    let targets = http_len(&peer);
    let ticker = peer.instrument_id.symbol.to_string();
    for (shard, account) in [(2, 0), (3, 7)] {
        send_private_scope(&peer, &ticker, shard, account).await;
    }
    owner.engine.borrow_mut().process(&held.unwrap());
    let (finish, refresh) = peer.private.recheck_retained(&mut peer.ws_events).await;
    assert_eq!(finish.continuation, PassContinuation::Settled);
    assert!(!refresh);
    for (shard, account) in [(2, 0), (3, 7)] {
        send_private_scope(&peer, &ticker, shard, account).await;
    }
    for _ in 0..6 {
        let PrivateEvent::Notice(notice) = peer.ws_events.try_recv().unwrap() else {
            panic!("expected ignored private frame");
        };
        assert!(!peer.private.notice(notice, None).await.unwrap());
    }
    let after = owner.read(&peer, peer.trade_id, true, &counts);
    assert_eq!(after.session, session);
    assert!(after.ready);
    assert_eq!((after.manager, after.cache_trades), (1, 1));
    assert_eq!(http_len(&peer), targets);
    assert!(peer.emitted.is_empty());
    peer.shutdown().await;
}

#[tokio::test]
async fn previous_window_private_messages_are_noops() {
    let mut peer = ProofPeer::open_book_scoped("2.00", "1.00", "1.00", true, true, true).await;
    let (_owner, _) = accept_socket(&mut peer).await;
    let previous = "PREVIOUS-WINDOW";
    let targets = http_len(&peer);
    let session = peer.private.state.lock().unwrap().session.clone();
    send_private_scope(&peer, previous, 3, 0).await;
    for _ in 0..3 {
        let PrivateEvent::Notice(notice) = peer.ws_events.try_recv().unwrap() else {
            panic!("expected skipped frame");
        };
        assert!(!peer.private.notice(notice, None).await.unwrap());
    }
    send_private_scope(&peer, previous, 3, 0).await;
    peer.private
        .check_preparation(&mut peer.ws_events, &mut RecoveryNotices::default())
        .await
        .unwrap();
    assert_eq!(http_len(&peer), targets);
    assert_eq!(peer.private.state.lock().unwrap().session, session);
    assert!(peer.private.ready.load(Ordering::Acquire));

    send_private_scope(&peer, previous, 3, 0).await;
    let prepared = peer
        .private
        .prepare_pass(&mut peer.ws_events, &mut peer.requests, &peer.refresh_again)
        .await
        .unwrap();
    assert!(
        peer.ws_events.is_empty(),
        "collection drains previous-window frames"
    );
    assert_eq!(peer.private.state.lock().unwrap().session, session);
    assert!(peer.private.ready.load(Ordering::Acquire));
    let outcome = peer
        .private
        .apply_collected(&mut peer.ws_events, prepared, &peer.refresh_again)
        .await
        .unwrap();
    assert!(!is_complete(&outcome));
    send_private_scope(&peer, previous, 3, 0).await;
    send_socket_fill(&peer, fill_frame(&peer, TRADE_TWO, TRADE_TWO_TS)).await;
    let (finish, refresh) = peer.private.recheck_retained(&mut peer.ws_events).await;
    assert_eq!(finish.continuation, PassContinuation::Stale);
    assert!(refresh);
    assert_eq!(notice_facts(&peer, TRADE_TWO).unwrap().1, 1);
    let id = parse_instrument_id(previous).unwrap();
    let state = peer.private.state.lock().unwrap();
    assert!(!state.has_market_notice(id));
    assert!(!state.recovery_targets().contains(&id));
    assert!(
        !peer
            .http_targets
            .lock()
            .unwrap()
            .iter()
            .any(|target| target.contains(previous))
    );
    drop(state);
    peer.shutdown().await;
}

#[tokio::test]
async fn ws_close_waits_for_recorded_fill_before_dequeue() {
    use PassContinuation::{NeedsVenue, Settled, Waiting};
    use nautilus_common::{
        clients::ExecutionClient,
        messages::{
            ExecutionEvent,
            execution::{ExecutionReport, SubmitOrder},
        },
    };
    use nautilus_model::{
        enums::{LiquiditySide::Maker, PositionSide},
        events::OrderEventType,
        identifiers::PositionId,
    };

    use super::super::settlement::{Registration, publish_close};

    #[derive(Debug, PartialEq)]
    enum Schedule {
        Live,
        Retired,
        PreBinding,
        Pending,
    }
    use Schedule::*;

    for (conflict, schedule) in [
        (false, Live),
        (false, Retired),
        (true, PreBinding),
        (true, Pending),
        (true, Live),
        (true, Retired),
    ] {
        let mut peer = ProofPeer::open_book_scoped("2.00", "1.00", "1.00", true, true, false).await;
        peer.books.lock().unwrap().fills["fills"][0]["is_taker"] = false.into();
        settle_socket(&mut peer).await;
        let counts = Counts::new();
        let owner = Owner::new(&peer, &counts, false);
        let cache = &owner.cache;
        let client = admission_client(&peer, Rc::clone(cache));
        let order = &peer.cached_order;
        let trader = order.trader_id();
        let route = Some(client.client_id());
        let account = peer.account_id;
        cache
            .borrow_mut()
            .add_order(order.clone(), None, route, false)
            .unwrap();
        let command =
            SubmitOrder::from_order(order, trader, route, None, UUID4::new(), order.ts_init());
        client.submit_order(command).unwrap();
        owner
            .engine
            .borrow_mut()
            .register_client(Box::new(client))
            .unwrap();
        let ExecutionEvent::Account(reservation) = peer.emitted.recv().await.unwrap() else {
            panic!("expected submission reservation Cash");
        };
        stage_account(cache, &reservation);
        for kind in [OrderEventType::Submitted, OrderEventType::Accepted] {
            let ExecutionEvent::Order(event) = peer.emitted.recv().await.unwrap() else {
                panic!("expected {kind:?}");
            };
            assert_eq!(event.event_type(), kind);
            owner.engine.borrow_mut().process(&event);
        }
        recover_socket(&mut peer).await;
        let first = split_held(peer.drain(), peer.trade_id).1.unwrap();
        let unit = Quantity::from("1.00");
        assert!(
            matches!(&first, OrderEventAny::Filled(f) if f.liquidity_side == Maker && f.last_qty == unit)
        );
        stage_account(cache, peer.emitted_account.as_ref().unwrap());
        owner.engine.borrow_mut().process(&first);
        assert_eq!(finish_socket(&mut peer).continuation, Settled);
        let opened = owner.read(&peer, peer.trade_id, true, &counts);
        assert!(opened.ready);
        assert_eq!(opened.state, Some(ApplicationState::Accepted));
        assert_eq!((opened.manager, opened.cache_trades), (1, 1));
        assert_eq!(opened.position, Decimal::ONE);

        let id = peer.instrument_id;
        let ts = UnixNanos::from(1_792_800_000_000_000_000);
        let close_type = InstrumentCloseType::ContractExpired;
        let close = InstrumentClose::new(id, Price::from("0.000000"), close_type, ts, ts);
        let requested = [(id, Decimal::ZERO, ts)];
        let (barrier, registry) = {
            let state = peer.private.state.lock().unwrap();
            state.barrier.lock().unwrap().track(id);
            (Arc::clone(&state.barrier), Arc::clone(&state.registry))
        };
        let (raw, mut output) = tokio::sync::mpsc::unbounded_channel();
        let sender: EventSender<DataEvent> = raw.into();
        let _registration = Registration::new(sender.clone(), &barrier, &registry);
        let assert_held = || {
            assert!(!publish_close(&sender, close).unwrap());
            assert!(output.is_empty());
            assert_eq!(barrier.lock().unwrap().requested(), requested);
        };
        assert_held();
        assert!(!barrier.lock().unwrap().sealed(id));

        let second = TradeId::from(TRADE_TWO);
        let frame = fill_frame(&peer, TRADE_TWO, TRADE_TWO_TS);
        let mut contradictory: serde_json::Value = serde_json::from_str(&frame).unwrap();
        contradictory["msg"]["order_id"] = "contradictory-venue-order".into();
        let open_fills = || registry.lock().unwrap().open_fill_instruments();
        let disputed = |peer: &ProofPeer| {
            assert!(registry.lock().unwrap().has_identity_conflict());
            assert!(!peer.private.ready.load(Ordering::Acquire));
            assert_eq!(open_fills(), HashSet::from([id]), "{schedule:?}");
            assert_held();
        };
        async fn consume_conflict(peer: &mut ProofPeer) {
            let PrivateEvent::Notice(notice @ ExecutionNotice::Malformed(_)) =
                peer.ws_events.try_recv().unwrap()
            else {
                panic!("expected the conflicting notification");
            };
            let error = peer.private.notice(notice, None).await.unwrap_err();
            assert!(error.to_string().contains("identities disagree"));
        }
        let assert_ignored = |peer: &mut ProofPeer| match peer.ws_events.try_recv().unwrap() {
            PrivateEvent::Notice(ExecutionNotice::Ignored) => (),
            _ => panic!("expected an ignored notification"),
        };
        send_socket_fill(&peer, frame.clone()).await;
        let (version, sequence, covered, searchable) = notice_facts(&peer, TRADE_TWO).unwrap();
        assert_ne!(version, 0);
        assert_eq!(sequence, 0);
        assert!(!covered && !peer.private.ready.load(Ordering::Acquire));
        assert_eq!(open_fills(), HashSet::from([id]));
        assert_held();
        let PrivateEvent::Notice(notice) = peer.ws_events.try_recv().unwrap() else {
            panic!("expected queued partial");
        };
        let expected = (second, version);
        assert!(matches!(notice, ExecutionNotice::Fill(trade, v, false) if (trade, v) == expected));
        assert!(peer.private.notice(notice, None).await.unwrap());
        let before_binding = schedule == PreBinding;
        let client_id = peer.client_id;
        let (_, consumed, _, _) = notice_facts(&peer, TRADE_TWO).unwrap();
        let witness = before_binding.then(|| "contradictory-venue-order".into());
        let check_notice = |covered: bool| {
            let registry = registry.lock().unwrap();
            let notice = &registry.notices()[&second];
            assert_eq!(notice.order, Some(VENUE_ORDER.into()));
            assert_eq!(notice.instrument, Some(id));
            assert_eq!(notice.ticker, id.symbol.as_str());
            assert_eq!(notice.ts_event, searchable);
            assert_eq!((notice.version, notice.sequence), (version, consumed));
            assert_eq!(notice.conflicting_order, witness);
            assert_eq!(notice.rest_covered, covered);
            assert_eq!(notice.covered_version, covered.then_some(version));
        };
        if before_binding {
            assert_eq!(peer.registry_state(second), None);
            send_socket_fill(&peer, contradictory.to_string()).await;
            disputed(&peer);
            check_notice(false);
            consume_conflict(&mut peer).await;
            check_notice(false);
        }

        add_socket_partial(&peer, "0.00");
        {
            let mut books = peer.books.lock().unwrap();
            books.orders["orders"][0]["status"] = "executed".into();
            books.finalized_at = Some("2026-10-24T00:00:00Z".into());
        }
        recover_socket(&mut peer).await;
        let events: Vec<_> = std::iter::from_fn(|| peer.emitted.try_recv().ok()).collect();
        let [
            ExecutionEvent::Order(held @ OrderEventAny::Filled(fill)),
            ExecutionEvent::Report(ExecutionReport::Position(flat)),
            ExecutionEvent::Account(cash),
        ] = events.as_slice()
        else {
            panic!("expected one held fill, flat position and Cash, received {events:?}");
        };
        assert_eq!((flat.account_id, flat.instrument_id), (account, id));
        assert_eq!(flat.position_side, PositionSide::Flat);
        assert_eq!((flat.signed_decimal_qty, flat.ts_last), (Decimal::ZERO, ts));
        assert_eq!((fill.trade_id, fill.position_id), (second, None));
        assert_eq!((fill.liquidity_side, fill.last_qty), (Maker, unit));
        let mut expected = fill.clone();
        expected.position_id = Some(PositionId::new(format!("{id}-{}", peer.strategy_id)));
        check_notice(!before_binding);
        let continuation = if before_binding { NeedsVenue } else { Waiting };
        assert_eq!(finish_socket(&mut peer).continuation, continuation);
        let pending = owner.read(&peer, second, false, &counts);
        assert_eq!(pending.state, Some(ApplicationState::Pending));
        assert!(!pending.ready);

        assert_eq!((pending.manager, pending.cache_trades), (1, 1));
        assert_held();
        let economics = || registry.lock().unwrap().bound_economics(client_id, second);
        let original = economics().unwrap();
        assert_eq!(original.venue_order_id, VENUE_ORDER.into());
        if schedule == Pending {
            send_socket_fill(&peer, contradictory.to_string()).await;
            disputed(&peer);
            check_notice(true);
            assert_eq!(economics(), Some(original));
        }
        owner.engine.borrow_mut().process(held);
        stage_account(cache, cash);
        {
            let mut state = peer.private.state.lock().unwrap();
            state.observe_cached(&cache.borrow(), account);
            observe_delivered_account(&mut state, &cache.borrow(), cash);
        }
        let retired = schedule == Retired;
        if retired || before_binding {
            let expected = if retired { Settled } else { continuation };
            assert_eq!(finish_socket(&mut peer).continuation, expected);
        }
        if retired {
            let state = peer.private.state.lock().unwrap();
            state.observe_cached(&cache.borrow(), account);
        }
        let check_two = |peer: &ProofPeer, ready| {
            let reading = owner.read(peer, second, false, &counts);
            assert_eq!(reading.ready, ready);

            assert_eq!(reading.notice, !retired);
            assert_eq!(economics(), Some(original));
            let cache = cache.borrow();
            let order = cache.order(&client_id).unwrap();
            assert!(order.is_closed());
            assert!(cache.is_order_closed(&peer.client_id));
            assert_eq!(order.position_id(), expected.position_id);
            assert_eq!(order.last_event(), &OrderEventAny::Filled(expected.clone()));
            let actual_cash = cache.account(&account).unwrap().last_event().unwrap();
            assert_eq!(actual_cash, *cash);
            assert_eq!(actual_cash.balances, cash.balances);
            assert!(peer.emitted.is_empty());
            let state = peer.private.state.lock().unwrap();
            assert_eq!(state.positions[&id], Decimal::ZERO);
            assert_eq!(reading.state, Some(ApplicationState::Accepted));
            assert_eq!((reading.manager, reading.cache_trades), (2, 2));
            assert_eq!(reading.declines, 0);
            assert_eq!(reading.position, Decimal::TWO);
            assert_eq!(reading.leaves, Decimal::ZERO);
            (reading.proof.unwrap(), reading.accepted, reading.cash)
        };
        let proof = check_two(&peer, retired);
        assert_eq!(barrier.lock().unwrap().requested(), requested);

        if matches!(schedule, Live | Retired) {
            assert!(open_fills().is_empty());
            assert!(barrier.lock().unwrap().sealed(id));
            if !conflict {
                contradictory["msg"]["market_ticker"] = "PREVIOUS-WINDOW".into();
                send_socket_fill(&peer, contradictory.to_string()).await;
                assert_ignored(&mut peer);
                assert!(!registry.lock().unwrap().has_identity_conflict());
                assert_eq!(check_two(&peer, retired), proof);
            }
            if !retired {
                check_notice(true);
            }
            if conflict {
                send_socket_fill(&peer, contradictory.to_string()).await;
            }
        }
        if conflict {
            for after in 0..3 {
                disputed(&peer);
                assert_eq!(check_two(&peer, false), proof);
                if !retired {
                    check_notice(after == 0 && !before_binding);
                }
                if after == 0 && !before_binding {
                    consume_conflict(&mut peer).await;
                }
                if after == 1 {
                    send_socket_fill(&peer, frame.clone()).await;
                    assert_ignored(&mut peer);
                }
            }
        } else {
            assert!(publish_close(&sender, close).unwrap());
            let DataEvent::Data(Data::InstrumentClose(actual)) = output.try_recv().unwrap() else {
                panic!("expected the original close");
            };
            assert_eq!(actual, close);
            assert!(output.is_empty());
            assert!(barrier.lock().unwrap().requested().is_empty());
        }
        peer.shutdown().await;
    }
}

#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn recovered_owned_maker_cancel_preserves_cash_until_late_fill_is_covered() {
    use nautilus_common::messages::ExecutionEvent;

    let mut peer = ProofPeer::open_book_with("0.30", "0.00", "0.30", true).await;
    let mut order = OrderTestBuilder::new(OrderType::Limit)
        .trader_id(peer.private.emitter.trader_id())
        .strategy_id(peer.strategy_id)
        .instrument_id(peer.instrument_id)
        .client_order_id(peer.client_id)
        .side(OrderSide::Sell)
        .quantity(Quantity::from("0.30"))
        .price(Price::from("0.60"))
        .post_only(true)
        .build();
    order
        .apply(OrderEventAny::Accepted(OrderAccepted::new(
            order.trader_id(),
            order.strategy_id(),
            peer.instrument_id,
            peer.client_id,
            VENUE_ORDER.into(),
            peer.account_id,
            UUID4::new(),
            UnixNanos::from(2),
            UnixNanos::from(2),
            false,
        )))
        .unwrap();
    {
        let mut state = peer.private.state.lock().unwrap();
        state.restore(order);
        super::super::account::fixtures::seed_total(
            &mut state.ledger,
            Decimal::new(10_001, 4),
            UnixNanos::from(BALANCE_VENUE_NANOS),
        )
        .unwrap();
    }
    peer.set_fill("0.00", "0.30", "0.00");
    zero_position_economics(&peer);
    {
        let mut books = peer.books.lock().unwrap();
        books.orders["orders"][0]["book_side"] = "ask".into();
        books.orders["orders"][0]["outcome_side"] = "no".into();
    }

    settle_socket(&mut peer).await;
    recover_socket(&mut peer).await;
    peer.drain();
    assert_eq!(
        peer.emitted_account.as_ref().unwrap().balances[0]
            .free
            .as_decimal(),
        Decimal::new(8801, 4)
    );
    {
        let mut books = peer.books.lock().unwrap();
        books.orders["orders"][0]["status"] = "canceled".into();
        books.orders["orders"][0]["remaining_count_fp"] = "0.00".into();
        books.orders["orders"][0]["last_update_time"] = "2026-10-17T03:33:00Z".into();
    }

    let registry = Arc::clone(&peer.private.state.lock().unwrap().registry);
    let notices = peer.notices.clone();
    let socket = peer.ws.clone();
    let fill_at = "2026-10-17T03:31:30Z";
    let fill_timestamp: jiff::Timestamp = fill_at.parse().unwrap();
    let frame = fill_frame(
        &peer,
        TRADE,
        u64::try_from(fill_timestamp.as_second()).unwrap(),
    );
    let trade = peer.trade_id;
    peer.private
        .state
        .lock()
        .unwrap()
        .set_notice_gap(Some(Arc::new(move || {
            notices.send(frame.clone()).unwrap();
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
            loop {
                if let Some(notice) = registry.lock().unwrap().notices().get(&trade) {
                    assert_eq!(notice.order, Some(VENUE_ORDER.into()));
                    assert!(!notice.rest_covered);
                    break;
                }
                assert!(
                    std::time::Instant::now() < deadline,
                    "maker fill was not recorded"
                );
                std::thread::yield_now();
            }
            socket.with_producer_epoch(|_| ());
        })));

    let gap = recover_socket(&mut peer).await;
    assert!(!is_complete(&gap));
    assert!(notice_facts(&peer, TRADE).is_some());
    let events = peer.drain();
    assert!(
        !events
            .iter()
            .any(|event| matches!(event, ExecutionEvent::Order(_)))
    );
    assert!(
        events
            .iter()
            .any(|event| matches!(event, ExecutionEvent::Account(_)))
    );
    {
        let state = peer.private.state.lock().unwrap();
        assert!(state.orders[&peer.client_id].order.is_open());
        assert_eq!(state.ledger.working_amount().unwrap(), Decimal::new(12, 2));
        assert_eq!(state.ledger.unsettled_amount().unwrap(), Decimal::ZERO);
    }
    assert_eq!(
        peer.emitted_account.as_ref().unwrap().balances[0]
            .free
            .as_decimal(),
        Decimal::new(8801, 4)
    );

    peer.push_fill(TRADE, "0.10", fill_at);
    peer.set_fill("0.10", "0.00", "-0.10");
    {
        let mut books = peer.books.lock().unwrap();
        books.fills["fills"][0]["book_side"] = "ask".into();
        books.fills["fills"][0]["outcome_side"] = "no".into();
        books.fills["fills"][0]["is_taker"] = false.into();
        books.fills["fills"][0]["fee_cost"] = "0.0000".into();
    }
    recover_socket(&mut peer).await;
    let events = peer.drain();
    let orders: Vec<_> = events
        .iter()
        .filter_map(|event| match event {
            ExecutionEvent::Order(event) => Some(event),
            _ => None,
        })
        .collect();
    let [OrderEventAny::Filled(fill), OrderEventAny::Canceled(cancel)] = orders.as_slice() else {
        panic!("expected one maker fill followed by its cancellation: {orders:?}");
    };
    assert_eq!(fill.trade_id, trade);
    assert_eq!(fill.last_qty, Quantity::from("0.10"));
    assert_eq!(
        fill.liquidity_side,
        nautilus_model::enums::LiquiditySide::Maker
    );
    assert_eq!(cancel.client_order_id, peer.client_id);
    {
        let state = peer.private.state.lock().unwrap();
        assert_eq!(state.ledger.working_amount().unwrap(), Decimal::ZERO);
        assert_eq!(state.ledger.unsettled_amount().unwrap(), Decimal::new(4, 2));
    }
    assert_eq!(
        peer.emitted_account.as_ref().unwrap().balances[0]
            .free
            .as_decimal(),
        Decimal::new(9601, 4)
    );
    peer.shutdown().await;
}

/// REST `created_time` of T2, 2026-10-17T03:31:40Z. The live fills endpoint
/// starts at the historical cutoff, which is earlier than this instant.
const TRADE_TWO_CREATED_TS: i64 = 1_792_207_900;

fn query_min_ts(targets: &[String], path: &str) -> Option<i64> {
    targets.iter().rev().find_map(|target| {
        let (got, _) = target.split_once('?')?;
        if got != path {
            return None;
        }
        target.split(['?', '&']).find_map(|part| {
            part.strip_prefix("min_ts=")
                .and_then(|value| value.parse().ok())
        })
    })
}

fn exact_receipts(cache: &Rc<RefCell<Cache>>, client: &ClientOrderId) -> Vec<TradeId> {
    // `Cache::order` returns `OrderRef`, which derefs to the canonical `OrderAny`.
    cache
        .borrow()
        .order(client)
        .as_deref()
        .map(filled_trade_ids)
        .unwrap_or_default()
}

fn filled_trade_ids(order: &OrderAny) -> Vec<TradeId> {
    order
        .events()
        .iter()
        .filter_map(|event| match event {
            OrderEventAny::Filled(fill) => Some(fill.trade_id),
            _ => None,
        })
        .collect()
}

fn obligation_floor(peer: &ProofPeer) -> Option<UnixNanos> {
    peer.private
        .state
        .lock()
        .expect("private state")
        .registry
        .lock()
        .expect("fill registry")
        .obligation_floor()
}

fn stage_account(cache: &Rc<RefCell<Cache>>, event: &AccountState) {
    let mut cache = cache.borrow_mut();
    if cache.account(&event.account_id).is_some() {
        cache
            .update_account_state(event)
            .expect("cached account update");
    } else {
        cache
            .add_account(AccountAny::from(event.clone()))
            .expect("cached account");
    }
}

/// Parked worker. Usable admission, shipping intake, closed admission before dequeue.
///
/// This control does not call `finish`. Its queued frame is not another pass's decision.
/// Design:55. `ExecutionClient::is_connected`.
async fn piece5_companion_before_dequeue() {
    let mut peer = ProofPeer::open_fill_socket().await;
    settle_socket(&mut peer).await;
    let _ = recover_socket(&mut peer).await;
    let events = peer.drain();
    let counts = Counts {
        adapter: count_trade(&events, peer.trade_id),
        ..Counts::new()
    };
    let owner = Owner::new(&peer, &counts, true);
    let (_others, held) = split_held(events, peer.trade_id);
    owner.engine.borrow_mut().process(&held.expect("held T1"));
    let opened = finish_socket(&mut peer);
    let accepted = owner.read(&peer, peer.trade_id, is_complete(&opened.outcome), &counts);
    assert!(accepted.complete && accepted.ready, "{opened:?}");
    assert_eq!(accepted.state, Some(ApplicationState::Accepted));
    assert_eq!(accepted.manager, 1);
    assert_eq!(accepted.cache_trades, 1);

    let cache = Rc::new(RefCell::new(Cache::default()));
    stage_account(
        &cache,
        &peer.emitted_account.clone().expect("reported cash account"),
    );
    let client = admission_client(&peer, cache);
    assert!(
        passive_connected(&client),
        "usable admission before producer intake"
    );
    let targets = peer.http_targets.lock().expect("targets").len();
    peer.notices
        .send(fill_frame(&peer, TRADE_TWO, TRADE_TWO_TS))
        .expect("execution socket accepts T2");
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    loop {
        if notice_facts(&peer, TRADE_TWO).is_some() {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the execution socket did not record T2"
        );
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    // The handler holds the producer mutex across record and enqueue. Acquiring it
    // shows that enqueue has returned and the frame is still on the worker's receiver.
    peer.ws.with_producer_epoch(|_| ());
    let (version, _, covered, notice_ts) =
        notice_facts(&peer, TRADE_TWO).expect("T2 is retained before dequeue");
    assert_ne!(version, 0, "a producer record is never version zero");
    assert!(!covered, "recording T2 does not mark it covered");
    assert_eq!(notice_ts, UnixNanos::from(TRADE_TWO_TS * 1_000_000_000));
    assert!(
        !passive_connected(&client),
        "closed admission after the producer records T2 and before dequeue"
    );
    assert_eq!(owner.read(&peer, peer.trade_id, false, &counts).manager, 1);
    assert_eq!(peer.registry_state(TradeId::from(TRADE_TWO)), None);
    assert_eq!(
        peer.http_targets.lock().expect("targets").len(),
        targets,
        "the parked worker does not collect"
    );
    drop(client);
    drop(owner);
    peer.shutdown().await;
}

/// Piece 5 clause 2. T2 arrives on the execution socket after T1 was validated.
///
/// The companion control parks the worker and reads `ExecutionClient::is_connected`
/// around the shipping intake. The gap control releases the worker onto that
/// socket's receiver. The stop ordering is a separate test. Design:55, Design:144.
async fn piece5_later_partial_body() {
    piece5_companion_before_dequeue().await;

    let mut peer = ProofPeer::open_fill_socket().await;
    settle_socket(&mut peer).await;
    let _outcome = recover_socket(&mut peer).await;
    let events = peer.drain();
    let counts = Counts {
        adapter: count_trade(&events, peer.trade_id),
        ..Counts::new()
    };
    let owner = Owner::new(&peer, &counts, true);
    let (_others, held) = split_held(events, peer.trade_id);
    owner.engine.borrow_mut().process(&held.expect("held T1"));
    let opened = finish_socket(&mut peer);
    let accepted = owner.read(&peer, peer.trade_id, is_complete(&opened.outcome), &counts);
    assert!(accepted.complete && accepted.ready, "{opened:?}");
    assert_eq!(accepted.state, Some(ApplicationState::Accepted));
    assert_eq!(accepted.manager, 1);
    assert_eq!(accepted.cache_trades, 1);
    assert!(accepted.attempt.is_none());
    let window = peer.private.state.lock().expect("private state").start;
    let account_cache = Rc::new(RefCell::new(Cache::default()));
    stage_account(
        &account_cache,
        &peer.emitted_account.clone().expect("reported cash account"),
    );
    let mut client = admission_client(&peer, Rc::clone(&account_cache));
    client.install_account_watch();
    assert!(
        passive_connected(&client),
        "Open after T1 is usable admission on this client"
    );

    let notices = peer.notices.clone();
    let registry = Arc::clone(&peer.private.state.lock().expect("private state").registry);
    let socket = peer.ws.clone();
    let frame = fill_frame(&peer, TRADE_TWO, TRADE_TWO_TS);
    peer.private
        .state
        .lock()
        .expect("private state")
        .set_notice_gap(Some(std::sync::Arc::new(move || {
            // Private state is held here. `ExecutionClient::is_connected` would lock it again.
            // The companion control reads the getter while the worker is parked.
            notices
                .send(frame.clone())
                .expect("execution socket accepts T2");
            let trade = TradeId::from(TRADE_TWO);
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
            loop {
                let recorded = {
                    let registry = registry.lock().expect("fill registry");
                    registry
                        .notices()
                        .get(&trade)
                        .map(|notice| (notice.version, notice.rest_covered))
                };
                if let Some((version, covered)) = recorded {
                    assert_ne!(version, 0, "a producer record is never version zero");
                    assert!(!covered, "recording T2 does not mark it covered");
                    break;
                }
                assert!(
                    std::time::Instant::now() < deadline,
                    "the execution socket did not record T2"
                );
                std::thread::sleep(std::time::Duration::from_millis(10));
            }
            // Enqueue has returned. The frame is on this socket's receiver for commit.
            socket.with_producer_epoch(|_| ());
        })));

    let gap = recover_socket(&mut peer).await;
    let gap_events = {
        let mut events = Vec::new();
        while let Ok(event) = peer.emitted.try_recv() {
            events.push(event);
        }
        events
    };
    let gap_reading = owner.read(&peer, peer.trade_id, is_complete(&gap), &counts);
    let (version, _, covered, notice_ts) =
        notice_facts(&peer, TRADE_TWO).expect("T2 stays retained");
    assert!(
        !passive_connected(&client),
        "the gap decision is closed admission"
    );
    assert!(
        !gap_reading.complete && !gap_reading.ready,
        "T2 after validation keeps P closed: {gap:?}"
    );
    assert_eq!(gap_reading.state, Some(ApplicationState::Accepted));
    assert_eq!(gap_reading.manager, 1, "raw total stays one");
    assert_eq!(gap_reading.cache_trades, 1);
    assert!(gap_reading.attempt.is_none());
    // T1's bound row keeps the lookback pinned when it was accepted. The active
    // floor is T2's uncovered notice, read below, not an empty Accepted field.
    assert_eq!(peer.registry_state(TradeId::from(TRADE_TWO)), None);
    assert_eq!(count_trade(&gap_events, TradeId::from(TRADE_TWO)), 0);
    assert_eq!(count_trade(&gap_events, peer.trade_id), 0);
    assert_ne!(version, 0);
    assert!(!covered, "the dequeued notice is not covered");
    assert_eq!(
        notice_ts,
        UnixNanos::from(TRADE_TWO_TS * 1_000_000_000),
        "the inclusive floor is T2's own time"
    );
    assert_eq!(
        peer.private.state.lock().expect("private state").start,
        window,
        "the closed decision does not advance the window"
    );
    assert!(obligation_floor(&peer).is_some());

    // Driver omission schedule. This return belongs to this invocation, not to the
    // same-client reconnect test. The socket and this receiver stay in place.
    {
        let mut state = peer.private.state.lock().expect("private state");
        state.start = UnixNanos::from(YEAR_2100);
    }
    let targets_before = peer.http_targets.lock().expect("targets").len();
    let lagged = recover_socket(&mut peer).await;
    let lagged_events = {
        let mut events = Vec::new();
        while let Ok(event) = peer.emitted.try_recv() {
            events.push(event);
        }
        events
    };
    let lagged_reading = owner.read(&peer, peer.trade_id, is_complete(&lagged), &counts);
    let (lag_version, _, lag_covered, _) =
        notice_facts(&peer, TRADE_TWO).expect("the floor survives the omission");
    let targets = peer.http_targets.lock().expect("targets").clone();
    let fresh = &targets[targets_before..];
    // Orders and historical fills use the rewound window. Live fills are
    // clamped to the historical cutoff in snapshot.rs, which stays before
    // T2's REST created_time. A year-2100 start would miss all three.
    let orders_min = query_min_ts(fresh, "/portfolio/orders");
    let live_min = query_min_ts(fresh, "/portfolio/fills");
    let historical_min = query_min_ts(fresh, "/historical/fills");
    assert!(
        !lagged_reading.complete && !lagged_reading.ready,
        "a lagging read that omits T2 stays closed: {lagged:?}"
    );
    assert_eq!(lagged_reading.state, Some(ApplicationState::Accepted));
    assert_eq!(lagged_reading.manager, 1);
    assert_eq!(lagged_reading.cache_trades, 1);
    assert_eq!(count_trade(&lagged_events, TradeId::from(TRADE_TWO)), 0);
    assert_eq!(peer.registry_state(TradeId::from(TRADE_TWO)), None);
    assert_ne!(
        lag_version, 0,
        "a sequence-zero record is not the validated version"
    );
    assert!(!lag_covered, "the omission does not cover T2");
    let start = peer.private.state.lock().expect("private state").start;
    assert!(
        start <= notice_ts,
        "the effective fill-query start includes T2: {start:?} vs {notice_ts:?}"
    );
    let notice_seconds = i64::try_from(TRADE_TWO_TS).unwrap();
    let orders_min = orders_min.expect("the scoped order query was issued");
    let live_min = live_min.expect("the scoped fill query was issued");
    let historical_min = historical_min.expect("the historical fill query was issued");
    assert!(
        orders_min <= notice_seconds && historical_min <= notice_seconds,
        "the rewound window includes T2: orders {orders_min} historical {historical_min} start {start:?}"
    );
    assert!(
        live_min <= TRADE_TWO_CREATED_TS,
        "the live fill query includes T2's REST time: {live_min}"
    );
    assert!(
        orders_min < 4_000_000_000 && live_min < 4_000_000_000 && historical_min < 4_000_000_000,
        "a lost floor would query from year 2100"
    );
    assert!(
        !passive_connected(&client),
        "after the lagging collection the same client's passive getter is false"
    );

    {
        let mut books = peer.books.lock().expect("books");
        books.orders["orders"][0]["fill_count_fp"] = "2.00".into();
        books.orders["orders"][0]["remaining_count_fp"] = "0.00".into();
        books.positions["market_positions"][0]["position_fp"] = "2.00".into();
        let mut second = books.fills["fills"][0].clone();
        second["fill_id"] = TRADE_TWO.into();
        second["trade_id"] = TRADE_TWO.into();
        second["order_id"] = VENUE_ORDER.into();
        second["count_fp"] = "1.00".into();
        second["created_time"] = "2026-10-17T03:31:40Z".into();
        books.fills["fills"].as_array_mut().unwrap().push(second);
    }
    let covered = recover_socket(&mut peer).await;
    let more = peer.drain();
    let t2 = TradeId::from(TRADE_TWO);
    assert_eq!(count_trade(&more, peer.trade_id), 0, "T1 is not sent again");
    assert_eq!(count_trade(&more, t2), 1, "T2 is the one new emission");
    let (_others, t2_held) = split_held(more, t2);
    let t2_held = t2_held.expect("held T2");
    let t2_event = match &t2_held {
        OrderEventAny::Filled(fill) => fill.event_id,
        _ => panic!("held T2 is OrderFilled"),
    };
    let held_reading = owner.read(&peer, t2, is_complete(&covered), &counts);
    assert!(
        !held_reading.complete && !held_reading.ready,
        "the held T2 keeps the pass closed: {covered:?}"
    );
    assert!(
        !passive_connected(&client),
        "held T2 is closed admission on this client"
    );
    assert_eq!(held_reading.state, Some(ApplicationState::Pending));
    assert_eq!(held_reading.attempt, Some(t2_event));
    assert!(held_reading.lookback.is_some(), "T2 lookback stays pinned");
    assert_eq!(held_reading.manager, 1);
    assert_eq!(held_reading.cache_trades, 1);
    assert_eq!(
        peer.registry_state(peer.trade_id),
        Some(ApplicationState::Accepted)
    );
    if let Some(account) = peer.emitted_account.clone() {
        stage_account(&account_cache, &account);
    }
    owner.engine.borrow_mut().process(&t2_held);
    let opened = finish_socket(&mut peer);
    let end = owner.read(&peer, t2, is_complete(&opened.outcome), &counts);
    assert!(
        end.complete && end.ready,
        "the covering worker decision opens: {opened:?}"
    );
    assert!(
        passive_connected(&client),
        "Open after both receipts is usable admission on this client"
    );
    assert_eq!(end.state, Some(ApplicationState::Accepted));
    assert_eq!(
        peer.registry_state(peer.trade_id),
        Some(ApplicationState::Accepted)
    );
    assert_eq!(end.manager, 2);
    assert!(end.attempt.is_none());
    assert!(
        obligation_floor(&peer).is_none(),
        "the active fill floor is discharged"
    );
    let cached = owner.cache.borrow().order(&peer.client_id).unwrap().clone();
    let trades = filled_trade_ids(&cached);
    assert_eq!(trades, vec![peer.trade_id, t2]);

    let targets = http_len(&peer);
    peer.notices
        .send(fill_frame(&peer, TRADE_TWO, TRADE_TWO_TS))
        .unwrap();
    wait_queued(&peer, 1).await;
    assert!(peer.private.ready.load(Ordering::Acquire));
    assert!(notice_facts(&peer, TRADE_TWO).is_none());
    assert!(obligation_floor(&peer).is_none());
    let replay = peer.ws_events.try_recv().unwrap();
    assert!(matches!(
        replay,
        PrivateEvent::Notice(ExecutionNotice::Ignored)
    ));
    assert_eq!(http_len(&peer), targets);
    assert!(peer.emitted.is_empty());
    assert_eq!(owner.read(&peer, t2, true, &counts).manager, 2);
    assert!(passive_connected(&client));
    client.release_account_watch();
    drop(client);
    drop(owner);
    peer.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn piece5_later_partial_arrives_before_retirement() {
    let handle = tokio::runtime::Handle::current();
    let joined = std::thread::spawn(move || {
        let local = tokio::task::LocalSet::new();
        handle.block_on(local.run_until(piece5_later_partial_body()))
    })
    .join();
    joined.expect("later partial schedule");
}

fn take_account(peer: &mut ProofPeer) -> AccountState {
    take_account_and_fills(peer, TradeId::from(TRADE)).0
}

/// Last reported `AccountState` on this pass, plus raw `OrderFilled` events
/// still queued for `trade`. Counting here is the emission, before
/// `ExecutionEngine::process` and `OrderManager::handle_event`.
fn take_account_and_fills(peer: &mut ProofPeer, trade: TradeId) -> (AccountState, u64) {
    let mut found = None;
    let mut fills = 0u64;
    while let Ok(event) = peer.emitted.try_recv() {
        match event {
            nautilus_common::messages::ExecutionEvent::Account(state) => found = Some(state),
            nautilus_common::messages::ExecutionEvent::Order(OrderEventAny::Filled(fill))
                if fill.trade_id == trade =>
            {
                fills += 1;
            }
            _ => {}
        }
    }
    (found.expect("the worker enqueued the Cash account"), fills)
}

fn session_info(session: &str) -> nautilus_core::Params {
    nautilus_core::Params::new(
        [(
            "kalshi_session".to_owned(),
            serde_json::Value::String(session.to_owned()),
        )]
        .into(),
    )
}

fn arm_worker(peer: &mut ProofPeer, release: bool) {
    let generation = {
        let mut state = peer.private.state.lock().expect("private state");
        let generation = state.install_worker_generation();
        state.note_worker_spawned();
        if release {
            state.release_worker_generation();
        }
        state.start = UnixNanos::from(9_000_000_000);
        assert!(
            state.worker_installed(),
            "this pass's generation has a spawned worker"
        );
        generation
    };
    // The proof driver is this worker. Capture the generation at arm time so a
    // later cancellation cannot restamp the pass from the shared counter.
    // Design:102.
    peer.private.spawned_generation = generation;
}

fn older_balance(account_id: AccountId, session: &str) -> AccountState {
    AccountState::new(
        account_id,
        AccountType::Cash,
        vec![AccountBalance::new(
            Money::new(90.0, Currency::USD()),
            Money::zero(Currency::USD()),
            Money::new(90.0, Currency::USD()),
        )],
        Vec::new(),
        true,
        nautilus_core::UUID4::new(),
        UnixNanos::from(50),
        UnixNanos::from(50),
        Some(Currency::USD()),
    )
    .with_info(Some(session_info(session)))
}

/// Accept T, then leave the next populated pass in `release`'s generation.
async fn piece5_accepted_pass(release: bool) -> (ProofPeer, Owner, Counts, AccountState, String) {
    let mut peer = ProofPeer::open().await;
    settle_socket(&mut peer).await;
    let _outcome = recover_socket(&mut peer).await;
    let events = peer.drain();
    let counts = Counts {
        adapter: count_trade(&events, peer.trade_id),
        ..Counts::new()
    };
    let owner = Owner::new(&peer, &counts, true);
    let (_others, held) = split_held(events, peer.trade_id);
    owner.engine.borrow_mut().process(&held.expect("held T"));
    let setup = finish_socket(&mut peer);
    let accepted = owner.read(&peer, peer.trade_id, is_complete(&setup.outcome), &counts);
    assert!(accepted.complete && accepted.ready, "{setup:?}");
    assert_eq!(accepted.state, Some(ApplicationState::Accepted));
    assert_eq!(accepted.manager, 1);
    assert_eq!(accepted.cache_trades, 1);

    arm_worker(&mut peer, release);
    install_worker_wake(&peer);
    let session = peer
        .private
        .state
        .lock()
        .expect("private state")
        .session
        .clone();
    let held_pass = recover_socket(&mut peer).await;
    let due = take_account(&mut peer);
    assert_eq!(due.account_id, peer.account_id);
    assert_eq!(due.ts_event, UnixNanos::from(BALANCE_VENUE_NANOS));
    assert_eq!(
        due.info
            .as_ref()
            .and_then(|info| info.get("kalshi_session"))
            .and_then(|value| value.as_str()),
        Some(session.as_str())
    );
    assert!(
        !is_complete(&held_pass),
        "the due Cash mark keeps this pass closed: {held_pass:?}"
    );
    let reading = owner.read(&peer, peer.trade_id, false, &counts);
    assert_eq!(reading.state, Some(ApplicationState::Accepted));
    assert!(reading.attempt.is_none());
    assert_eq!(reading.manager, 1);
    assert_eq!(reading.cache_trades, 1);
    assert!(obligation_floor(&peer).is_none());
    (peer, owner, counts, due, session)
}

/// Piece 5 clause 1. Two passes, each kept in the generation that created it.
///
/// The released worker rechecks E1 on an ordinary tick. `Portfolio::update_account`
/// publishes `events.account.<account_id>` into the installed
/// `msgbus::subscribe_account_state` watch. The startup pass is a different client.
/// Design:99. `AccountState`. `PrivateStreamCommand::Application`.
#[tokio::test(flavor = "current_thread")]
async fn piece5_due_account_mark_gates_the_same_pass() {
    piece5_released_worker_holds_cash_across_a_tick().await;
    piece5_startup_release_opens_its_own_pass().await;
}

async fn piece5_released_worker_holds_cash_across_a_tick() {
    let (mut peer, owner, counts, due, session) = piece5_accepted_pass(true).await;
    let prior = peer.private.state.lock().expect("private state").start;
    // One Cache: the engine, OrderManager, Portfolio, the account watch, and
    // ExecutionClient::is_connected. Nautilus structure sections 2, 3 and 5.
    let cache = Rc::clone(&owner.cache);
    let mut client = admission_client(&peer, Rc::clone(&cache));
    client.install_account_watch();
    assert!(
        peer.private
            .state
            .lock()
            .expect("private state")
            .worker_installed()
    );
    assert!(
        !passive_connected(&client),
        "E1 is closed admission before the owner applies it"
    );

    drain_socket_controls(&mut peer.ws_events);
    let targets = peer.http_targets.lock().expect("targets").len();
    let tick_reads = peer.private.refresh_needs_rest(&mut peer.ws_events).await;
    assert!(
        !tick_reads,
        "an ordinary tick does not recollect while E1 is the only obligation"
    );
    let after_tick = finish_socket(&mut peer);
    assert_eq!(after_tick.continuation, PassContinuation::Waiting);
    assert!(!is_complete(&after_tick.outcome), "{after_tick:?}");
    assert_eq!(
        peer.http_targets.lock().expect("targets").len(),
        targets,
        "the tick does not start a replacement collection"
    );
    assert!(
        peer.emitted.try_recv().is_err(),
        "the tick does not republish Cash"
    );
    let tick_reading = owner.read(&peer, peer.trade_id, false, &counts);
    assert_eq!(tick_reading.state, Some(ApplicationState::Accepted));
    assert_eq!(tick_reading.manager, 1);
    assert_eq!(tick_reading.cache_trades, 1);
    assert_eq!(
        exact_receipts(&owner.cache, &peer.client_id),
        vec![peer.trade_id],
        "the held boundary reads A's OrderFilled from the shared Cache"
    );
    assert_eq!(
        peer.private.state.lock().expect("private state").start,
        prior,
        "the window stays at its prior value"
    );
    assert!(
        !passive_connected(&client),
        "the tick leaves admission closed"
    );

    let older = older_balance(peer.account_id, &session);
    assert_ne!(older.event_id, due.event_id);
    let mut portfolio = portfolio_on(&cache);
    stage_account(&cache, &older);
    let requeue = peer.command_sender.clone();
    let private = &peer.private;
    let requests = &mut peer.requests;
    let events = &mut peer.ws_events;
    portfolio.update_account(&older);
    let old = drive_wakes(private, requests, events, &requeue, 1);
    assert!(!private.ready.load(Ordering::Acquire));
    assert!(!passive_connected(&client));
    assert_eq!(peer.http_targets.lock().expect("targets").len(), targets);
    portfolio.update_account(&due);
    let current = drive_wakes(private, requests, events, &requeue, 1);
    let finished = [&old[0], &current[0]];
    assert_eq!(finished[0].continuation, PassContinuation::Waiting);
    assert!(!is_complete(&finished[0].outcome), "{:?}", finished[0]);
    assert_eq!(finished[1].continuation, PassContinuation::Settled);
    let end = owner.read(
        &peer,
        peer.trade_id,
        is_complete(&finished[1].outcome),
        &counts,
    );
    assert!(
        end.complete && end.ready,
        "E1 opens this same P: {:?}",
        finished[1]
    );
    assert!(
        passive_connected(&client),
        "Open is usable admission after the guards drop"
    );
    assert_eq!(end.state, Some(ApplicationState::Accepted));
    assert!(end.attempt.is_none());
    assert_eq!(end.manager, 1);
    assert_eq!(end.cache_trades, 1);
    assert_eq!(
        exact_receipts(&owner.cache, &peer.client_id),
        vec![peer.trade_id],
        "Open reads the same Cache::order(A).events() receipt"
    );
    assert!(obligation_floor(&peer).is_none(), "no active fill lookback");
    assert_eq!(
        peer.private.state.lock().expect("private state").session,
        session,
        "the pass stays in its original session"
    );
    assert!(
        peer.private
            .state
            .lock()
            .expect("private state")
            .worker_installed(),
        "the open decision is still this generation"
    );
    assert_ne!(
        peer.private.state.lock().expect("private state").start,
        prior,
        "the open decision commits a distinguishable window"
    );
    assert_eq!(
        peer.http_targets.lock().expect("targets").len(),
        targets,
        "the wake does not collect REST again"
    );
    assert!(
        peer.emitted.try_recv().is_err(),
        "the wake does not republish Cash"
    );
    client.release_account_watch();
    drop(portfolio);
    drop(client);
    drop(owner);
    peer.shutdown().await;
}

async fn piece5_startup_release_opens_its_own_pass() {
    let (mut peer, owner, counts, due, session) = piece5_accepted_pass(false).await;
    let prior = peer.private.state.lock().expect("private state").start;
    // Same shared Cache as the released-worker pass. The held reading is taken
    // before this installation is released.
    let cache = Rc::clone(&owner.cache);
    let mut client = admission_client(&peer, Rc::clone(&cache));
    client.install_account_watch();
    assert!(
        !peer
            .private
            .state
            .lock()
            .expect("private state")
            .bootstrap_released(),
        "this installation's release is still pending"
    );
    assert!(!passive_connected(&client));
    let targets = peer.http_targets.lock().expect("targets").len();
    let mut portfolio = portfolio_on(&cache);
    stage_account(&cache, &due);
    let command = peer.command_sender.clone();
    let state = Arc::clone(&peer.private.state);
    // The first wake is the installed watch. Release stays pending, so that
    // continuation stays on this pass. The second wake is this installation's
    // own release. Design:99. `PrivateStreamCommand::Application`.
    // Each driver borrow ends before the held reading so `owner.read` can
    // borrow the same peer.
    let first = {
        let private = &peer.private;
        let requests = &mut peer.requests;
        let events = &mut peer.ws_events;
        let requeue = command.clone();
        std::thread::scope(|scope| {
            let worker = scope.spawn(|| drive_wakes(private, requests, events, &requeue, 1));
            portfolio.update_account(&due);
            worker.join().expect("startup driver")
        })
    };
    let pending_now = peer.private.state.lock().expect("private state").start;
    assert!(
        !passive_connected(&client),
        "the matching mark with this installation's release still pending is closed admission"
    );
    let pending = owner.read(&peer, peer.trade_id, false, &counts);
    assert_eq!(pending.state, Some(ApplicationState::Accepted));
    assert_eq!(pending.manager, 1);
    assert_eq!(pending.cache_trades, 1);
    assert_eq!(
        exact_receipts(&owner.cache, &peer.client_id),
        vec![peer.trade_id],
        "the held reading is taken before this installation is released"
    );
    let finished_open = {
        let private = &peer.private;
        let requests = &mut peer.requests;
        let events = &mut peer.ws_events;
        let requeue = command.clone();
        std::thread::scope(|scope| {
            let worker = scope.spawn(|| drive_wakes(private, requests, events, &requeue, 1));
            {
                let mut state = state.lock().expect("private state");
                assert!(state.worker_installed());
                state.release_worker_generation();
            }
            command
                .send(PrivateStreamCommand::Application)
                .expect("release wake");
            worker.join().expect("startup driver")
        })
    };
    let mut finished = first;
    finished.extend(finished_open);
    assert_eq!(
        pending_now, prior,
        "the pending decision does not commit the window"
    );
    assert_eq!(finished[0].continuation, PassContinuation::Waiting);
    assert!(
        !is_complete(&finished[0].outcome),
        "the matching mark with release pending stays closed: {:?}",
        finished[0]
    );
    assert_eq!(finished[1].continuation, PassContinuation::Settled);
    let end = owner.read(
        &peer,
        peer.trade_id,
        is_complete(&finished[1].outcome),
        &counts,
    );
    assert!(
        end.complete && end.ready,
        "this installation's release opens its own pass: {:?}",
        finished[1]
    );
    assert!(
        passive_connected(&client),
        "startup Open is usable admission after the guards drop"
    );
    assert_eq!(end.manager, 1);
    assert_eq!(end.cache_trades, 1);
    assert_eq!(
        exact_receipts(&owner.cache, &peer.client_id),
        vec![peer.trade_id],
        "startup Open reads Cache::order(A).events() on the shared Cache"
    );
    assert_eq!(end.state, Some(ApplicationState::Accepted));
    assert!(obligation_floor(&peer).is_none());
    assert_eq!(
        peer.private.state.lock().expect("private state").session,
        session
    );
    assert_ne!(
        peer.private.state.lock().expect("private state").start,
        prior
    );
    assert_eq!(peer.http_targets.lock().expect("targets").len(), targets);
    client.release_account_watch();
    drop(portfolio);
    drop(client);
    drop(owner);
    peer.shutdown().await;
}

fn push_sibling_order(peer: &ProofPeer) {
    let mut books = peer.books.lock().expect("books");
    let mut row = books.orders["orders"][0].clone();
    row["client_order_id"] = "client-b".into();
    row["order_id"] = "order-b".into();
    row["fill_count_fp"] = "0.00".into();
    row["remaining_count_fp"] = "1.00".into();
    row["initial_count_fp"] = "1.00".into();
    row["yes_price_dollars"] = "0.600000".into();
    row["no_price_dollars"] = "0.400000".into();
    row["status"] = "resting".into();
    books.orders["orders"].as_array_mut().unwrap().push(row);
}

fn resolve_sibling_row(peer: &ProofPeer, amend: bool) {
    let mut books = peer.books.lock().expect("books");
    let orders = books.orders["orders"].as_array_mut().unwrap();
    let row = orders
        .iter_mut()
        .find(|row| row["order_id"] == "order-b")
        .expect("sibling order");
    row["last_update_time"] = "2026-10-17T04:00:00Z".into();
    if amend {
        row["yes_price_dollars"] = "0.550000".into();
        row["no_price_dollars"] = "0.450000".into();
    } else {
        row["status"] = "canceled".into();
        row["remaining_count_fp"] = "0.00".into();
    }
}

/// Piece 5 clause 3. A claim in the finish gap closes P. Resolution does not reopen it.
///
/// The amend witness is the worker's `OrderUpdated` through `ExecutionEngine::process`
/// and `Cache::order`. Cancel uses the same claim path and `OrderCanceled`.
async fn piece5_mutation_gap(amend: bool) {
    let mut peer = ProofPeer::open().await;
    let client_b = restore_sibling(&peer, "client-b", "order-b", "1.00");
    push_sibling_order(&peer);
    settle_socket(&mut peer).await;
    let outcome = recover_socket(&mut peer).await;
    let events = peer.drain();
    let counts = Counts {
        adapter: count_trade(&events, peer.trade_id),
        ..Counts::new()
    };
    let owner = Owner::new(&peer, &counts, true);
    install_sibling(&owner, &peer, client_b, "order-b", "1.00");
    let (_others, held) = split_held(events, peer.trade_id);
    owner.engine.borrow_mut().process(&held.expect("held T"));
    let setup = finish_socket(&mut peer);
    let accepted = owner.read(&peer, peer.trade_id, is_complete(&setup.outcome), &counts);
    assert!(accepted.complete && accepted.ready, "{setup:?}");
    assert!(
        !peer
            .private
            .state
            .lock()
            .expect("private state")
            .has_retained_pass(),
        "the next pass has no older retained pass"
    );
    let window = peer.private.state.lock().expect("private state").start;
    let _ = outcome;
    let account_cache = Rc::new(RefCell::new(Cache::default()));
    let mut client = admission_client(&peer, Rc::clone(&account_cache));
    // Generation zero is not an installed worker, so the watch records without waiting.
    client.install_account_watch();

    let held_claim: Arc<Mutex<Option<super::super::mutation::Mutation>>> =
        Arc::new(Mutex::new(None));
    let held_hook = Arc::clone(&held_claim);
    let revision_before = peer
        .private
        .state
        .lock()
        .expect("private state")
        .mutation_revision();
    let state = Arc::clone(&peer.private.state);
    let ready_flag = Arc::clone(&peer.private.ready);
    let ws = peer.ws.clone();
    let refresh = peer.command_sender.clone();
    let definitions = Arc::clone(&peer.private.definitions);
    let instrument_id = peer.instrument_id;
    let account_id = peer.account_id;
    let trader = peer.private.emitter.trader_id();
    let api_key_id = peer.transport.api_key_id.clone();
    let private_key = peer.transport.private_key.clone();
    let base_url_http = peer.transport.base_url_http.clone();
    let base_url_ws = peer.transport.base_url_ws.clone();
    let claimed = client_b;
    peer.private
        .state
        .lock()
        .expect("private state")
        .set_commit_gap(Some(std::sync::Arc::new(move || {
            // The gap runs after the private guard drops. This is the owner's
            // `prepare_change`, held undispatched so Drop cannot reject it.
            // Design:64. KNOWLEDGE sections 2 and 4.
            let cached = {
                let state = state.lock().expect("private state");
                state
                    .orders
                    .get(&claimed)
                    .expect("recovered sibling")
                    .order
                    .clone()
            };
            let definition = definitions
                .read()
                .expect("definitions")
                .get(&instrument_id)
                .expect("definition")
                .clone();
            let cache = Rc::new(RefCell::new(Cache::default()));
            cache
                .borrow_mut()
                .add_instrument(definition.into())
                .expect("cached instrument");
            let config = crate::config::KalshiExecutionClientConfig {
                account_id,
                api_key_id: api_key_id.clone(),
                private_key: private_key.clone(),
                base_url_http: base_url_http.clone(),
                base_url_ws: base_url_ws.clone(),
                exchange_index: 3,
                ws_timeout_secs: 15,
                ..Default::default()
            };
            let core = nautilus_live::ExecutionClientCore::new(
                trader,
                "KALSHI".into(),
                *crate::common::consts::KALSHI_VENUE,
                nautilus_model::enums::OmsType::Netting,
                account_id,
                AccountType::Cash,
                Some(Currency::USD()),
                Rc::clone(&cache),
            );
            let mut claim_client =
                super::super::KalshiExecutionClient::new(core, config, Rc::clone(&cache).into())
                    .expect("claim client");
            claim_client.private = Arc::clone(&state);
            claim_client.ready = Arc::clone(&ready_flag);
            claim_client.ws_client = Some(ws.clone());
            claim_client.refresh = Some(refresh.clone());
            claim_client.core.set_connected();
            claim_client.core.set_started();
            let command_id = nautilus_core::UUID4::new();
            let command = if amend {
                super::super::mutation::Command::Modify(
                    nautilus_common::messages::execution::ModifyOrder::new(
                        cached.trader_id(),
                        None,
                        cached.strategy_id(),
                        cached.instrument_id(),
                        claimed,
                        cached.venue_order_id(),
                        Some(Quantity::from("1.00")),
                        Some(Price::from("0.550000")),
                        None,
                        command_id,
                        UnixNanos::from(3),
                        None,
                        None,
                    ),
                )
            } else {
                super::super::mutation::Command::Cancel(
                    nautilus_common::messages::execution::CancelOrder::new(
                        cached.trader_id(),
                        None,
                        cached.strategy_id(),
                        cached.instrument_id(),
                        claimed,
                        cached.venue_order_id(),
                        command_id,
                        UnixNanos::from(3),
                        None,
                        None,
                    ),
                )
            };
            let mutation = claim_client
                .prepare_change(&command, &cached)
                .expect("owner claims the change before dispatch");
            {
                let state = state.lock().expect("private state");
                let pending = state
                    .mutations
                    .get(&claimed)
                    .expect("the claim is installed");
                assert!(!pending.dispatched, "dispatch has not masked the claim");
                assert!(
                    state.mutation_revision() > revision_before,
                    "the claim invalidates this pass"
                );
            }
            assert!(
                !ready_flag.load(Ordering::Acquire),
                "prepare_change closes the grant before it returns"
            );
            *held_hook.lock().expect("held claim") = Some(mutation);
        })));

    let gap = recover_socket(&mut peer).await;
    let due = take_account(&mut peer);
    let gap_finish = finish_socket(&mut peer);
    let gap_reading = owner.read(&peer, peer.trade_id, is_complete(&gap), &counts);
    let pending = {
        let state = peer.private.state.lock().expect("private state");
        state
            .mutations
            .get(&client_b)
            .map(|pending| pending.dispatched)
    };
    assert!(
        !gap_reading.complete && !gap_reading.ready,
        "the undispatched claim keeps P closed: {gap:?} {gap_finish:?}"
    );
    assert_eq!(gap_finish.continuation, PassContinuation::NeedsVenue);
    assert_eq!(pending, Some(false), "dispatch has not masked the claim");
    assert_eq!(gap_reading.state, Some(ApplicationState::Accepted));
    assert!(gap_reading.attempt.is_none());
    assert_eq!(gap_reading.manager, 1);
    assert_eq!(gap_reading.cache_trades, 1);
    assert_eq!(
        owner
            .cache
            .borrow()
            .order(&client_b)
            .unwrap()
            .trade_ids()
            .len(),
        0
    );
    assert_eq!(
        peer.private.state.lock().expect("private state").start,
        window
    );
    assert!(obligation_floor(&peer).is_none());
    assert!(
        held_claim.lock().expect("held claim").is_some(),
        "the undispatched claim stays alive across the closed decision"
    );
    assert!(
        !passive_connected(&client),
        "the gap decision is closed admission"
    );

    stage_account(&account_cache, &due);
    portfolio_on(&account_cache).update_account(&due);
    let observed = finish_socket(&mut peer);
    let observed_reading = owner.read(
        &peer,
        peer.trade_id,
        is_complete(&observed.outcome),
        &counts,
    );
    assert_eq!(observed.continuation, PassContinuation::NeedsVenue);
    assert!(
        !observed_reading.complete && !observed_reading.ready,
        "a saved successful result cannot reopen admission"
    );
    assert!(
        !passive_connected(&client),
        "observing the due account does not grant over the undispatched claim"
    );
    assert_eq!(observed_reading.manager, 1);
    assert_eq!(observed_reading.state, Some(ApplicationState::Accepted));

    resolve_sibling_row(&peer, amend);
    let mutation = held_claim
        .lock()
        .expect("held claim")
        .take()
        .expect("the owner still holds the undispatched claim");
    {
        let mut state = peer.private.state.lock().expect("private state");
        let terms = amend.then_some((Quantity::from("1.00"), Price::from("0.550000")));
        mutation
            .mark_dispatched(&mut state, terms)
            .expect("dispatch");
    }
    if amend {
        // `mark_dispatched` stores the live order time as `started`. `covered`
        // then requires the fresh order's source time to reach the acknowledgement.
        // The REST row below is 2026-10-17T04:00:00Z, which is after the recovered
        // 03:32 source and is the time the covering plan will carry. Wall-clock
        // "now" is later than that plan, so the claim would stay uncovered.
        // KNOWLEDGE sections 2 and 4: confirmation is the returning order event.
        let ack_ms = 1_792_209_600_000i64;
        mutation
            .acknowledge(
                "order-b",
                &crate::http::models::Field::Value("client-b".to_owned()),
                ack_ms,
                Some(crate::http::models::FixedPoint(Decimal::new(100, 2))),
            )
            .expect("acknowledgement");
    }
    let resolved = finish_socket(&mut peer);
    let resolved_reading = owner.read(
        &peer,
        peer.trade_id,
        is_complete(&resolved.outcome),
        &counts,
    );
    assert_eq!(resolved.continuation, PassContinuation::NeedsVenue);
    assert!(
        !resolved_reading.complete && !resolved_reading.ready,
        "resolution alone cannot grant: {resolved:?}"
    );
    assert!(
        !passive_connected(&client),
        "resolution alone leaves admission closed"
    );
    assert_eq!(resolved_reading.state, Some(ApplicationState::Accepted));
    assert_eq!(resolved_reading.manager, 1);
    assert_eq!(
        peer.private.state.lock().expect("private state").start,
        window
    );

    let fresh = recover_socket(&mut peer).await;
    let fresh_events = peer.drain();
    if let Some(account) = peer.emitted_account.clone() {
        stage_account(&account_cache, &account);
        portfolio_on(&account_cache).update_account(&account);
    }
    assert_eq!(count_trade(&fresh_events, peer.trade_id), 0);
    let mut saw_confirmation = false;
    for event in &fresh_events {
        let nautilus_common::messages::ExecutionEvent::Order(order_event) = event else {
            continue;
        };
        match order_event {
            OrderEventAny::Updated(_) if amend => saw_confirmation = true,
            OrderEventAny::Canceled(_) if !amend => saw_confirmation = true,
            OrderEventAny::Filled(_) => panic!("the fresh pass must not emit another fill"),
            _ => {}
        }
        owner.engine.borrow_mut().process(order_event);
    }
    assert!(saw_confirmation, "the worker emitted the confirmation");
    let confirmed = owner.cache.borrow().order(&client_b).unwrap().clone();
    if amend {
        assert_eq!(confirmed.price(), Some(Price::from("0.550000")));
        assert_eq!(confirmed.quantity(), Quantity::from("1.00"));
    } else {
        assert_eq!(
            confirmed.status(),
            nautilus_model::enums::OrderStatus::Canceled
        );
    }
    assert!(filled_trade_ids(&confirmed).is_empty());
    let opened = finish_socket(&mut peer);
    let end = owner.read(&peer, peer.trade_id, is_complete(&opened.outcome), &counts);
    assert!(
        end.complete && end.ready,
        "only the current covering worker opens: {fresh:?} {opened:?}"
    );
    assert_eq!(end.state, Some(ApplicationState::Accepted));
    assert!(end.attempt.is_none());
    assert_eq!(end.manager, 1);
    assert_eq!(end.cache_trades, 1);
    assert_eq!(
        owner
            .cache
            .borrow()
            .order(&client_b)
            .unwrap()
            .trade_ids()
            .len(),
        0
    );
    assert!(obligation_floor(&peer).is_none());
    assert_eq!(end.position, Decimal::ONE);
    assert!(
        passive_connected(&client),
        "Open is usable admission after the guards drop"
    );
    drop(mutation);
    client.release_account_watch();
    drop(client);
    drop(owner);
    peer.shutdown().await;
}

#[tokio::test(flavor = "current_thread")]
async fn piece5_amend_claim_in_the_finish_gap() {
    piece5_mutation_gap(true).await;
}

#[tokio::test(flavor = "current_thread")]
async fn piece5_cancel_claim_in_the_finish_gap() {
    piece5_mutation_gap(false).await;
}

/// Clause 2 stop ordering. The same client stops after the shipping intake records
/// T2 and before that receiver dequeues it, then reconnects with the retained registry.
///
/// Typed lagging and covering decisions stay on `piece5_later_partial_body`. This run
/// does not borrow them. Design:102, Design:144. `ExecutionClient::stop`, `connect`,
/// `is_connected`.
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn piece5_stop_before_dequeue_reinstalls_the_same_client() {
    // The message bus is thread-local. `ExecutionEngine::process` and the
    // client's fill watch have to share the thread that subscribed it, or the
    // publication never becomes Accepted. Spawned HTTP and socket tasks stay
    // on the pool, so the stop gate can still block a producer thread.
    let local = tokio::task::LocalSet::new();
    local
        .run_until(async {
            tokio::time::timeout(
                std::time::Duration::from_secs(60),
                piece5_stop_before_dequeue_body(),
            )
            .await
            .expect("stop-before-dequeue hung");
        })
        .await;
}

async fn piece5_stop_before_dequeue_body() {
    use std::sync::Arc;

    use nautilus_common::clients::ExecutionClient;

    let peer = ProofPeer::open().await;
    let template_fill = peer.books.lock().expect("books").fills["fills"][0].clone();
    // The opening book keeps A's 1.00 fill. The client's window is rewound below
    // that October `created_time` so the scoped query can see it. Startup cash
    // still covers because the fill is older than connect's `started_at`.
    peer.ws.stop().await.expect("release the proof socket");
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    let cache = Rc::new(RefCell::new(Cache::default()));
    let definition = peer
        .private
        .definitions
        .read()
        .expect("definitions")
        .get(&peer.instrument_id)
        .expect("definition")
        .clone();
    cache
        .borrow_mut()
        .add_instrument(definition.clone().into())
        .expect("instrument");
    let config = crate::config::KalshiExecutionClientConfig {
        account_id: peer.account_id,
        api_key_id: peer.transport.api_key_id.clone(),
        private_key: peer.transport.private_key.clone(),
        base_url_http: peer.transport.base_url_http.clone(),
        base_url_ws: peer.transport.base_url_ws.clone(),
        exchange_index: 3,
        ws_timeout_secs: 30,
        ..Default::default()
    };
    let core = nautilus_live::ExecutionClientCore::new(
        peer.private.emitter.trader_id(),
        "KALSHI".into(),
        *crate::common::consts::KALSHI_VENUE,
        nautilus_model::enums::OmsType::Netting,
        peer.account_id,
        AccountType::Cash,
        Some(Currency::USD()),
        Rc::clone(&cache),
    );
    let mut client =
        super::super::KalshiExecutionClient::new(core, config, Rc::clone(&cache).into())
            .expect("execution client");
    client
        .definitions
        .write()
        .expect("definitions")
        .insert(peer.instrument_id, definition);
    // One Cache for the client, Portfolio, ExecutionEngine, and OrderManager.
    // A is Accepted with zero fills so the opening 1.00 REST fill is a new
    // `OrderFilled`. `ExecutionEngine::process` writes Cache and publishes.
    // `OrderManager::handle_event` counts that delivery. Nautilus structure §§2, 3, 5.
    let owned_id = ClientOrderId::from(CLIENT);
    let mut owned = OrderTestBuilder::new(OrderType::Limit)
        .trader_id(client.core.trader_id)
        .strategy_id(peer.strategy_id)
        .instrument_id(peer.instrument_id)
        .client_order_id(owned_id)
        .side(OrderSide::Buy)
        .quantity(Quantity::from("2.00"))
        .price(Price::from("0.600000"))
        .build();
    owned
        .apply(OrderEventAny::Submitted(OrderSubmitted::new(
            owned.trader_id(),
            owned.strategy_id(),
            peer.instrument_id,
            owned_id,
            peer.account_id,
            nautilus_core::UUID4::new(),
            UnixNanos::from(1),
            UnixNanos::from(1),
        )))
        .expect("submit owned order");
    owned
        .apply(OrderEventAny::Accepted(OrderAccepted::new(
            owned.trader_id(),
            owned.strategy_id(),
            peer.instrument_id,
            owned_id,
            VENUE_ORDER.into(),
            peer.account_id,
            nautilus_core::UUID4::new(),
            UnixNanos::from(2),
            UnixNanos::from(2),
            false,
        )))
        .expect("accept owned order");
    cache
        .borrow_mut()
        .add_order(owned, None, Some(client.core.client_id), false)
        .expect("cache owns A");
    let clock = Rc::new(RefCell::new(VirtualClock::new()));
    let engine = Rc::new(RefCell::new(ExecutionEngine::new(
        Rc::clone(&clock) as Rc<RefCell<dyn Clock>>,
        Rc::clone(&cache),
        None,
    )));
    let manager = Rc::new(RefCell::new(OrderManager::new(
        Rc::clone(&clock) as Rc<RefCell<dyn Clock>>,
        Rc::clone(&cache),
        false,
    )));
    let manager_count = Arc::new(AtomicU64::new(0));
    let count = Arc::clone(&manager_count);
    let manager_for_handler = Rc::clone(&manager);
    let strategy = TypedHandler::from(move |event: &OrderEventAny| {
        if matches!(event, OrderEventAny::Filled(_)) {
            count.fetch_add(1, Ordering::SeqCst);
        }
        manager_for_handler.borrow_mut().handle_event(event);
    });
    let strategy_topic = format!("events.order.{}", peer.strategy_id);
    msgbus::subscribe_order_events(strategy_topic.clone().into(), strategy.clone(), None);
    client.private.lock().expect("private state").start =
        UnixNanos::from(1_792_000_000_000_000_000);
    let (sender, mut output) = tokio::sync::mpsc::unbounded_channel();
    client.emitter.set_sender(sender);
    let account_id = client.core.account_id;
    let mut opening_orders = 0usize;
    let mut opening_accounts = 0usize;
    // `ExecutionEngine::handle_order_fill` publishes `events.order_filled.*` only
    // after the Cash account is in Cache. The fill watch subscribes to that topic.
    // A fill that arrives first is held until `stage_account`.
    let mut held_until_account: Vec<OrderEventAny> = Vec::new();
    {
        let connect = client.connect();
        tokio::pin!(connect);
        loop {
            tokio::select! {
                biased;
                result = &mut connect => {
                    result.expect("opening connect");
                    break;
                }
                event = output.recv() => {
                    let event = event.expect("execution emitter closed");
                    match event {
                        nautilus_common::messages::ExecutionEvent::Account(state) => {
                            opening_accounts += 1;
                            stage_account(&cache, &state);
                            portfolio_on(&cache).update_account(&state);
                            for order in held_until_account.drain(..) {
                                opening_orders += 1;
                                engine.borrow_mut().process(&order);
                            }
                        }
                        nautilus_common::messages::ExecutionEvent::Order(order) => {
                            let staged = cache
                                .borrow()
                                .account(&account_id)
                                .is_some();
                            if staged {
                                opening_orders += 1;
                                engine.borrow_mut().process(&order);
                            } else {
                                held_until_account.push(order);
                            }
                        }
                        _ => {}
                    }
                }
            }
        }
        while let Ok(event) = output.try_recv() {
            match event {
                nautilus_common::messages::ExecutionEvent::Account(state) => {
                    opening_accounts += 1;
                    stage_account(&cache, &state);
                    portfolio_on(&cache).update_account(&state);
                }
                nautilus_common::messages::ExecutionEvent::Order(order) => {
                    held_until_account.push(order);
                }
                _ => {}
            }
        }
        let staged = cache.borrow().account(&account_id).is_some();
        if staged {
            for order in held_until_account.drain(..) {
                opening_orders += 1;
                engine.borrow_mut().process(&order);
            }
        }
    }
    let registry = Arc::clone(&client.private.lock().expect("private state").registry);
    let t1_deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    loop {
        let accepted = registry
            .lock()
            .expect("fill registry")
            .is_accepted(peer.client_id, peer.trade_id);
        if accepted && manager_count.load(Ordering::SeqCst) == 1 {
            break;
        }
        assert!(
            std::time::Instant::now() < t1_deadline,
            "T1 was not applied through ExecutionEngine before stop; manager={} orders_seen={} accounts={} receipts={:?} registry={:?} start={:?} indexed={:?} core={:?} fill_account={:?} client_account={:?}",
            manager_count.load(Ordering::SeqCst),
            opening_orders,
            opening_accounts,
            exact_receipts(&cache, &peer.client_id),
            registry
                .lock()
                .expect("fill registry")
                .state(peer.client_id, peer.trade_id),
            client.private.lock().expect("private state").start,
            cache
                .borrow()
                .client_id(&peer.client_id)
                .map(|id| id.to_string()),
            client.core.client_id.to_string(),
            cache.borrow().order(&peer.client_id).and_then(|order| {
                order.events().iter().find_map(|event| match event {
                    OrderEventAny::Filled(fill) => Some(fill.account_id.to_string()),
                    _ => None,
                })
            }),
            client.core.account_id.to_string(),
        );
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert_eq!(
        exact_receipts(&cache, &peer.client_id),
        vec![peer.trade_id],
        "Cache::order(A).events() has the T1 OrderFilled before stop"
    );
    assert_eq!(manager_count.load(Ordering::SeqCst), 1);

    let registry = Arc::clone(&client.private.lock().expect("private state").registry);
    let gate = Arc::new(StopGate {
        stop_done: Mutex::new(false),
        cv: std::sync::Condvar::new(),
    });
    let gate_hook = Arc::clone(&gate);
    client
        .ws_client
        .as_ref()
        .expect("connected socket")
        .wrap_execution_intake(|production| {
            Arc::new(move |message| {
                let fill = matches!(&message, KalshiWsMessage::Fill(_));
                let notice = production(message);
                if !fill {
                    return notice;
                }
                // Still inside the producer mutex, before the handler enqueues.
                // Stop can run; the biased select then prefers cancellation.
                let mut stop_done = gate_hook.stop_done.lock().expect("stop gate");
                while !*stop_done {
                    stop_done = gate_hook.cv.wait(stop_done).expect("stop gate");
                }
                notice
            })
        });
    let old_ws = client.ws_client.clone().expect("connected socket");
    let sid = peer.fill_sid.load(Ordering::SeqCst);
    let frame = serde_json::json!({
        "type": "fill",
        "sid": sid,
        "msg": {
            "trade_id": TRADE_TWO,
            "fill_id": TRADE_TWO,
            "order_id": VENUE_ORDER,
            "market_ticker": peer.instrument_id.symbol.as_str(),
            "ts": TRADE_TWO_TS,
            "exchange_index": 3, "subaccount": 0
        }
    })
    .to_string();
    peer.notices
        .send(frame)
        .expect("execution socket accepts T2");
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    loop {
        let recorded = registry
            .lock()
            .expect("fill registry")
            .notices()
            .get(&TradeId::from(TRADE_TWO))
            .map(|notice| notice.version);
        if recorded.is_some() {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the shipping intake did not record T2 on sid {sid}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    client.stop().expect("stop before dequeue");
    {
        let mut stop_done = gate.stop_done.lock().expect("stop gate");
        *stop_done = true;
        gate.cv.notify_one();
    }
    old_ws.with_producer_epoch(|_| ());
    {
        let registry = registry.lock().expect("fill registry");
        let notice = registry
            .notices()
            .get(&TradeId::from(TRADE_TWO))
            .expect("T2 is retained before dequeue");
        assert_ne!(notice.version, 0);
        assert!(!notice.rest_covered);
        assert!(
            registry.is_accepted(peer.client_id, peer.trade_id),
            "the omission keeps T1 Accepted on the original registry"
        );
        assert!(registry.obligation_floor().is_some());
    }
    assert_eq!(
        exact_receipts(&cache, &peer.client_id),
        vec![peer.trade_id],
        "T1's receipt survives the stop"
    );
    assert_eq!(manager_count.load(Ordering::SeqCst), 1);
    client.private.lock().expect("private state").start = UnixNanos::from(YEAR_2100);
    old_ws.stop().await.expect("drop the old socket");
    assert_eq!(balance_attempts(&peer), 1);
    make_next_opening_balance_eligible(&client);
    // The omission book still shows only T1. T2 stays on the registry floor.
    // `connect` does not set the epoch while T2 is uncovered, so this call
    // stays open across the omission and the later covering read.
    // Design:102, Design:144. `ExecutionClient::connect`.
    let targets_before = peer.http_targets.lock().expect("targets").len();
    // `connect` exclusively borrows the client, so `ExecutionClient::is_connected`
    // is not callable until that borrow ends. The ready flag is the closed
    // internal grant. The first legal public reading is after reconnect returns.
    let ready_flag = Arc::clone(&client.ready);
    let private_state = Arc::clone(&client.private);
    let mut emitted_t1 = 0usize;
    let mut emitted_t2 = 0usize;
    let mut buffered_t2: Vec<OrderEventAny> = Vec::new();
    let mut omission_checked = false;
    let reconnect_deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(25);
    {
        let connect = client.connect();
        tokio::pin!(connect);
        loop {
            tokio::select! {
                biased;
                result = &mut connect => {
                    result.expect("same-client reconnect");
                    break;
                }
                event = output.recv() => {
                    let event = event.expect("execution emitter closed");
                    match event {
                        nautilus_common::messages::ExecutionEvent::Account(state) => {
                            // Due Cash through Portfolio on this client's Cache.
                            // Buffer T2 instead of applying it during the borrow.
                            stage_account(&cache, &state);
                            portfolio_on(&cache).update_account(&state);
                        }
                        nautilus_common::messages::ExecutionEvent::Order(order) => {
                            if let OrderEventAny::Filled(fill) = &order {
                                if fill.trade_id == peer.trade_id {
                                    emitted_t1 += 1;
                                } else if fill.trade_id == TradeId::from(TRADE_TWO) {
                                    emitted_t2 += 1;
                                    buffered_t2.push(order);
                                }
                            }
                        }
                        _ => {}
                    }
                }
                _ = tokio::time::sleep(std::time::Duration::from_millis(20)) => {
                    assert!(
                        tokio::time::Instant::now() < reconnect_deadline,
                        "reconnect did not finish; omission={omission_checked} emitted={emitted_t2}"
                    );
                    if omission_checked {
                        continue;
                    }
                    let targets = peer.http_targets.lock().expect("targets").clone();
                    let fresh = &targets[targets_before..];
                    let Some(fills_at) = fresh.iter().position(|target| {
                        target.split('?').next() == Some("/portfolio/fills")
                    }) else {
                        continue;
                    };
                    // The server records the target before it clones the body. Wait
                    // until a later request shows that omission response was sent.
                    if fresh.len() <= fills_at + 1 {
                        continue;
                    }
                    let (version, covered, notice_ts) = {
                        let registry = registry.lock().expect("fill registry");
                        let notice = registry
                            .notices()
                            .get(&TradeId::from(TRADE_TWO))
                            .expect("T2's floor survives the reconnect");
                        (notice.version, notice.rest_covered, notice.ts_event)
                    };
                    assert_ne!(version, 0, "a sequence-zero record is not the validated version");
                    assert!(!covered, "the omission does not cover T2");
                    assert!(registry.lock().expect("fill registry").obligation_floor().is_some());
                    assert_eq!(
                        emitted_t2, 0,
                        "a stopped worker returns nothing new and the lagging read does not emit T2"
                    );
                    assert_eq!(emitted_t1, 0, "the omission does not re-emit T1");
                    assert!(
                        registry
                            .lock()
                            .expect("fill registry")
                            .is_accepted(peer.client_id, peer.trade_id),
                        "T1 stays Accepted on the original registry"
                    );
                    assert_eq!(
                        exact_receipts(&cache, &peer.client_id),
                        vec![peer.trade_id]
                    );
                    assert_eq!(manager_count.load(Ordering::SeqCst), 1);
                    assert!(
                        !ready_flag.load(Ordering::Acquire),
                        "the internal grant stays closed while T2 is omitted"
                    );
                    // Orders and historical fills use the rewound window. Live fills are
                    // clamped to the historical cutoff, which is still before T2's REST
                    // created time. A year-2100 start would miss all three.
                    let orders_min = query_min_ts(fresh, "/portfolio/orders")
                        .expect("the scoped order query was issued");
                    let live_min = query_min_ts(fresh, "/portfolio/fills")
                        .expect("the scoped fill query was issued");
                    let historical_min = query_min_ts(fresh, "/historical/fills")
                        .expect("the historical fill query was issued");
                    let notice_seconds = i64::try_from(TRADE_TWO_TS).unwrap();
                    let window = private_state.lock().expect("private state").start;
                    assert!(
                        window <= notice_ts,
                        "the effective fill-query start includes T2: {window:?} vs {notice_ts:?}"
                    );
                    assert!(
                        orders_min <= notice_seconds && historical_min <= notice_seconds,
                        "the rewound window includes T2: orders {orders_min} historical {historical_min}"
                    );
                    assert!(
                        live_min <= TRADE_TWO_CREATED_TS && live_min < 4_000_000_000,
                        "the live fill query includes T2's REST time and is not year 2100: {live_min}"
                    );
                    assert!(
                        orders_min < 4_000_000_000 && historical_min < 4_000_000_000,
                        "a lost floor would query from year 2100"
                    );
                    {
                        let mut books = peer.books.lock().expect("books");
                        let mut second = template_fill.clone();
                        second["fill_id"] = TRADE_TWO.into();
                        second["trade_id"] = TRADE_TWO.into();
                        second["order_id"] = VENUE_ORDER.into();
                        second["count_fp"] = "1.00".into();
                        second["created_time"] = "2026-10-17T03:31:40Z".into();
                        books
                            .fills["fills"]
                            .as_array_mut()
                            .expect("fills")
                            .push(second);
                        books.orders["orders"][0]["fill_count_fp"] = "2.00".into();
                        books.orders["orders"][0]["remaining_count_fp"] = "0.00".into();
                        books.positions["market_positions"][0]["position_fp"] = "2.00".into();
                    }
                    omission_checked = true;
                }
            }
        }
        while let Ok(event) = output.try_recv() {
            if let nautilus_common::messages::ExecutionEvent::Order(order) = event {
                if let OrderEventAny::Filled(fill) = &order {
                    if fill.trade_id == peer.trade_id {
                        emitted_t1 += 1;
                    } else if fill.trade_id == TradeId::from(TRADE_TWO) {
                        emitted_t2 += 1;
                        buffered_t2.push(order);
                    }
                }
            }
        }
    }
    assert!(omission_checked, "the omission query was not observed");
    assert_eq!(balance_attempts(&peer), 2);
    assert_eq!(emitted_t1, 0, "reconnect emits no second T1");
    assert_eq!(buffered_t2.len(), 1, "T2 was emitted once and held");
    // First legal public reading. The connect borrow has ended and T2 is not
    // applied yet, so the current worker's grant is still closed.
    let first_public = client.is_connected();
    assert!(
        !first_public,
        "the first legal poll is closed while T2 is held"
    );
    engine.borrow_mut().process(&buffered_t2[0]);
    let open_deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
    loop {
        if client.is_connected() {
            break;
        }
        assert!(
            tokio::time::Instant::now() < open_deadline,
            "the current worker did not open after T2 was applied"
        );
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    {
        let registry = registry.lock().expect("fill registry");
        assert!(registry.is_accepted(peer.client_id, peer.trade_id));
        assert!(registry.is_accepted(peer.client_id, TradeId::from(TRADE_TWO)));
        assert!(
            registry.obligation_floor().is_none(),
            "the active fill floor is cleared"
        );
    }
    assert_eq!(
        exact_receipts(&cache, &peer.client_id),
        vec![peer.trade_id, TradeId::from(TRADE_TWO)],
        "Cache::order(A).events() has both OrderFilled receipts"
    );
    assert_eq!(manager_count.load(Ordering::SeqCst), 2);
    assert_eq!(emitted_t2, 1, "one new T2 emission");
    assert!(
        client.is_connected(),
        "usable public admission at the current worker's Open decision"
    );
    msgbus::unsubscribe_order_events(strategy_topic.as_str().into(), &strategy);
    drop(manager);
    client.dispose().expect("release the account watch");
    peer.http_task.abort();
    peer.ws_task.abort();
}

fn balance_attempts(peer: &ProofPeer) -> usize {
    peer.http_targets
        .lock()
        .expect("targets")
        .iter()
        .filter(|target| target.split('?').next() == Some("/portfolio/balance"))
        .count()
}

fn make_next_opening_balance_eligible(client: &super::super::KalshiExecutionClient) {
    let mut state = client.private.lock().expect("private state");
    assert!(!state.worker_installed());
    // These proofs exercise a new worker after the allowance expires. Their multi-thread
    // runtime cannot advance Tokio time, so age the finished worker's deadline in the fixture.
    *state
        .next_balance_attempt
        .as_mut()
        .expect("the previous opening charged the allowance") =
        nautilus_common::live::dst::time::Instant::now();
}

struct StopGate {
    stop_done: Mutex<bool>,
    cv: std::sync::Condvar,
}

const SOURCE_0332: u64 = 1_792_207_920_000_000_000;
const SOURCE_0600: u64 = 1_792_216_800_000_000_000;

fn position_frame(peer: &ProofPeer, volume: &str, position_fp: &str) -> KalshiWsMessage {
    serde_json::from_value(serde_json::json!({
        "type": "market_position",
        "sid": 3,
        "msg": {
            "market_ticker": peer.instrument_id.symbol.as_str(),
            "position_fp": position_fp,
            "realized_pnl_dollars": "0.00",
            "fees_paid_dollars": "0.00",
            "volume_fp": volume,
            "subaccount": 0
        }
    }))
    .unwrap()
}

fn zero_position_economics(peer: &ProofPeer) {
    let mut books = peer.books.lock().expect("books");
    let position = &mut books.positions["market_positions"][0];
    position["realized_pnl_dollars"] = "0.00".into();
    position["fees_paid_dollars"] = "0.00".into();
}

/// Finding 1. B's 06:00 source is consumed with the position summary.
/// An A-only replay at 03:32 leaves the 04:00 volume check Closed after Cash.
///
/// `ExecutionEngine::process` applies each `OrderFilled`. `Cache::order(A).events()`
/// is the receipt. `OrderManager::handle_event` is the raw count.
/// Design:117. Nautilus structure sections 2, 3, 5 and 7.
#[tokio::test(flavor = "current_thread")]
async fn piece5_consumed_summary_stays_closed_on_insufficient_volume() {
    let mut peer = ProofPeer::open().await;
    zero_position_economics(&peer);
    let sibling = restore_sibling(&peer, "client-b", "order-b", "2.00");
    {
        let mut books = peer.books.lock().expect("books");
        let mut order_b = books.orders["orders"][0].clone();
        order_b["client_order_id"] = "client-b".into();
        order_b["order_id"] = "order-b".into();
        order_b["remaining_count_fp"] = "0.00".into();
        order_b["status"] = "canceled".into();
        order_b["last_update_time"] = "2026-10-17T06:00:00Z".into();
        books.orders["orders"].as_array_mut().unwrap().push(order_b);
        let mut fill_b = books.fills["fills"][0].clone();
        fill_b["order_id"] = "order-b".into();
        fill_b["trade_id"] = "fill-b".into();
        fill_b["fill_id"] = "fill-b".into();
        books.fills["fills"].as_array_mut().unwrap().push(fill_b);
        let position = &mut books.positions["market_positions"][0];
        position["position_fp"] = "2.00".into();
    }
    peer.notice_trade(TRADE, 1_792_207_890);
    let _ = recover_socket(&mut peer).await;
    let events = peer.drain();
    let counts = Counts {
        adapter: count_trade(&events, peer.trade_id),
        ..Counts::new()
    };
    let owner = Owner::new(&peer, &counts, true);
    install_sibling(&owner, &peer, sibling, "order-b", "2.00");
    for event in &events {
        if let nautilus_common::messages::ExecutionEvent::Order(order) = event {
            owner.engine.borrow_mut().process(order);
        }
    }
    let first = finish_socket(&mut peer);
    let setup = owner.read(&peer, peer.trade_id, is_complete(&first.outcome), &counts);
    assert!(setup.complete && setup.ready, "{first:?}");
    assert_eq!(setup.manager, 2, "A and B each deliver one OrderFilled");
    assert_eq!(
        exact_receipts(&owner.cache, &peer.client_id),
        vec![peer.trade_id]
    );
    {
        let state = peer.private.state.lock().expect("private state");
        let registry = state.registry.lock().expect("fill registry");
        assert_eq!(
            registry.coverage_time(peer.instrument_id),
            Some(UnixNanos::from(SOURCE_0600)),
            "B's filled order legitimately contributes 06:00 while A's notice is live"
        );
    }

    {
        let mut books = peer.books.lock().expect("books");
        books.orders["orders"]
            .as_array_mut()
            .unwrap()
            .retain(|order| order["order_id"] == VENUE_ORDER);
        books.fills["fills"]
            .as_array_mut()
            .unwrap()
            .retain(|fill| fill["order_id"] == VENUE_ORDER);
        books.positions["market_positions"][0]["last_updated_ts"] = "2026-10-17T03:50:00Z".into();
    }
    assert!(
        peer.private
            .test_notice(position_frame(&peer, "2.00", "2.00"))
            .unwrap()
    );
    let consumed = recover_socket(&mut peer).await;
    peer.drain();
    let consumed_finish = finish_socket(&mut peer);
    {
        let state = peer.private.state.lock().expect("private state");
        let registry = state.registry.lock().expect("fill registry");
        assert!(
            registry.notices().is_empty(),
            "the position pass leaves no fill notice"
        );
        assert!(registry.coverage_time(peer.instrument_id).is_none());
        assert!(
            registry.position_source_time(peer.instrument_id).is_none(),
            "consuming the summary expires 06:00; outcome={consumed:?} finish={consumed_finish:?}"
        );
    }

    assert!(!peer.notice_trade(TRADE, 1_792_207_890));
    {
        let state = peer.private.state.lock().expect("private state");
        let registry = state.registry.lock().expect("fill registry");
        assert!(registry.coverage_time(peer.instrument_id).is_none());
        assert!(registry.position_source_time(peer.instrument_id).is_none());
    }

    arm_worker(&mut peer, true);
    install_worker_wake(&peer);
    let cache = Rc::clone(&owner.cache);
    let mut client = admission_client(&peer, Rc::clone(&cache));
    client.install_account_watch();
    assert!(
        peer.private
            .test_notice(position_frame(&peer, "5.00", "2.00"))
            .unwrap()
    );
    peer.books.lock().expect("books").positions["market_positions"][0]["last_updated_ts"] =
        "2026-10-17T04:00:00Z".into();
    let window_before = peer.private.state.lock().expect("private state").start;
    let next = recover_socket(&mut peer).await;
    let text = match &next {
        RecoveryOutcome::Incomplete(error) => error.to_string(),
        other => panic!("the 04:00 volume check must stay Closed, got {other:?}"),
    };
    assert!(
        text.contains("traded volume"),
        "volume 5.00 against local 2.00 stays Incomplete: {text}"
    );
    assert!(
        !passive_connected(&client),
        "public admission is closed on the volume failure"
    );
    let window_closed = peer.private.state.lock().expect("private state").start;
    assert!(
        window_closed <= window_before,
        "a Closed volume failure may rewind and must not advance the window"
    );
    let reading = owner.read(&peer, peer.trade_id, false, &counts);
    assert!(!reading.ready);
    assert_eq!(reading.manager, 2);
    assert_eq!(reading.cache_trades, 1);
    assert_eq!(
        exact_receipts(&owner.cache, &peer.client_id),
        vec![peer.trade_id],
        "Cache::order(A).events() still has the one OrderFilled"
    );

    let trade_id = peer.trade_id;
    let (due, replay_fills) = take_account_and_fills(&mut peer, trade_id);
    assert_eq!(
        replay_fills, 0,
        "the A-only replay emits no second OrderFilled"
    );
    let mut portfolio = portfolio_on(&cache);
    stage_account(&cache, &due);
    let requeue = peer.command_sender.clone();
    let private = &peer.private;
    let requests = &mut peer.requests;
    let events = &mut peer.ws_events;
    let decision = std::thread::scope(|scope| {
        let worker = scope.spawn(|| drive_wakes(private, requests, events, &requeue, 1));
        portfolio.update_account(&due);
        worker.join().expect("account driver")
    });
    let wake = &decision[0];
    assert!(
        !is_complete(&wake.outcome),
        "the due Cash observation does not open the volume failure: {wake:?}"
    );
    assert!(!passive_connected(&client));
    assert_eq!(
        peer.private.state.lock().expect("private state").start,
        window_closed,
        "the due Cash observation does not advance the window"
    );
    let end = owner.read(&peer, peer.trade_id, false, &counts);
    assert_eq!(end.state, Some(ApplicationState::Accepted));
    assert_eq!(end.manager, 2);
    assert_eq!(
        exact_receipts(&owner.cache, &peer.client_id),
        vec![peer.trade_id]
    );
    assert_eq!(end.cache_trades, 1);
    client.release_account_watch();
    drop(portfolio);
    drop(client);
    drop(owner);
    peer.shutdown().await;
}

/// Finding 2a. Q discarded A's stale source, so P's saved match cannot retire
/// the original version. A later current collection retires that same version.
///
/// One `OrderFilled` is applied once through `ExecutionEngine::process`.
/// The receipt is `Cache::order(A).events()`. The raw count is
/// `OrderManager::handle_event`. Design:101.
#[tokio::test(flavor = "current_thread")]
async fn piece5_stale_collection_cannot_retire_another_pass() {
    let mut peer = ProofPeer::open().await;
    zero_position_economics(&peer);
    peer.notice_trade(TRADE, 1_792_207_890);
    let first = recover_socket(&mut peer).await;
    assert!(!is_complete(&first), "{first:?}");
    let events = peer.drain();
    let counts = Counts {
        adapter: count_trade(&events, peer.trade_id),
        ..Counts::new()
    };
    assert_eq!(counts.adapter, 1, "the first pass emits T once");
    let owner = Owner::new(&peer, &counts, true);
    let (_others, held) = split_held(events, peer.trade_id);
    let initial = notice_facts(&peer, TRADE).expect("the first notice");
    assert!(
        initial.2,
        "P's first collection covered the original version"
    );

    let targets = http_len(&peer);
    assert!(!peer.notice_trade(TRADE, 1_792_207_890));
    let replay = notice_facts(&peer, TRADE).expect("the original notice");
    assert_eq!(replay, initial);
    assert_eq!(http_len(&peer), targets);
    assert!(peer.emitted.is_empty());
    assert_eq!(
        peer.registry_state(peer.trade_id),
        Some(ApplicationState::Pending)
    );

    peer.books.lock().expect("books").orders["orders"][0]["last_update_time"] =
        "2026-10-17T03:31:50Z".into();
    assert!(
        peer.private
            .test_notice(position_frame(&peer, "1.00", "1.00"))
            .unwrap()
    );
    assert!(!peer.private.state.lock().unwrap().has_retained_pass());
    owner
        .engine
        .borrow_mut()
        .process(&held.expect("the held OrderFilled"));
    let applied = owner.read(&peer, peer.trade_id, false, &counts);
    assert_eq!(applied.state, Some(ApplicationState::Accepted));
    assert_eq!(applied.manager, 1);
    assert_eq!(
        exact_receipts(&owner.cache, &peer.client_id),
        vec![peer.trade_id]
    );
    let version_before_q =
        notice_facts(&peer, TRADE).expect("the original version survived the position");
    assert_eq!(version_before_q.0, replay.0);
    assert!(
        !version_before_q.2,
        "discarding P expires its coverage before Q collects"
    );

    arm_worker(&mut peer, true);
    install_worker_wake(&peer);
    let cache = Rc::clone(&owner.cache);
    let mut client = admission_client(&peer, Rc::clone(&cache));
    client.install_account_watch();
    let prepared = peer
        .private
        .prepare_pass(&mut peer.ws_events, &mut peer.requests, &peer.refresh_again)
        .await
        .expect("Q collects");
    assert!(
        prepared.plans.is_empty(),
        "the 03:31:50 order is older than A's recorded source"
    );
    let before =
        notice_facts(&peer, TRADE).expect("the original version is present before Q finishes");
    assert_eq!(before.0, replay.0);
    let window_before = peer.private.state.lock().expect("private state").start;
    let q = peer
        .private
        .apply_collected(&mut peer.ws_events, prepared, &peer.refresh_again)
        .await
        .expect("Q decides");
    let after = notice_facts(&peer, TRADE).expect("Q keeps the original version");
    assert_eq!(after.0, replay.0);
    assert!(
        !after.2,
        "Q did not cover the version whose source it discarded"
    );
    assert_eq!(
        obligation_floor(&peer),
        Some(after.3),
        "the inclusive search floor survives Q"
    );
    assert!(!is_complete(&q), "{q:?}");
    let q_reading = owner.read(&peer, peer.trade_id, false, &counts);
    assert_eq!(q_reading.state, Some(ApplicationState::Accepted));
    assert_eq!(q_reading.manager, 1);
    assert_eq!(q_reading.cache_trades, 1);
    assert!(!passive_connected(&client));

    let trade_id = peer.trade_id;
    let (due, q_fills) = take_account_and_fills(&mut peer, trade_id);
    assert_eq!(q_fills, 0, "Q emits no second OrderFilled");
    let mut portfolio = portfolio_on(&cache);
    stage_account(&cache, &due);
    let requeue = peer.command_sender.clone();
    let private = &peer.private;
    let requests = &mut peer.requests;
    let events = &mut peer.ws_events;
    let decision = std::thread::scope(|scope| {
        let worker = scope.spawn(|| drive_wakes(private, requests, events, &requeue, 1));
        portfolio.update_account(&due);
        worker.join().expect("account driver")
    });
    let wake = &decision[0];
    assert!(
        !is_complete(&wake.outcome),
        "Q's account wake stays Closed: {wake:?}"
    );
    assert!(!passive_connected(&client));
    assert_eq!(
        peer.private.state.lock().expect("private state").start,
        window_before
    );
    let still = notice_facts(&peer, TRADE).expect("the wake does not retire the original version");
    assert_eq!(still.0, replay.0);
    assert_eq!(obligation_floor(&peer), Some(still.3));
    let wake_reading = owner.read(&peer, peer.trade_id, false, &counts);
    assert_eq!(wake_reading.manager, 1);
    assert_eq!(
        exact_receipts(&owner.cache, &peer.client_id),
        vec![peer.trade_id]
    );

    peer.books.lock().expect("books").orders["orders"][0]["last_update_time"] =
        "2026-10-17T03:32:00Z".into();
    let current = recover_socket(&mut peer).await;
    let mut reemitted = 0u64;
    while let Ok(event) = peer.emitted.try_recv() {
        if let nautilus_common::messages::ExecutionEvent::Order(OrderEventAny::Filled(fill)) = event
        {
            if fill.trade_id == peer.trade_id {
                reemitted += 1;
            }
        }
    }
    assert!(
        notice_facts(&peer, TRADE).is_none(),
        "the current collection retires the original version on its own evidence: {current:?}"
    );
    assert_eq!(
        peer.registry_state(peer.trade_id),
        Some(ApplicationState::Accepted)
    );
    assert_eq!(reemitted, 0, "retirement does not emit T again");
    let retired = owner.read(&peer, peer.trade_id, is_complete(&current), &counts);
    assert_eq!(retired.manager, 1);
    assert_eq!(retired.cache_trades, 1);
    assert_eq!(
        exact_receipts(&owner.cache, &peer.client_id),
        vec![peer.trade_id],
        "Cache::order(A).events() is the same one OrderFilled"
    );
    client.release_account_watch();
    drop(portfolio);
    drop(client);
    drop(owner);
    peer.shutdown().await;
}

/// Fix4 finding 1. The 03:50 collection consumes the 06:00 summary in the same
/// call that clears the position notice. A's duplicate then arrives on the
/// installed execution socket before commit, and the discarded pass must not
/// leave that time readable. The 04:00 volume check stays Closed through Cash.
///
/// `Cache::order(A).events()` after `ExecutionEngine::process` is the receipt.
/// `OrderManager::handle_event` is the raw count. Cash is `Portfolio::update_account`
/// through the installed account watch. Design:117. Nautilus structure §§2, 3, 5.
async fn piece5_replay_after_clear_body() {
    let mut peer = ProofPeer::open_fill_socket().await;
    settle_socket(&mut peer).await;
    zero_position_economics(&peer);
    let sibling = restore_sibling(&peer, "client-b", "order-b", "2.00");
    {
        let mut books = peer.books.lock().expect("books");
        let mut order_b = books.orders["orders"][0].clone();
        order_b["client_order_id"] = "client-b".into();
        order_b["order_id"] = "order-b".into();
        order_b["remaining_count_fp"] = "0.00".into();
        order_b["status"] = "canceled".into();
        order_b["last_update_time"] = "2026-10-17T06:00:00Z".into();
        books.orders["orders"].as_array_mut().unwrap().push(order_b);
        let mut fill_b = books.fills["fills"][0].clone();
        fill_b["order_id"] = "order-b".into();
        fill_b["trade_id"] = "fill-b".into();
        fill_b["fill_id"] = "fill-b".into();
        books.fills["fills"].as_array_mut().unwrap().push(fill_b);
        let position = &mut books.positions["market_positions"][0];
        position["position_fp"] = "2.00".into();
    }
    peer.notice_trade(TRADE, 1_792_207_890);
    let _ = recover_socket(&mut peer).await;
    let events = peer.drain();
    let counts = Counts {
        adapter: count_trade(&events, peer.trade_id),
        ..Counts::new()
    };
    let owner = Owner::new(&peer, &counts, true);
    install_sibling(&owner, &peer, sibling, "order-b", "2.00");
    for event in &events {
        if let nautilus_common::messages::ExecutionEvent::Order(order) = event {
            owner.engine.borrow_mut().process(order);
        }
    }
    let first = finish_socket(&mut peer);
    let setup = owner.read(&peer, peer.trade_id, is_complete(&first.outcome), &counts);
    assert!(setup.complete && setup.ready, "{first:?}");
    assert_eq!(setup.manager, 2, "A and B each deliver one OrderFilled");
    assert_eq!(
        exact_receipts(&owner.cache, &peer.client_id),
        vec![peer.trade_id]
    );
    {
        let state = peer.private.state.lock().expect("private state");
        let registry = state.registry.lock().expect("fill registry");
        assert_eq!(
            registry.coverage_time(peer.instrument_id),
            Some(UnixNanos::from(SOURCE_0600)),
            "B's filled order legitimately contributes 06:00 while the summary is live"
        );
    }

    {
        let mut books = peer.books.lock().expect("books");
        books.orders["orders"]
            .as_array_mut()
            .unwrap()
            .retain(|order| order["order_id"] == VENUE_ORDER);
        books.fills["fills"]
            .as_array_mut()
            .unwrap()
            .retain(|fill| fill["order_id"] == VENUE_ORDER);
        books.positions["market_positions"][0]["last_updated_ts"] = "2026-10-17T03:50:00Z".into();
    }
    assert!(
        peer.private
            .test_notice(position_frame(&peer, "2.00", "2.00"))
            .unwrap()
    );

    let t2 = TradeId::from(TRADE_TWO);
    let gap_ran = Arc::new(AtomicBool::new(false));
    let ran = Arc::clone(&gap_ran);
    let notices = peer.notices.clone();
    let registry = Arc::clone(&peer.private.state.lock().expect("private state").registry);
    let socket = peer.ws.clone();
    let instrument = peer.instrument_id;
    let duplicate = fill_frame(&peer, TRADE, 1_792_207_890);
    let frame = fill_frame(&peer, TRADE_TWO, 1_792_207_891);
    peer.private
        .state
        .lock()
        .expect("private state")
        .set_commit_gap(Some(Arc::new(move || {
            // Private state is not held. Do not hold the registry across the wait:
            // the handler locks it under the producer mutex. Design:55, Design:117.
            ran.store(true, Ordering::SeqCst);
            {
                let registry = registry.lock().expect("fill registry");
                assert!(
                    registry.notices().is_empty(),
                    "clearing the position notice leaves no fill notice"
                );
                assert!(
                    registry.coverage_time(instrument).is_none(),
                    "the summary is consumed with the position notice, before commit"
                );
                assert!(
                    registry.position_source_time(instrument).is_none(),
                    "06:00 is not readable after the notice is cleared"
                );
            }
            notices.send(duplicate.clone()).unwrap();
            notices
                .send(frame.clone())
                .expect("execution socket accepts the distinct partial");
            let trade = t2;
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
            loop {
                let recorded = {
                    let registry = registry.lock().expect("fill registry");
                    registry
                        .notices()
                        .get(&trade)
                        .map(|notice| (notice.version, notice.rest_covered, notice.ts_event))
                };
                if let Some((version, covered, ts_event)) = recorded {
                    assert_ne!(version, 0, "a producer record is never version zero");
                    assert!(!covered, "recording the partial does not cover it");
                    assert_eq!(
                        ts_event,
                        UnixNanos::from(1_792_207_891 * 1_000_000_000),
                        "the partial keeps its own inclusive floor"
                    );
                    break;
                }
                assert!(
                    std::time::Instant::now() < deadline,
                    "the execution socket did not record the partial"
                );
                std::thread::sleep(std::time::Duration::from_millis(10));
            }
            socket.with_producer_epoch(|_| ());
            let registry = registry.lock().expect("fill registry");
            assert!(!registry.notices().contains_key(&TradeId::from(TRADE)));
            assert!(registry.coverage_time(instrument).is_none());
        })));

    let discarded = recover_socket(&mut peer).await;
    assert!(
        gap_ran.load(Ordering::SeqCst),
        "the partial must arrive after the clear and before commit"
    );
    assert!(
        !is_complete(&discarded),
        "dequeuing the partial discards the position pass: {discarded:?}"
    );
    let replay_floor = UnixNanos::from(1_792_207_891 * 1_000_000_000);
    let (replay_version, _, replay_covered, replay_ts) =
        notice_facts(&peer, TRADE_TWO).expect("the partial survived the discarded pass");
    assert_ne!(replay_version, 0);
    assert!(!replay_covered);
    assert_eq!(replay_ts, replay_floor);
    {
        let state = peer.private.state.lock().expect("private state");
        let registry = state.registry.lock().expect("fill registry");
        assert!(registry.coverage_time(peer.instrument_id).is_none());
        assert!(
            registry.position_source_time(peer.instrument_id).is_none(),
            "the discarded pass did not put 06:00 back"
        );
    }
    assert_eq!(
        count_trade(&peer.drain(), peer.trade_id),
        0,
        "the new partial emits no second OrderFilled"
    );
    let after_gap = owner.read(&peer, peer.trade_id, false, &counts);
    assert_eq!(after_gap.manager, 2);
    assert_eq!(
        exact_receipts(&owner.cache, &peer.client_id),
        vec![peer.trade_id]
    );

    add_socket_partial(&peer, "3.00");
    let replay = recover_socket(&mut peer).await;
    let events = peer.drain();
    assert_eq!(count_trade(&events, peer.trade_id), 0);
    let (_, held) = split_held(events, t2);
    owner
        .engine
        .borrow_mut()
        .process(&held.expect("one new partial"));
    let finish = finish_socket(&mut peer);
    assert!(is_complete(&finish.outcome), "{replay:?} {finish:?}");
    {
        let state = peer.private.state.lock().expect("private state");
        let registry = state.registry.lock().expect("fill registry");
        assert!(registry.notices().get(&t2).is_none());
        assert_eq!(
            registry.coverage_time(peer.instrument_id),
            Some(UnixNanos::from(SOURCE_0332))
        );
        assert_ne!(
            registry.position_source_time(peer.instrument_id),
            Some(UnixNanos::from(SOURCE_0600))
        );
    }

    arm_worker(&mut peer, true);
    install_worker_wake(&peer);
    let cache = Rc::clone(&owner.cache);
    let mut client = admission_client(&peer, Rc::clone(&cache));
    client.install_account_watch();
    assert!(
        peer.private
            .test_notice(position_frame(&peer, "5.00", "3.00"))
            .unwrap()
    );
    peer.books.lock().expect("books").positions["market_positions"][0]["last_updated_ts"] =
        "2026-10-17T04:00:00Z".into();
    let window_before = peer.private.state.lock().expect("private state").start;
    let next = recover_socket(&mut peer).await;
    let text = match &next {
        RecoveryOutcome::Incomplete(error) => error.to_string(),
        other => panic!("the 04:00 volume check must stay Closed, got {other:?}"),
    };
    assert!(
        text.contains("traded volume"),
        "volume 5.00 against local 3.00 stays Incomplete: {text}"
    );
    assert!(!passive_connected(&client));
    let window_closed = peer.private.state.lock().expect("private state").start;
    assert!(
        window_closed <= window_before,
        "a Closed volume failure may rewind and must not advance the window"
    );
    let reading = owner.read(&peer, peer.trade_id, false, &counts);
    assert!(!reading.ready);
    assert_eq!(reading.manager, 3);
    assert_eq!(
        exact_receipts(&owner.cache, &peer.client_id),
        vec![peer.trade_id, t2],
        "Cache::order(A).events() has the two distinct OrderFilled events"
    );

    let trade_id = peer.trade_id;
    let (due, replay_fills) = take_account_and_fills(&mut peer, trade_id);
    assert_eq!(
        replay_fills, 0,
        "the volume pass emits no second OrderFilled"
    );
    let mut portfolio = portfolio_on(&cache);
    stage_account(&cache, &due);
    let requeue = peer.command_sender.clone();
    let private = &peer.private;
    let requests = &mut peer.requests;
    let events = &mut peer.ws_events;
    let decision = std::thread::scope(|scope| {
        let worker = scope.spawn(|| drive_wakes(private, requests, events, &requeue, 1));
        portfolio.update_account(&due);
        worker.join().expect("account driver")
    });
    let wake = &decision[0];
    assert!(
        !is_complete(&wake.outcome),
        "the due Cash observation does not open the volume failure: {wake:?}"
    );
    assert!(!passive_connected(&client));
    assert_eq!(
        peer.private.state.lock().expect("private state").start,
        window_closed,
        "the due Cash observation does not advance the window"
    );
    let end = owner.read(&peer, peer.trade_id, false, &counts);
    assert_eq!(end.state, Some(ApplicationState::Accepted));
    assert_eq!(end.manager, 3);
    assert_eq!(
        exact_receipts(&owner.cache, &peer.client_id),
        vec![peer.trade_id, t2]
    );
    assert_eq!(end.cache_trades, 2);
    client.release_account_watch();
    drop(portfolio);
    drop(client);
    drop(owner);
    peer.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn piece5_replay_after_position_clear_before_commit_stays_closed() {
    // The proof socket's server runs on this runtime. The commit-gap hook blocks
    // its own thread, so the body stays on a LocalSet driven beside the pool.
    let handle = tokio::runtime::Handle::current();
    let joined = std::thread::spawn(move || {
        let local = tokio::task::LocalSet::new();
        handle.block_on(local.run_until(async {
            tokio::time::timeout(
                std::time::Duration::from_secs(60),
                piece5_replay_after_clear_body(),
            )
            .await
            .expect("replay-after-clear hung");
        }))
    })
    .join();
    joined.expect("replay-after-clear schedule");
}

/// Fix4 finding 2a. A duplicate of A's fill is on the execution hook before
/// teardown. Reconnect installs a validated pass, then dropping that connect
/// retires the installation. Draining the canceled generation keeps the replay
/// and its floor. A later collection on the new installation retires it.
///
/// The duplicate is the same fill on A's original order. Receipts are
/// `Cache::order(A).events()` after `ExecutionEngine::process`. The raw count is
/// `OrderManager::handle_event` / `handle_order_filled`. Design:102.
/// Nautilus structure §§2, 3, 5.
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn piece5_canceled_installation_drain_keeps_replay_and_floor() {
    let local = tokio::task::LocalSet::new();
    local
        .run_until(async {
            tokio::time::timeout(
                std::time::Duration::from_secs(90),
                piece5_canceled_installation_body(false),
            )
            .await
            .expect("canceled-installation drain hung");
        })
        .await;
}

/// Fix5 finding 2a. The reconnecting worker pauses after REST preparation and
/// the transport epoch check, before `apply_collected` takes private state.
/// Dropping that connect advances the shared generation. Draining the canceled
/// worker keeps the replay and its inclusive floor. A later collection on a
/// newly installed worker retires that version on its own evidence.
///
/// The duplicate is the same fill on A's original order. Receipts are
/// `Cache::order(A).events()` after `ExecutionEngine::process`. The raw count is
/// `OrderManager::handle_event` / `handle_order_filled`. The public getter is
/// `ExecutionClient::is_connected`. Design:102. Nautilus structure §§2, 3, 5.
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn piece5_cancel_before_retention_keeps_replay_and_floor() {
    let local = tokio::task::LocalSet::new();
    local
        .run_until(async {
            tokio::time::timeout(
                std::time::Duration::from_secs(90),
                piece5_canceled_installation_body(true),
            )
            .await
            .expect("cancel-before-retention drain hung");
        })
        .await;
}

async fn piece5_canceled_installation_body(pause_before_retain: bool) {
    use std::sync::Arc;

    use nautilus_common::clients::ExecutionClient;

    const REPLAY_TS: u64 = 1_792_207_890;

    let peer = ProofPeer::open().await;
    peer.ws.stop().await.expect("release the proof socket");
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    let cache = Rc::new(RefCell::new(Cache::default()));
    let definition = peer
        .private
        .definitions
        .read()
        .expect("definitions")
        .get(&peer.instrument_id)
        .expect("definition")
        .clone();
    cache
        .borrow_mut()
        .add_instrument(definition.clone().into())
        .expect("instrument");
    let config = crate::config::KalshiExecutionClientConfig {
        account_id: peer.account_id,
        api_key_id: peer.transport.api_key_id.clone(),
        private_key: peer.transport.private_key.clone(),
        base_url_http: peer.transport.base_url_http.clone(),
        base_url_ws: peer.transport.base_url_ws.clone(),
        exchange_index: 3,
        ws_timeout_secs: 30,
        ..Default::default()
    };
    let core = nautilus_live::ExecutionClientCore::new(
        peer.private.emitter.trader_id(),
        "KALSHI".into(),
        *crate::common::consts::KALSHI_VENUE,
        nautilus_model::enums::OmsType::Netting,
        peer.account_id,
        AccountType::Cash,
        Some(Currency::USD()),
        Rc::clone(&cache),
    );
    let mut client =
        super::super::KalshiExecutionClient::new(core, config, Rc::clone(&cache).into())
            .expect("execution client");
    client
        .definitions
        .write()
        .expect("definitions")
        .insert(peer.instrument_id, definition);
    // One Cache for the client, Portfolio, ExecutionEngine, and OrderManager.
    // Quantity 2.00 keeps A current after its single 1.00 fill. Nautilus structure §§2, 3, 5.
    let owned_id = ClientOrderId::from(CLIENT);
    let mut owned = OrderTestBuilder::new(OrderType::Limit)
        .trader_id(client.core.trader_id)
        .strategy_id(peer.strategy_id)
        .instrument_id(peer.instrument_id)
        .client_order_id(owned_id)
        .side(OrderSide::Buy)
        .quantity(Quantity::from("2.00"))
        .price(Price::from("0.600000"))
        .build();
    owned
        .apply(OrderEventAny::Submitted(OrderSubmitted::new(
            owned.trader_id(),
            owned.strategy_id(),
            peer.instrument_id,
            owned_id,
            peer.account_id,
            nautilus_core::UUID4::new(),
            UnixNanos::from(1),
            UnixNanos::from(1),
        )))
        .expect("submit owned order");
    owned
        .apply(OrderEventAny::Accepted(OrderAccepted::new(
            owned.trader_id(),
            owned.strategy_id(),
            peer.instrument_id,
            owned_id,
            VENUE_ORDER.into(),
            peer.account_id,
            nautilus_core::UUID4::new(),
            UnixNanos::from(2),
            UnixNanos::from(2),
            false,
        )))
        .expect("accept owned order");
    cache
        .borrow_mut()
        .add_order(owned, None, Some(client.core.client_id), false)
        .expect("cache owns A");
    let clock = Rc::new(RefCell::new(VirtualClock::new()));
    let engine = Rc::new(RefCell::new(ExecutionEngine::new(
        Rc::clone(&clock) as Rc<RefCell<dyn Clock>>,
        Rc::clone(&cache),
        None,
    )));
    let manager = Rc::new(RefCell::new(OrderManager::new(
        Rc::clone(&clock) as Rc<RefCell<dyn Clock>>,
        Rc::clone(&cache),
        false,
    )));
    let manager_count = Arc::new(AtomicU64::new(0));
    let count = Arc::clone(&manager_count);
    let manager_for_handler = Rc::clone(&manager);
    let strategy = TypedHandler::from(move |event: &OrderEventAny| {
        if matches!(event, OrderEventAny::Filled(_)) {
            count.fetch_add(1, Ordering::SeqCst);
        }
        manager_for_handler.borrow_mut().handle_event(event);
    });
    let strategy_topic = format!("events.order.{}", peer.strategy_id);
    msgbus::subscribe_order_events(strategy_topic.clone().into(), strategy.clone(), None);
    client.private.lock().expect("private state").start =
        UnixNanos::from(1_792_000_000_000_000_000);
    let (sender, mut output) = tokio::sync::mpsc::unbounded_channel();
    client.emitter.set_sender(sender);
    let account_id = client.core.account_id;
    let mut held_until_account: Vec<OrderEventAny> = Vec::new();
    {
        let connect = client.connect();
        tokio::pin!(connect);
        loop {
            tokio::select! {
                biased;
                result = &mut connect => {
                    result.expect("opening connect");
                    break;
                }
                event = output.recv() => {
                    let event = event.expect("execution emitter closed");
                    match event {
                        nautilus_common::messages::ExecutionEvent::Account(state) => {
                            stage_account(&cache, &state);
                            portfolio_on(&cache).update_account(&state);
                            for order in held_until_account.drain(..) {
                                engine.borrow_mut().process(&order);
                            }
                        }
                        nautilus_common::messages::ExecutionEvent::Order(order) => {
                            if cache.borrow().account(&account_id).is_some() {
                                engine.borrow_mut().process(&order);
                            } else {
                                held_until_account.push(order);
                            }
                        }
                        _ => {}
                    }
                }
            }
        }
        while let Ok(event) = output.try_recv() {
            match event {
                nautilus_common::messages::ExecutionEvent::Account(state) => {
                    stage_account(&cache, &state);
                    portfolio_on(&cache).update_account(&state);
                }
                nautilus_common::messages::ExecutionEvent::Order(order) => {
                    held_until_account.push(order);
                }
                _ => {}
            }
        }
        if cache.borrow().account(&account_id).is_some() {
            for order in held_until_account.drain(..) {
                engine.borrow_mut().process(&order);
            }
        }
    }
    let registry = Arc::clone(&client.private.lock().expect("private state").registry);
    let accepted_deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    loop {
        let accepted = registry
            .lock()
            .expect("fill registry")
            .is_accepted(peer.client_id, peer.trade_id);
        if accepted && manager_count.load(Ordering::SeqCst) == 1 {
            break;
        }
        assert!(
            std::time::Instant::now() < accepted_deadline,
            "A was not applied before the duplicate; manager={} receipts={:?}",
            manager_count.load(Ordering::SeqCst),
            exact_receipts(&cache, &peer.client_id),
        );
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert_eq!(exact_receipts(&cache, &peer.client_id), vec![peer.trade_id]);

    assert_eq!(balance_attempts(&peer), 1);
    let opening_balance_deadline = client
        .private
        .lock()
        .expect("private state")
        .next_balance_attempt;

    let intake_gate = Arc::new(StopGate {
        stop_done: std::sync::Mutex::new(false),
        cv: std::sync::Condvar::new(),
    });
    let gate_hook = Arc::clone(&intake_gate);
    client
        .ws_client
        .as_ref()
        .expect("connected socket")
        .wrap_execution_intake(|production| {
            Arc::new(move |message| {
                let fill = matches!(&message, KalshiWsMessage::Fill(_));
                let notice = production(message);
                if !fill {
                    return notice;
                }
                // Producer mutex is held. Release only after begin_shutdown so the
                // old worker cannot dequeue this duplicate. Design:55, Design:102.
                let mut stop_done = gate_hook.stop_done.lock().expect("intake gate");
                while !*stop_done {
                    stop_done = gate_hook.cv.wait(stop_done).expect("intake gate");
                }
                notice
            })
        });
    let sid = peer.fill_sid.load(Ordering::SeqCst);
    let frame = serde_json::json!({
        "type": "fill",
        "sid": sid,
        "msg": {
            "trade_id": TRADE,
            "fill_id": TRADE,
            "order_id": VENUE_ORDER,
            "market_ticker": peer.instrument_id.symbol.as_str(),
            "ts": REPLAY_TS,
            "exchange_index": 3, "subaccount": 0
        }
    })
    .to_string();
    peer.notices
        .send(frame)
        .expect("execution socket accepts the duplicate of A");
    let replay_floor = UnixNanos::from(REPLAY_TS * 1_000_000_000);
    let record_deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    let replay_version = loop {
        let recorded = registry
            .lock()
            .expect("fill registry")
            .notices()
            .get(&peer.trade_id)
            .map(|notice| (notice.version, notice.rest_covered, notice.ts_event));
        if let Some((version, covered, ts_event)) = recorded {
            assert_ne!(version, 0);
            assert!(!covered, "the duplicate starts uncovered");
            assert_eq!(ts_event, replay_floor);
            break version;
        }
        assert!(
            std::time::Instant::now() < record_deadline,
            "the shipping intake did not record the duplicate on sid {sid}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    };

    // `connect` returns immediately while the core is still connected. Mark it
    // disconnected so this call is the pending reconnect the guard retires.
    client.core.set_disconnected();
    let opening_generation = client
        .private
        .lock()
        .expect("private state")
        .worker_generation();
    let paused = Arc::new(AtomicBool::new(false));
    let pause_gate = Arc::new(StopGate {
        stop_done: std::sync::Mutex::new(false),
        cv: std::sync::Condvar::new(),
    });
    let hook_slot: Arc<std::sync::Mutex<Option<Arc<dyn Fn() + Send + Sync>>>> =
        Arc::new(std::sync::Mutex::new(None));
    let slot_for_hook = Arc::clone(&hook_slot);
    let state_hook = Arc::clone(&client.private);
    let paused_hook = Arc::clone(&paused);
    let pause_for_hook = Arc::clone(&pause_gate);
    // While this is set, an old worker that already retained cannot retire.
    // Cleared before the paused worker is released, so the worker under test
    // decides on its own stamp. Design:102.
    let old_commit_shield = Arc::new(AtomicBool::new(pause_before_retain));
    if pause_before_retain {
        let prepare_slot: Arc<std::sync::Mutex<Option<Arc<dyn Fn() + Send + Sync>>>> =
            Arc::new(std::sync::Mutex::new(None));
        let prepare_slot_for_hook = Arc::clone(&prepare_slot);
        let commit_slot: Arc<std::sync::Mutex<Option<Arc<dyn Fn() + Send + Sync>>>> =
            Arc::new(std::sync::Mutex::new(None));
        let commit_slot_for_hook = Arc::clone(&commit_slot);
        let state_prepare = Arc::clone(&client.private);
        let state_commit = Arc::clone(&client.private);
        let paused_prepare = Arc::clone(&paused);
        let pause_prepare = Arc::clone(&pause_gate);
        let shield = Arc::clone(&old_commit_shield);
        let prepare: Arc<dyn Fn() + Send + Sync> = Arc::new(move || {
            let (generation, installed) = {
                let state = state_prepare.lock().expect("private state");
                (state.worker_generation(), state.worker_installed())
            };
            if installed && generation != opening_generation {
                paused_prepare.store(true, Ordering::SeqCst);
                let mut release = pause_prepare.stop_done.lock().expect("pause gate");
                while !*release {
                    release = pause_prepare.cv.wait(release).expect("pause gate");
                }
                return;
            }
            let mut state = state_prepare.lock().expect("private state");
            if let Some(again) = prepare_slot_for_hook.lock().expect("prepare slot").clone() {
                state.set_prepare_gap(Some(again));
            }
        });
        *prepare_slot.lock().expect("prepare slot") = Some(Arc::clone(&prepare));
        let commit: Arc<dyn Fn() + Send + Sync> = Arc::new(move || {
            if !shield.load(Ordering::SeqCst) {
                return;
            }
            let mut state = state_commit.lock().expect("private state");
            if state.worker_installed() && state.worker_generation() != opening_generation {
                return;
            }
            state.invalidate();
            if shield.load(Ordering::SeqCst) && state.worker_generation() == opening_generation {
                if let Some(again) = commit_slot_for_hook.lock().expect("commit slot").clone() {
                    state.set_commit_gap(Some(again));
                }
            }
        });
        *commit_slot.lock().expect("commit slot") = Some(Arc::clone(&commit));
        let mut state = client.private.lock().expect("private state");
        state.set_prepare_gap(Some(prepare));
        state.set_commit_gap(Some(commit));
    } else {
        let hook: Arc<dyn Fn() + Send + Sync> = Arc::new(move || {
            let generation = state_hook
                .lock()
                .expect("private state")
                .worker_generation();
            if generation == opening_generation {
                // A tick on the old worker must not retire the replay or consume the
                // one-shot gap the new installation needs. Design:102.
                let mut state = state_hook.lock().expect("private state");
                state.invalidate();
                if let Some(again) = slot_for_hook.lock().expect("hook slot").clone() {
                    state.set_commit_gap(Some(again));
                }
                return;
            }
            paused_hook.store(true, Ordering::SeqCst);
            let mut release = pause_for_hook.stop_done.lock().expect("pause gate");
            while !*release {
                release = pause_for_hook.cv.wait(release).expect("pause gate");
            }
        });
        *hook_slot.lock().expect("hook slot") = Some(Arc::clone(&hook));
        client
            .private
            .lock()
            .expect("private state")
            .set_commit_gap(Some(hook));
    }

    let cancel = client.session_tasks.cancellation_token();
    let release_gate = Arc::clone(&intake_gate);
    let intake_helper = std::thread::spawn(move || {
        while !cancel.is_cancelled() {
            std::thread::sleep(std::time::Duration::from_millis(2));
        }
        let mut stop_done = release_gate.stop_done.lock().expect("intake gate");
        *stop_done = true;
        release_gate.cv.notify_one();
    });

    let private_state = Arc::clone(&client.private);
    let ready_flag = Arc::clone(&client.ready);
    let mut dropped_fills = 0usize;
    let pause_deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(30);
    {
        let connect = client.connect();
        tokio::pin!(connect);
        loop {
            tokio::select! {
                biased;
                result = &mut connect => {
                    panic!("pending connect returned before the validated pass paused: {result:?}");
                }
                event = output.recv() => {
                    let event = event.expect("execution emitter closed");
                    if let nautilus_common::messages::ExecutionEvent::Order(OrderEventAny::Filled(fill)) = event {
                        if fill.trade_id == peer.trade_id {
                            dropped_fills += 1;
                        }
                    }
                }
                _ = tokio::time::sleep(std::time::Duration::from_millis(20)) => {
                    if paused.load(Ordering::SeqCst) {
                        if pause_before_retain {
                            let state = private_state.lock().expect("private state");
                            assert!(
                                state.worker_installed(),
                                "the reconnecting worker is installed after preparation"
                            );
                            assert!(
                                !state.has_retained_pass(),
                                "the pause is before the pass is retained"
                            );
                            assert_ne!(state.worker_generation(), opening_generation);
                            drop(state);
                            let (version, _, covered, ts_event) =
                                notice_facts_from(&registry, peer.trade_id)
                                    .expect("the replay is present after preparation");
                            assert_eq!(version, replay_version);
                            assert!(!covered);
                            assert_eq!(ts_event, replay_floor);
                            assert_eq!(
                                exact_receipts(&cache, &peer.client_id),
                                vec![peer.trade_id]
                            );
                            assert_eq!(manager_count.load(Ordering::SeqCst), 1);
                        }
                        break;
                    }
                    if tokio::time::Instant::now() >= pause_deadline {
                        let state = private_state.lock().expect("private state");
                        panic!(
                            "the new installation did not pause; before_retain={pause_before_retain} installed={} generation={} notice={:?} staged={:?} retained={}",
                            state.worker_installed(),
                            state.worker_generation(),
                            notice_facts_from(&registry, peer.trade_id),
                            state.retained_staged_versions(),
                            state.has_retained_pass(),
                        );
                    }
                }
            }
        }
    }
    let helper_deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
    loop {
        if intake_helper.is_finished() {
            intake_helper.join().expect("intake helper");
            break;
        }
        assert!(
            std::time::Instant::now() < helper_deadline,
            "intake release did not observe cancellation"
        );
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }

    {
        let state = private_state.lock().expect("private state");
        assert!(
            !state.worker_installed(),
            "dropping the pending connect retires the installation"
        );
        if pause_before_retain {
            assert_ne!(
                state.worker_generation(),
                opening_generation,
                "dropping the pending connect advances the shared generation"
            );
            assert!(
                !state.has_retained_pass(),
                "the canceled worker is still before retention"
            );
        } else {
            let staged = state.retained_staged_versions();
            assert!(
                staged.contains(&(peer.trade_id, replay_version)),
                "the paused pass staged the replay and would have retired it: {staged:?}"
            );
        }
    }
    assert!(
        !ready_flag.load(Ordering::Acquire),
        "the internal grant is closed"
    );
    assert!(
        !client.is_connected(),
        "public admission is closed after the connect borrow ends"
    );
    let (version, _, covered, ts_event) =
        notice_facts_from(&registry, peer.trade_id).expect("the replay is present while paused");
    assert_eq!(version, replay_version);
    assert!(!covered);
    assert_eq!(ts_event, replay_floor);
    assert_eq!(
        obligation_floor_from(&registry),
        Some(replay_floor),
        "the inclusive floor is pinned while the installation is paused"
    );
    assert_eq!(exact_receipts(&cache, &peer.client_id), vec![peer.trade_id]);
    assert_eq!(manager_count.load(Ordering::SeqCst), 1);
    assert_eq!(dropped_fills, 0, "the paused pass emits nothing");

    if pause_before_retain {
        old_commit_shield.store(false, Ordering::SeqCst);
        private_state
            .lock()
            .expect("private state")
            .set_commit_gap(None);
    }
    {
        let mut release = pause_gate.stop_done.lock().expect("pause gate");
        *release = true;
        pause_gate.cv.notify_one();
    }
    client
        .finish_shutdown()
        .await
        .expect("drain the canceled generation");
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    let (version, _, covered, ts_event) = notice_facts_from(&registry, peer.trade_id)
        .expect("draining the canceled installation keeps the replay");
    assert_eq!(version, replay_version);
    assert!(!covered, "the canceled pass did not cover the replay");
    assert_eq!(ts_event, replay_floor);
    assert_eq!(
        obligation_floor_from(&registry),
        Some(replay_floor),
        "the canceled pass did not erase the search floor"
    );
    assert!(
        !client.is_connected(),
        "admission stays closed after the drain"
    );
    assert_eq!(exact_receipts(&cache, &peer.client_id), vec![peer.trade_id]);
    assert_eq!(manager_count.load(Ordering::SeqCst), 1);
    assert!(
        registry
            .lock()
            .expect("fill registry")
            .is_accepted(peer.client_id, peer.trade_id),
        "A stays Accepted with its single receipt"
    );

    assert_eq!(balance_attempts(&peer), 1);
    assert_eq!(
        private_state
            .lock()
            .expect("private state")
            .next_balance_attempt,
        opening_balance_deadline
    );
    make_next_opening_balance_eligible(&client);

    let mut retired_fills = 0usize;
    let retire_deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(30);
    {
        let connect = client.connect();
        tokio::pin!(connect);
        loop {
            tokio::select! {
                biased;
                result = &mut connect => {
                    result.expect("the current installation collects");
                    break;
                }
                event = output.recv() => {
                    let event = event.expect("execution emitter closed");
                    match event {
                        nautilus_common::messages::ExecutionEvent::Account(state) => {
                            stage_account(&cache, &state);
                            portfolio_on(&cache).update_account(&state);
                        }
                        nautilus_common::messages::ExecutionEvent::Order(OrderEventAny::Filled(fill))
                            if fill.trade_id == peer.trade_id =>
                        {
                            retired_fills += 1;
                        }
                        _ => {}
                    }
                }
                _ = tokio::time::sleep(std::time::Duration::from_millis(20)) => {
                    assert!(
                        tokio::time::Instant::now() < retire_deadline,
                        "the current collection did not finish"
                    );
                }
            }
        }
    }
    assert!(
        notice_facts_from(&registry, peer.trade_id).is_none(),
        "the current collection retires the replay on its own evidence"
    );
    assert_eq!(balance_attempts(&peer), 2);
    assert_eq!(retired_fills, 0, "retirement emits no second OrderFilled");
    assert_eq!(exact_receipts(&cache, &peer.client_id), vec![peer.trade_id]);
    assert_eq!(manager_count.load(Ordering::SeqCst), 1);
    assert!(
        registry
            .lock()
            .expect("fill registry")
            .is_accepted(peer.client_id, peer.trade_id)
    );
    msgbus::unsubscribe_order_events(strategy_topic.as_str().into(), &strategy);
    drop(manager);
    drop(engine);
    client.dispose().expect("release the account watch");
    peer.http_task.abort();
    peer.ws_task.abort();
}

fn notice_facts_from(
    registry: &Arc<std::sync::Mutex<FillRegistry>>,
    trade: TradeId,
) -> Option<(u64, u64, bool, UnixNanos)> {
    let registry = registry.lock().expect("fill registry");
    registry.notices().get(&trade).map(|notice| {
        (
            notice.version,
            notice.sequence,
            notice.rest_covered,
            notice.ts_event,
        )
    })
}

fn obligation_floor_from(registry: &Arc<std::sync::Mutex<FillRegistry>>) -> Option<UnixNanos> {
    registry.lock().expect("fill registry").obligation_floor()
}

use nautilus_common::{live::sender::EventSender, messages::DataEvent};
use nautilus_model::{
    data::{Data, InstrumentClose},
    enums::InstrumentCloseType,
};

/// `2026-10-17T03:31:30Z` parsed from T1 `created_time` (not the fixture `ts` field).
const T1_NANOS: u64 = 1_792_207_890_000_000_000;
/// `2026-10-17T03:30:00Z`, ninety seconds before T1.
const FOREIGN_NANOS: u64 = 1_792_207_800_000_000_000;

fn rest_contains(peer: &ProofPeer, trade: &str) -> bool {
    peer.private
        .state
        .lock()
        .expect("private state")
        .registry
        .lock()
        .expect("fill registry")
        .rest_rows()
        .contains_key(&TradeId::from(trade))
}

fn scoped_fill_frame(
    peer: &ProofPeer,
    trade: &str,
    ts: u64,
    subaccount: Option<u64>,
    shard: u64,
) -> String {
    let mut msg = serde_json::json!({
        "trade_id": trade,
        "fill_id": trade,
        "order_id": "order-b",
        "market_ticker": peer.instrument_id.symbol.as_str(),
        "ts": ts,
        "exchange_index": shard,
    });
    if let Some(account) = subaccount {
        msg["subaccount"] = serde_json::json!(account);
    }
    serde_json::json!({
        "type": "fill",
        "sid": 7,
        "msg": msg,
    })
    .to_string()
}

async fn wait_queued(peer: &ProofPeer, at_least: usize) {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    while peer.ws_events.len() < at_least {
        assert!(
            std::time::Instant::now() < deadline,
            "execution socket queued {at_least} frames, saw {}",
            peer.ws_events.len()
        );
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
}

fn http_len(peer: &ProofPeer) -> usize {
    peer.http_targets.lock().expect("targets").len()
}

fn saw_order(peer: &ProofPeer, order: &str) -> bool {
    peer.http_targets
        .lock()
        .expect("targets")
        .iter()
        .any(|target| target.contains(order))
}

async fn park_after_request<F: std::future::Future>(
    peer: &ProofPeer,
    from: usize,
    matches: impl Fn(&str) -> bool,
    mut pending: std::pin::Pin<&mut F>,
) where
    F::Output: std::fmt::Debug,
{
    use std::{future::poll_fn, task::Poll};

    tokio::time::timeout(
        std::time::Duration::from_secs(15),
        poll_fn(|cx| {
            let saw_request = || {
                peer.http_targets.lock().unwrap()[from..]
                    .iter()
                    .any(|target| matches(target))
            };
            if saw_request() {
                return Poll::Ready(());
            }
            if let Poll::Ready(result) = pending.as_mut().poll(cx) {
                panic!("collection exited before the request fence: {result:?}");
            }
            if saw_request() {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        }),
    )
    .await
    .expect("collection reaches the next request");
}

/// Case 1. A foreign archived shard shares the historical page and never becomes debt.
#[tokio::test]
async fn piece7_mixed_archive_skips_foreign_shard() {
    let mut peer = ProofPeer::open().await;
    let local = peer.books.lock().expect("books").fills["fills"][0].clone();
    let mut foreign = local.clone();
    foreign["exchange_index"] = 9.into();
    foreign["fill_id"] = "fill-u".into();
    foreign["trade_id"] = "fill-u".into();
    foreign["order_id"] = "order-b".into();
    foreign["created_time"] = "2026-10-17T03:30:00Z".into();
    peer.books.lock().expect("books").historical_fills = serde_json::json!({
        "fills": [local, foreign],
        "cursor": ""
    });

    let outcome = peer.recover().await;
    let events = peer.drain();
    let counts = Counts {
        adapter: count_trade(&events, peer.trade_id),
        ..Counts::new()
    };
    let owner = Owner::new(&peer, &counts, true);
    let (_others, held) = split_held(events, peer.trade_id);
    owner
        .engine
        .borrow_mut()
        .process(&held.expect("held local fill"));
    let finish = peer.private.finish_retained(&mut peer.receiver);
    let reading = owner.read(&peer, peer.trade_id, is_complete(&finish.outcome), &counts);
    assert!(
        reading.complete && reading.ready,
        "{finish:?} from {outcome:?}"
    );
    assert_eq!(reading.manager, 1);
    assert_eq!(reading.cache_trades, 1);
    assert_eq!(reading.state, Some(ApplicationState::Accepted));
    assert!(!rest_contains(&peer, "fill-u"));
    assert!(notice_facts(&peer, "fill-u").is_none());
    assert!(
        !saw_order(&peer, "order-b"),
        "foreign fill must not be looked up"
    );
    let floor = obligation_floor(&peer);
    assert_ne!(floor, Some(UnixNanos::from(FOREIGN_NANOS)));
    assert!(
        peer.http_targets
            .lock()
            .expect("targets")
            .iter()
            .any(|target| target.contains("/historical/fills")),
        "the mixed page has to come from the archive"
    );
    drop(owner);
    peer.shutdown().await;
}

/// Case 2. Foreign subaccount and foreign shard frames do not revoke a local pass.
#[tokio::test]
async fn piece7_foreign_socket_fill_leaves_the_local_pass() {
    let mut peer = ProofPeer::open_fill_socket().await;
    settle_socket(&mut peer).await;
    let _outcome = recover_socket(&mut peer).await;
    let events = peer.drain();
    let counts = Counts {
        adapter: count_trade(&events, peer.trade_id),
        ..Counts::new()
    };
    let owner = Owner::new(&peer, &counts, true);
    let (_others, held) = split_held(events, peer.trade_id);
    owner.engine.borrow_mut().process(&held.expect("held T1"));

    let targets = http_len(&peer);
    peer.notices
        .send(scoped_fill_frame(
            &peer,
            "fill-u",
            1_760_672_480,
            Some(4),
            3,
        ))
        .expect("foreign subaccount frame");
    wait_queued(&peer, 1).await;
    peer.notices
        .send(scoped_fill_frame(
            &peer,
            "fill-v",
            1_760_672_481,
            Some(0),
            9,
        ))
        .expect("foreign shard frame");
    wait_queued(&peer, 2).await;
    assert!(notice_facts(&peer, "fill-u").is_none());
    assert!(notice_facts(&peer, "fill-v").is_none());
    assert_eq!(owner.read(&peer, peer.trade_id, false, &counts).manager, 1);
    assert_eq!(
        http_len(&peer),
        targets,
        "a queued foreign fill does not collect"
    );

    let opened = finish_socket(&mut peer);
    let accepted = owner.read(&peer, peer.trade_id, is_complete(&opened.outcome), &counts);
    assert!(accepted.complete && accepted.ready, "{opened:?}");
    assert_eq!(accepted.manager, 1);
    assert_eq!(accepted.cache_trades, 1);
    assert_eq!(peer.ws_events.len(), 0, "commit drains the foreign frames");
    assert_eq!(
        http_len(&peer),
        targets,
        "draining a foreign fill does not recollect"
    );
    assert!(notice_facts(&peer, "fill-u").is_none());
    assert!(notice_facts(&peer, "fill-v").is_none());

    let targets = http_len(&peer);
    peer.notices
        .send(scoped_fill_frame(
            &peer,
            "fill-w",
            1_760_672_482,
            Some(4),
            3,
        ))
        .expect("foreign frame after the grant");
    wait_queued(&peer, 1).await;
    assert!(
        peer.private.ready.load(Ordering::Acquire),
        "a foreign frame leaves the grant"
    );
    assert!(notice_facts(&peer, "fill-w").is_none());
    assert_eq!(owner.read(&peer, peer.trade_id, true, &counts).manager, 1);

    peer.notices
        .send(fill_frame(&peer, TRADE, 1_760_672_490))
        .expect("local frame");
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    while notice_facts(&peer, TRADE).is_none() {
        assert!(
            std::time::Instant::now() < deadline,
            "the local frame was not recorded"
        );
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert!(
        !peer.private.ready.load(Ordering::Acquire),
        "a local frame revokes ready"
    );
    // The local frame is already queued. `recover_socket` rejects that queue.
    let recovered = peer
        .private
        .recover(&mut peer.ws_events, &mut peer.requests, &peer.refresh_again)
        .await
        .expect("one recovery after the local frame");
    let replay = peer.drain();
    assert_eq!(count_trade(&replay, peer.trade_id), 0, "{recovered:?}");
    assert!(http_len(&peer) > targets, "the local frame recovers once");
    assert_eq!(owner.read(&peer, peer.trade_id, false, &counts).manager, 1);
    drop(owner);
    peer.shutdown().await;
}

fn fill_reports_command(
    peer: &ProofPeer,
) -> nautilus_common::messages::execution::GenerateFillReports {
    nautilus_common::messages::execution::GenerateFillReports::new(
        nautilus_core::UUID4::new(),
        UnixNanos::from(10_000),
        Some(peer.instrument_id),
        Some(VENUE_ORDER.into()),
        None,
        None,
        None,
        None,
    )
}

fn omit_local_fill(peer: &ProofPeer) {
    let mut books = peer.books.lock().expect("books");
    books.fail_live_fills_after = None;
    books.fail_historical_fills_after = None;
    books.fills = serde_json::json!({"fills": [], "cursor": ""});
    books.historical_fills = serde_json::json!({"fills": [], "cursor": ""});
    books.orders["orders"][0]["fill_count_fp"] = "0.00".into();
    books.orders["orders"][0]["remaining_count_fp"] = "2.00".into();
    books.positions["market_positions"][0]["position_fp"] = "0.00".into();
}

fn restore_local_fill(peer: &ProofPeer, fill: &serde_json::Value, historical: bool) {
    let mut books = peer.books.lock().expect("books");
    books.fail_live_fills_after = None;
    books.fail_historical_fills_after = None;
    books.orders["orders"][0]["fill_count_fp"] = "1.00".into();
    books.orders["orders"][0]["remaining_count_fp"] = "1.00".into();
    books.positions["market_positions"][0]["position_fp"] = "1.00".into();
    let page = serde_json::json!({"fills": [fill], "cursor": ""});
    if historical {
        books.fills = serde_json::json!({"fills": [], "cursor": ""});
        books.historical_fills = page;
    } else {
        books.fills = page;
        books.historical_fills = serde_json::json!({"fills": [], "cursor": ""});
    }
}

async fn assert_withheld_then_applied(peer: &mut ProofPeer, historical: bool) {
    // The historical entry point has already moved the fill off the live book.
    let original = {
        let books = peer.books.lock().expect("books");
        let page = if historical {
            &books.historical_fills
        } else {
            &books.fills
        };
        let fill = page["fills"][0].clone();
        assert!(
            fill.is_object(),
            "the retained fill is missing from its book"
        );
        fill
    };
    omit_local_fill(peer);
    let missing = peer.recover().await;
    assert!(
        matches!(missing, RecoveryOutcome::Incomplete(_)),
        "{missing:?}"
    );
    assert!(!peer.private.ready.load(Ordering::Acquire));
    let finish = peer.private.finish_retained(&mut peer.receiver);
    assert!(
        matches!(finish.outcome, RecoveryOutcome::Incomplete(_)),
        "{finish:?}"
    );
    assert!(rest_contains(peer, TRADE));
    assert!(!rest_contains(peer, "fill-u"));

    restore_local_fill(peer, &original, historical);
    let outcome = peer.recover().await;
    let events = peer.drain();
    let counts = Counts {
        adapter: count_trade(&events, peer.trade_id),
        ..Counts::new()
    };
    let owner = Owner::new(peer, &counts, true);
    let (_others, held) = split_held(events, peer.trade_id);
    let OrderEventAny::Filled(fill) = held.expect("one application") else {
        panic!("the restored fill is an OrderFilled");
    };
    assert_eq!(fill.last_qty.as_decimal(), Decimal::ONE);
    assert_eq!(
        fill.commission.map(|money| money.as_decimal()),
        Some(Decimal::new(1, 4))
    );
    owner
        .engine
        .borrow_mut()
        .process(&OrderEventAny::Filled(fill));
    let opened = peer.private.finish_retained(&mut peer.receiver);
    let accepted = owner.read(peer, peer.trade_id, is_complete(&opened.outcome), &counts);
    assert!(
        accepted.complete && accepted.ready,
        "{opened:?} from {outcome:?}"
    );
    assert_eq!(accepted.manager, 1);
    assert_eq!(accepted.cache_trades, 1);
    assert_eq!(accepted.state, Some(ApplicationState::Accepted));

    let replay = peer.recover().await;
    let replay_events = peer.drain();
    assert_eq!(count_trade(&replay_events, peer.trade_id), 0);
    open_observed_replay(peer, &replay);
    let again = owner.read(peer, peer.trade_id, true, &counts);
    assert_eq!(again.manager, 1);
    assert_eq!(again.cache_trades, 1);
    drop(owner);
}

async fn grant_without_local_fill(peer: &mut ProofPeer) -> serde_json::Value {
    let fill = peer.books.lock().expect("books").fills["fills"][0].clone();
    omit_local_fill(peer);
    let outcome = peer.recover().await;
    assert_eq!(count_trade(&peer.drain(), peer.trade_id), 0);
    open_observed_replay(peer, &outcome);
    fill
}

fn report_cache(peer: &ProofPeer) -> Rc<RefCell<Cache>> {
    let cache = Rc::new(RefCell::new(Cache::default()));
    stage_account(
        &cache,
        peer.emitted_account.as_ref().expect("worker account"),
    );
    cache
        .borrow_mut()
        .add_order(peer.cached_order.clone(), None, None, false)
        .unwrap();
    cache
}

async fn run_fill_report(
    client: &super::super::KalshiExecutionClient,
    peer: &ProofPeer,
    mass: bool,
) -> anyhow::Result<()> {
    use nautilus_common::clients::ExecutionClient;

    if mass {
        client.generate_mass_status(None).await.map(|_| ())
    } else {
        client
            .generate_fill_reports(fill_reports_command(peer))
            .await
            .map(|_| ())
    }
}

#[rstest]
#[case::live_fill_report(false)]
#[case::archived_mass_status(true)]
#[tokio::test]
async fn piece7_owner_revokes_over_pending_worker_intake(#[case] historical: bool) {
    let mut peer = ProofPeer::open().await;
    let mut original = grant_without_local_fill(&mut peer).await;
    let client = admission_client(&peer, report_cache(&peer));
    let epoch = peer.ws.connection_epoch().unwrap();
    let ts = nautilus_core::time::get_atomic_clock_realtime().get_time_ns();
    let time = jiff::Timestamp::from_nanosecond(i128::from(ts.as_u64()))
        .unwrap()
        .to_string();
    original["created_time"] = time.clone().into();
    restore_local_fill(&peer, &original, historical);

    let path = if historical {
        "/historical/fills?"
    } else {
        "/portfolio/fills?"
    };
    let next_page = |target: &str| target.starts_with(path) && target.contains("cursor=next");
    {
        let mut books = peer.books.lock().expect("books");
        books.orders["orders"][0]["last_update_time"] = time.clone().into();
        books.positions["market_positions"][0]["last_updated_ts"] = time.into();
        if historical {
            books.historical_fills["cursor"] = "next".into();
        } else {
            books.fills["cursor"] = "next".into();
        }
    }

    {
        let (_socket, mut receiver) = tokio::sync::mpsc::unbounded_channel();
        let (_sender, mut requests) = tokio::sync::mpsc::unbounded_channel();
        let worker = peer
            .private
            .recover(&mut receiver, &mut requests, &peer.refresh_again);
        tokio::pin!(worker);
        park_after_request(&peer, http_len(&peer), next_page, worker.as_mut()).await;
        assert_eq!(obligation_floor(&peer), Some(ts));
        {
            let state = peer.private.state.lock().unwrap();
            let registry = state.registry.lock().unwrap();
            assert!(registry.rest_rows()[&peer.trade_id].terms.is_none());
            assert!(!registry.is_accepted(peer.client_id, peer.trade_id));
        }
        assert!(peer.private.ready.load(Ordering::Acquire));
        assert!(passive_connected(&client));
        assert!(peer.requests.is_empty());

        {
            let mut books = peer.books.lock().expect("books");
            if historical {
                books.fail_historical_fills_after = Some(books.historical_fill_hits + 1);
            } else {
                books.fail_live_fills_after = Some(books.live_fill_hits + 1);
            }
        }
        let report = run_fill_report(&client, &peer, historical);
        tokio::pin!(report);
        park_after_request(&peer, http_len(&peer), next_page, report.as_mut()).await;
        assert_eq!(obligation_floor(&peer), Some(ts));
        assert_eq!(peer.ws.connection_epoch(), Some(epoch));
        assert!(!peer.private.ready.load(Ordering::Acquire));
        assert!(!passive_connected(&client));
        assert_eq!(peer.requests.len(), 1);

        let error = report.await.expect_err("the owner's second page fails");
        assert!(format!("{error:#}").contains("500"), "{error:#}");
    }
    assert_eq!(obligation_floor(&peer), Some(ts));
    assert!(!passive_connected(&client));
    assert!(matches!(
        peer.requests.try_recv(),
        Ok(PrivateStreamCommand::Refresh)
    ));
    assert!(
        peer.requests.is_empty(),
        "failure preserves the debt without another refresh"
    );

    drop(client);
    assert_withheld_then_applied(&mut peer, historical).await;
    peer.shutdown().await;
}

#[tokio::test]
async fn piece7_covered_reports_preserve_the_worker_grant() {
    let mut peer = ProofPeer::open().await;
    let recovered = peer.recover().await;
    let events = peer.drain();
    let counts = Counts {
        adapter: count_trade(&events, peer.trade_id),
        ..Counts::new()
    };
    let owner = Owner::new(&peer, &counts, true);
    let (_, held) = split_held(events, peer.trade_id);
    owner.engine.borrow_mut().process(&held.expect("held T1"));
    open_observed_replay(&mut peer, &recovered);
    stage_account(&owner.cache, peer.emitted_account.as_ref().unwrap());
    let client = admission_client(&peer, Rc::clone(&owner.cache));
    assert!(passive_connected(&client));
    assert_eq!(obligation_floor(&peer), None);

    for mass in [false, true] {
        run_fill_report(&client, &peer, mass).await.unwrap();
        assert!(passive_connected(&client));
        assert!(peer.requests.is_empty());
        assert_eq!(obligation_floor(&peer), None);
        assert!(!rest_contains(&peer, TRADE));
    }

    // A raw time can differ while the recorded engine event still proves delivery.
    {
        let mut books = peer.books.lock().unwrap();
        books.fills["fills"][0]["created_time"] = "2026-10-17T03:31:30.000000001Z".into();
        books.fills["cursor"] = "next".into();
        books.fail_live_fills_after = Some(books.live_fill_hits + 1);
    }
    let error = run_fill_report(&client, &peer, false).await.unwrap_err();
    assert!(format!("{error:#}").contains("500"), "{error:#}");
    assert!(passive_connected(&client));
    assert!(peer.requests.is_empty());
    assert_eq!(obligation_floor(&peer), None);
    let reading = owner.read(&peer, peer.trade_id, true, &counts);
    assert_eq!(reading.manager, 1);
    assert_eq!(reading.cache_trades, 1);
    assert_eq!(count_trade(&peer.drain(), peer.trade_id), 0);

    drop(client);
    drop(owner);
    peer.shutdown().await;
}

/// Case 3. Both entry points revoke a worker grant before a failed next page.
#[tokio::test]
async fn piece7_failed_second_page_keeps_page_one() {
    use std::{
        future::{Future, poll_fn},
        task::Poll,
    };

    for historical in [false, true] {
        let mut peer = ProofPeer::open().await;
        let original = grant_without_local_fill(&mut peer).await;
        let client = admission_client(&peer, report_cache(&peer));
        assert!(passive_connected(&client));
        restore_local_fill(&peer, &original, historical);
        {
            let mut books = peer.books.lock().expect("books");
            if historical {
                books.historical_fills["cursor"] = "next".into();
                books.fail_historical_fills_after = Some(books.historical_fill_hits + 1);
            } else {
                let mut extra = original.clone();
                extra["fill_id"] = "fill-u".into();
                extra["trade_id"] = "fill-u".into();
                extra["order_id"] = "order-b".into();
                books.fills["fills"].as_array_mut().unwrap().push(extra);
                books.fills["cursor"] = "next".into();
                books.fail_live_fills_after = Some(books.live_fill_hits + 1);
            }
        }
        {
            let report = run_fill_report(&client, &peer, historical);
            tokio::pin!(report);
            tokio::time::timeout(
                std::time::Duration::from_secs(15),
                poll_fn(|cx| {
                    assert!(
                        report.as_mut().poll(cx).is_pending(),
                        "report exited before the page fence"
                    );
                    if rest_contains(&peer, TRADE) {
                        Poll::Ready(())
                    } else {
                        Poll::Pending
                    }
                }),
            )
            .await
            .expect("report waits on page two");

            assert_eq!(obligation_floor(&peer), Some(UnixNanos::from(T1_NANOS)));
            assert!(!rest_contains(&peer, "fill-u"));
            assert!(!peer.private.ready.load(Ordering::Acquire));
            assert!(!passive_connected(&client));
            assert_eq!(peer.requests.len(), 1, "page one requested recovery");

            let error = report.await.expect_err("page two fails");
            assert!(format!("{error:#}").contains("500"), "{error:#}");
        }
        assert!(rest_contains(&peer, TRADE));
        assert_eq!(obligation_floor(&peer), Some(UnixNanos::from(T1_NANOS)));
        assert!(!peer.private.ready.load(Ordering::Acquire));
        assert!(!passive_connected(&client));
        assert!(matches!(
            peer.requests.try_recv(),
            Ok(PrivateStreamCommand::Refresh)
        ));
        assert!(
            peer.requests.is_empty(),
            "failure did not request a second refresh"
        );

        drop(client);
        assert_withheld_then_applied(&mut peer, historical).await;
        peer.shutdown().await;
    }
}

#[tokio::test]
async fn piece7_coverage_error_keeps_revocation() {
    use nautilus_common::clients::ExecutionClient;

    for mass in [false, true] {
        let mut peer = ProofPeer::open().await;
        let mut original = grant_without_local_fill(&mut peer).await;
        let cache = report_cache(&peer);
        let mut client = admission_client(&peer, Rc::clone(&cache));
        client.definitions = Arc::clone(&peer.private.definitions);
        assert!(passive_connected(&client));
        let venue = if mass { VENUE_ORDER } else { "order-pending" };
        if !mass {
            let mut pending = OrderTestBuilder::new(OrderType::Limit)
                .trader_id(peer.cached_order.trader_id())
                .strategy_id(peer.strategy_id)
                .instrument_id(peer.instrument_id)
                .client_order_id("client-pending".into())
                .side(OrderSide::Buy)
                .quantity(Quantity::from("2.00"))
                .price(Price::from("0.600000"))
                .build();
            peer.private
                .state
                .lock()
                .unwrap()
                .submit(
                    &mut pending,
                    Decimal::new(120, 2),
                    None,
                    &peer.private.emitter,
                )
                .unwrap();
            assert!(pending.venue_order_id().is_none());
            cache
                .borrow_mut()
                .add_order(pending, None, None, false)
                .unwrap();
            client.refresh = None;
            original["order_id"] = venue.into();
            let mut books = peer.books.lock().expect("books");
            let mut order = books.orders["orders"][0].clone();
            order["order_id"] = venue.into();
            order["client_order_id"] = "client-pending".into();
            books.orders["orders"].as_array_mut().unwrap().push(order);
        }

        {
            let mut books = peer.books.lock().expect("books");
            books.fills = serde_json::json!({"fills": [original], "cursor": ""});
            let order = books.orders["orders"]
                .as_array_mut()
                .unwrap()
                .last_mut()
                .unwrap();
            order["fill_count_fp"] = "2.00".into();
            order["remaining_count_fp"] = "0.00".into();
            order["status"] = "executed".into();
        }
        assert!(passive_connected(&client));
        let error = if mass {
            client
                .generate_mass_status(None)
                .await
                .expect_err("mass coverage shortfall")
        } else {
            let mut command = fill_reports_command(&peer);
            command.venue_order_id = Some(venue.into());
            client
                .generate_fill_reports(command)
                .await
                .expect_err("fill coverage shortfall")
        };
        assert!(
            format!("{error:#}").contains("order fills are not yet completely visible"),
            "{error:#}"
        );
        assert_eq!(obligation_floor(&peer), Some(UnixNanos::from(T1_NANOS)));
        assert!(!peer.private.ready.load(Ordering::Acquire));
        assert!(!passive_connected(&client));
        if mass {
            assert!(matches!(
                peer.requests.try_recv(),
                Ok(PrivateStreamCommand::Refresh)
            ));
        }
        assert!(peer.requests.is_empty());

        {
            let mut books = peer.books.lock().expect("books");
            let order = books.orders["orders"]
                .as_array_mut()
                .unwrap()
                .last_mut()
                .unwrap();
            order["status"] = "resting".into();
            order["fill_count_fp"] = "0.00".into();
            order["remaining_count_fp"] = "2.00".into();
        }
        omit_local_fill(&peer);
        let outcome = peer.recover().await;
        assert!(
            matches!(outcome, RecoveryOutcome::Incomplete(_)),
            "{outcome:?}"
        );
        assert!(!peer.private.ready.load(Ordering::Acquire));
        assert!(rest_contains(&peer, TRADE));
        drop(client);
        peer.shutdown().await;
    }
}

// The position becomes flat at T2, one second before the canceled order's final update.
fn stage_prior_session_fills(peer: &ProofPeer, original: &serde_json::Value) {
    let mut books = peer.books.lock().expect("books");
    let mut prior = books.orders["orders"][0].clone();
    prior["order_id"] = "prior-order".into();
    prior["client_order_id"] = "".into();
    prior["status"] = "canceled".into();
    prior["fill_count_fp"] = "0.75".into();
    prior["remaining_count_fp"] = "0.00".into();
    prior["last_update_time"] = "2026-10-17T03:31:32Z".into();
    books.orders["orders"].as_array_mut().unwrap().push(prior);
    let mut first = original.clone();
    first["order_id"] = "prior-order".into();
    first["fill_id"] = "prior-partial-1".into();
    first["trade_id"] = "prior-partial-1".into();
    first["count_fp"] = "0.25".into();
    let mut second = first.clone();
    second["fill_id"] = "prior-partial-2".into();
    second["trade_id"] = "prior-partial-2".into();
    second["count_fp"] = "0.50".into();
    second["created_time"] = "2026-10-17T03:31:31Z".into();
    books.historical_fills = serde_json::json!({"fills": [first, second], "cursor": ""});
    books.positions["market_positions"][0]["last_updated_ts"] = "2026-10-17T03:31:31Z".into();
}

#[tokio::test]
async fn piece7_historical_omission_preserves_worker_window_and_close() {
    use nautilus_common::clients::ExecutionClient;

    for omitted in [false, true] {
        let mut peer = ProofPeer::open().await;
        let original = grant_without_local_fill(&mut peer).await;
        let counts = Counts::new();
        let owner = Owner::new(&peer, &counts, true);
        stage_account(
            &owner.cache,
            peer.emitted_account.as_ref().expect("worker account"),
        );
        let client = admission_client(&peer, Rc::clone(&owner.cache));
        assert!(passive_connected(&client));
        let start = peer.private.state.lock().unwrap().start;

        if omitted {
            stage_prior_session_fills(&peer, &original);
        }

        let report = client
            .generate_mass_status(None)
            .await
            .unwrap()
            .expect("mass status");
        assert!(report.fill_reports().is_empty());
        assert!(
            !report
                .order_reports()
                .contains_key(&VenueOrderId::from("prior-order"))
        );
        assert_eq!(report.reports_complete(), !omitted);
        assert_eq!(peer.private.state.lock().unwrap().start, start);
        assert_eq!(obligation_floor(&peer), None);
        assert!(!rest_contains(&peer, "prior-partial-1"));
        assert!(!rest_contains(&peer, "prior-partial-2"));
        assert!(peer.requests.is_empty());
        assert!(passive_connected(&client));

        let before = http_len(&peer);
        let outcome = peer.recover().await;
        let events = peer.drain();
        for trade in [TRADE, "prior-partial-1", "prior-partial-2"] {
            assert_eq!(count_trade(&events, trade.into()), 0);
        }
        open_observed_replay(&mut peer, &outcome);
        let targets = peer.http_targets.lock().expect("targets");
        let min_ts = format!(
            "min_ts={}",
            (start.as_u64() / 1_000_000_000).saturating_sub(1)
        );
        assert!(
            targets[before..]
                .iter()
                .any(|target| target.starts_with("/historical/fills?") && target.contains(&min_ts)),
            "{:?}",
            &targets[before..]
        );
        drop(targets);
        assert_eq!(obligation_floor(&peer), None);

        let (sender, _registration, close, mut output) = arm_close(&peer, &owner);
        assert!(super::super::settlement::publish_close(&sender, close).unwrap());
        assert!(matches!(
            output.try_recv(),
            Ok(DataEvent::Data(Data::InstrumentClose(_)))
        ));
        assert_eq!(counts.manager.load(Ordering::SeqCst), 0);

        drop(client);
        drop(owner);
        peer.shutdown().await;
    }
}

#[rstest]
#[case::matching_before_page(true, false, Some("prior-order"), true, true)]
#[case::matching_after_deferral(true, true, Some("prior-order"), true, true)]
#[case::legacy_after_deferral(true, true, None, true, true)]
#[case::marketless_before_page(true, false, None, false, true)]
#[case::marketless_after_deferral(true, true, None, false, true)]
#[case::unrelated_order(true, true, Some("other-order"), true, false)]
#[case::notice_alone(false, false, Some("prior-order"), true, false)]
#[case::marketless_notice_alone(false, false, None, false, false)]
#[tokio::test]
async fn piece7_omission_checks_queued_notices(
    #[case] has_history: bool,
    #[case] after_deferral: bool,
    #[case] order: Option<&str>,
    #[case] has_market: bool,
    #[case] local_history: bool,
) {
    use nautilus_common::clients::ExecutionClient;

    let mut peer = ProofPeer::open_fill_socket().await;
    settle_socket(&mut peer).await;
    let original = grant_without_local_fill(&mut peer).await;
    let counts = Counts::new();
    let owner = Owner::new(&peer, &counts, true);
    stage_account(&owner.cache, peer.emitted_account.as_ref().unwrap());
    let client = admission_client(&peer, report_cache(&peer));
    assert!(passive_connected(&client));
    let start = peer.private.state.lock().unwrap().start;
    if has_history {
        stage_prior_session_fills(&peer, &original);
    }

    let queued = Arc::new(tokio::sync::Notify::new());
    peer.ws.wrap_execution_intake(|intake| {
        Arc::new({
            let queued = Arc::clone(&queued);
            move |message| {
                let notice = intake(message);
                queued.notify_one();
                notice
            }
        })
    });
    let second = T1_NANOS + 1_000_000_000;
    let trade = if order == Some("other-order") {
        "other-partial-2"
    } else {
        "prior-partial-2"
    };
    let mut frame: serde_json::Value =
        serde_json::from_str(&fill_frame(&peer, trade, second / 1_000_000_000)).unwrap();
    if let Some(id) = order {
        frame["msg"]["order_id"] = id.into();
    } else {
        frame["msg"].as_object_mut().unwrap().remove("order_id");
    }
    if !has_market {
        frame["msg"]
            .as_object_mut()
            .unwrap()
            .remove("market_ticker");
    }

    let before = http_len(&peer);
    let (report, queued_notice) = {
        let report = client.generate_mass_status(None);
        tokio::pin!(report);
        if after_deferral {
            park_after_request(
                &peer,
                before,
                |target| target.starts_with("/markets/"),
                report.as_mut(),
            )
            .await;
            assert!(!rest_contains(&peer, "prior-partial-1"));
            assert!(!rest_contains(&peer, "prior-partial-2"));
            assert!(peer.requests.is_empty());
            assert!(passive_connected(&client));
        }

        peer.notices.send(frame.to_string()).unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(5), queued.notified())
            .await
            .unwrap();
        peer.ws.with_producer_epoch(|_| ());
        assert_eq!(peer.ws_events.len(), 1);
        let notice = notice_facts(&peer, trade).unwrap();
        let (_, sequence, covered, floor) = notice;
        assert_eq!(sequence, 0, "the worker has not consumed the notice");
        assert!(!covered);
        assert_eq!(floor, UnixNanos::from(second));
        assert_eq!(obligation_floor(&peer), Some(UnixNanos::from(second)));
        assert!(!passive_connected(&client));
        (report.await, notice)
    };

    let expected_floor = if local_history { T1_NANOS } else { second };
    if local_history {
        let error = report.expect_err("related notice forbids omission");
        assert!(matches!(
            error.downcast_ref::<RecoveryContextError>(),
            Some(RecoveryContextError::Order)
        ));
        {
            let state = peer.private.state.lock().unwrap();
            let registry = state.registry.lock().unwrap();
            for (trade, ts) in [("prior-partial-1", T1_NANOS), ("prior-partial-2", second)] {
                let fill = &registry.rest_rows()[&TradeId::from(trade)];
                assert_eq!(fill.venue_order_id, "prior-order");
                assert_eq!(fill.ticker, peer.instrument_id.symbol.as_str());
                assert_eq!(fill.ts_event, UnixNanos::from(ts));
            }
        }
        assert!(matches!(
            peer.requests.try_recv(),
            Ok(PrivateStreamCommand::Refresh)
        ));
    } else {
        let report = report.unwrap().expect("mass status");
        assert!(report.fill_reports().is_empty());
        assert_eq!(report.reports_complete(), !has_history);
        assert!(!rest_contains(&peer, "prior-partial-1"));
        assert!(!rest_contains(&peer, "prior-partial-2"));
    }
    assert_eq!(peer.ws_events.len(), 1);
    assert_eq!(notice_facts(&peer, trade), Some(queued_notice));
    assert!(peer.requests.is_empty());
    assert_eq!(peer.private.state.lock().unwrap().start, start);
    assert_eq!(
        obligation_floor(&peer),
        Some(UnixNanos::from(expected_floor))
    );
    assert!(!peer.private.ready.load(Ordering::Acquire));
    assert!(!passive_connected(&client));

    // Compare the effective read with the notice alone, excluding another observation of the rows.
    omit_local_fill(&peer);
    let before = http_len(&peer);
    let result = peer
        .private
        .recover(&mut peer.receiver, &mut peer.requests, &peer.refresh_again)
        .await;
    assert!(!result.as_ref().is_ok_and(is_complete), "{result:?}");
    let min_ts = format!("min_ts={}", expected_floor / 1_000_000_000 - 1);
    let targets = peer.http_targets.lock().unwrap();
    assert!(
        targets[before..]
            .iter()
            .any(|target| target.starts_with("/historical/fills?") && target.contains(&min_ts)),
        "{:?}",
        &targets[before..]
    );
    drop(targets);
    assert_eq!(count_trade(&peer.drain(), trade.into()), 0);

    let (sender, _registration, close, mut output) = arm_close(&peer, &owner);
    let close_allowed = !has_market && !local_history;
    assert_eq!(
        super::super::settlement::publish_close(&sender, close).unwrap(),
        close_allowed
    );
    if close_allowed {
        assert!(matches!(
            output.try_recv(),
            Ok(DataEvent::Data(Data::InstrumentClose(_)))
        ));
    }
    assert!(output.try_recv().is_err());
    assert_eq!(counts.manager.load(Ordering::SeqCst), 0);
    drop(client);
    drop(owner);
    peer.shutdown().await;
}

#[rstest]
#[case::before_order_assembly(false)]
#[case::after_omission_proposed(true)]
#[tokio::test]
async fn piece7_late_cache_context_uses_ordinary_reports(#[case] after_proposal: bool) {
    use nautilus_common::clients::ExecutionClient;

    let mut peer = ProofPeer::open().await;
    let original = grant_without_local_fill(&mut peer).await;
    stage_prior_session_fills(&peer, &original);
    {
        let mut books = peer.books.lock().unwrap();
        books.orders["orders"][1]["client_order_id"] = "prior-client".into();
        let mut unfilled = books.orders["orders"][1].clone();
        books.orders["orders"][1]["status"] = "executed".into();
        books.orders["orders"][1]["initial_count_fp"] = "0.75".into();
        unfilled["client_order_id"] = "".into();
        unfilled["order_id"] = "zz-unfilled".into();
        unfilled["fill_count_fp"] = "0.00".into();
        books.orders["orders"]
            .as_array_mut()
            .unwrap()
            .push(unfilled);
    }

    let cache = report_cache(&peer);
    let client = admission_client(&peer, Rc::clone(&cache));
    let report = client.generate_mass_status(None);
    tokio::pin!(report);
    let before = http_len(&peer);
    let targeted = |target: &str| {
        target.starts_with("/portfolio/fills?") && target.contains("order_id=zz-unfilled")
    };
    if after_proposal {
        park_after_request(&peer, before, targeted, report.as_mut()).await;
    } else {
        park_after_request(
            &peer,
            before,
            |target| target.starts_with("/portfolio/positions?"),
            report.as_mut(),
        )
        .await;
    }
    assert!(passive_connected(&client));
    assert!(!rest_contains(&peer, "prior-partial-1"));

    let id = "prior-client".into();
    let venue = "prior-order".into();
    let trader = peer.cached_order.trader_id();
    let mut order = OrderTestBuilder::new(OrderType::Limit)
        .trader_id(trader)
        .strategy_id(peer.strategy_id)
        .instrument_id(peer.instrument_id)
        .client_order_id(id)
        .side(OrderSide::Buy)
        .quantity(Quantity::from("0.75"))
        .price(Price::from("0.600000"))
        .build();
    let ts = UnixNanos::from(T1_NANOS - 30_000_000_000);
    order
        .apply(OrderEventAny::Submitted(OrderSubmitted::new(
            trader,
            peer.strategy_id,
            peer.instrument_id,
            id,
            peer.account_id,
            nautilus_core::UUID4::new(),
            ts,
            ts,
        )))
        .unwrap();
    order
        .apply(OrderEventAny::Accepted(OrderAccepted::new(
            trader,
            peer.strategy_id,
            peer.instrument_id,
            id,
            venue,
            peer.account_id,
            nautilus_core::UUID4::new(),
            ts,
            ts,
            false,
        )))
        .unwrap();
    cache
        .borrow_mut()
        .add_order(order, None, None, false)
        .unwrap();

    if !after_proposal {
        park_after_request(&peer, before, targeted, report.as_mut()).await;
        assert!(!passive_connected(&client));
        assert_eq!(obligation_floor(&peer), Some(UnixNanos::from(T1_NANOS)));
    }

    let mass = report.await.unwrap().expect("mass status");
    assert_eq!(mass.order_reports()[&venue].client_order_id, Some(id));
    let fills = &mass.fill_reports()[&venue];
    assert_eq!(fills.len(), 2);
    assert!(fills.iter().all(|fill| fill.client_order_id == Some(id)));
    assert!(!passive_connected(&client));
    assert_eq!(obligation_floor(&peer), Some(UnixNanos::from(T1_NANOS)));
    assert!(matches!(
        peer.requests.try_recv(),
        Ok(PrivateStreamCommand::Refresh)
    ));
    assert!(peer.requests.is_empty());
    peer.shutdown().await;
}

#[rstest]
#[case::empty(false)]
#[case::contradictory_fill(true)]
#[tokio::test]
async fn piece7_external_order_fill_probe_is_read_only(#[case] contradictory: bool) {
    use nautilus_common::clients::ExecutionClient;

    let mut peer = ProofPeer::open().await;
    let original = grant_without_local_fill(&mut peer).await;
    let counts = Counts::new();
    let owner = Owner::new(&peer, &counts, true);
    stage_prior_session_fills(&peer, &original);
    let fill = {
        let mut books = peer.books.lock().unwrap();
        books.orders["orders"][1]["fill_count_fp"] = "0.00".into();
        let fill = books.historical_fills["fills"][0].clone();
        books.historical_fills = serde_json::json!({"fills": [], "cursor": ""});
        fill
    };
    let client = admission_client(&peer, report_cache(&peer));
    let start = peer.private.state.lock().unwrap().start;
    let report = client.generate_mass_status(None);
    tokio::pin!(report);
    let before = http_len(&peer);
    park_after_request(
        &peer,
        before,
        |target| target.starts_with("/portfolio/positions?"),
        report.as_mut(),
    )
    .await;
    assert!(passive_connected(&client));
    assert_eq!(obligation_floor(&peer), None);
    if contradictory {
        peer.books.lock().unwrap().fills = serde_json::json!({"fills": [fill], "cursor": ""});
    }

    let result = report.await;
    if contradictory {
        let error = result.expect_err("the nominally unfilled order has a fill");
        assert!(format!("{error:#}").contains("external order recovery lacks command metadata"));
    } else {
        let mass = result.unwrap().expect("mass status");
        assert!(
            !mass
                .order_reports()
                .contains_key(&VenueOrderId::from("prior-order"))
        );
        assert!(mass.fill_reports().is_empty());
    }
    assert!(
        peer.http_targets.lock().unwrap()[before..]
            .iter()
            .any(|target| {
                target.starts_with("/portfolio/fills?") && target.contains("order_id=prior-order")
            })
    );
    assert_eq!(peer.private.state.lock().unwrap().start, start);
    assert!(peer.private.ready.load(Ordering::Acquire));
    assert!(passive_connected(&client));
    assert!(!rest_contains(&peer, "prior-partial-1"));
    assert_eq!(obligation_floor(&peer), None);
    assert!(peer.requests.is_empty());

    let (sender, _registration, close, mut output) = arm_close(&peer, &owner);
    assert!(super::super::settlement::publish_close(&sender, close).unwrap());
    assert!(matches!(
        output.try_recv(),
        Ok(DataEvent::Data(Data::InstrumentClose(_)))
    ));
    assert_eq!(counts.manager.load(Ordering::SeqCst), 0);
    peer.shutdown().await;
}

fn position_net(owner: &Owner, peer: &ProofPeer) -> Decimal {
    owner
        .cache
        .borrow()
        .positions_open(None, Some(&peer.instrument_id), None, None, None)
        .into_iter()
        .map(|position| position.signed_qty)
        .sum()
}

fn arm_close(
    peer: &ProofPeer,
    owner: &Owner,
) -> (
    EventSender<DataEvent>,
    super::super::settlement::Registration,
    InstrumentClose,
    tokio::sync::mpsc::UnboundedReceiver<DataEvent>,
) {
    arm_close_at(peer, owner, Price::from("1.000000"))
}

fn arm_close_at(
    peer: &ProofPeer,
    owner: &Owner,
    close_price: Price,
) -> (
    EventSender<DataEvent>,
    super::super::settlement::Registration,
    InstrumentClose,
    tokio::sync::mpsc::UnboundedReceiver<DataEvent>,
) {
    let session = peer
        .private
        .state
        .lock()
        .expect("private state")
        .session
        .clone();
    let mut account = peer
        .emitted_account
        .clone()
        .expect("the pass reported an account");
    account.info = Some(nautilus_core::Params::new(
        [("kalshi_session".into(), serde_json::Value::String(session))].into(),
    ));
    stage_account(&owner.cache, &account);
    let ts = UnixNanos::from(1_792_800_000_000_000_000);
    let close = InstrumentClose::new(
        peer.instrument_id,
        close_price,
        InstrumentCloseType::ContractExpired,
        ts,
        ts,
    );
    let open = {
        let state = peer.private.state.lock().expect("private state");
        state
            .registry
            .lock()
            .expect("fill registry")
            .open_fill_instruments()
    };
    {
        let state = peer.private.state.lock().expect("private state");
        let mut barrier = state.barrier.lock().expect("settlement barrier");
        barrier.track(peer.instrument_id);
        barrier
            .prepare(
                peer.instrument_id,
                close.close_price.as_decimal(),
                ts,
                position_net(owner, peer),
            )
            .expect("arm the close");
        barrier.observe(&owner.cache.borrow(), peer.account_id, &open);
    }
    let (raw, output) = tokio::sync::mpsc::unbounded_channel();
    let sender: EventSender<DataEvent> = raw.into();
    let barrier = Arc::clone(&peer.private.state.lock().expect("private state").barrier);
    let registry = Arc::clone(&peer.private.state.lock().expect("private state").registry);
    let registration =
        super::super::settlement::Registration::new(sender.clone(), &barrier, &registry);
    (sender, registration, close, output)
}

async fn accept_socket(peer: &mut ProofPeer) -> (Owner, Counts) {
    settle_socket(peer).await;
    let _outcome = recover_socket(peer).await;
    let events = peer.drain();
    let counts = Counts {
        adapter: count_trade(&events, peer.trade_id),
        ..Counts::new()
    };
    let owner = Owner::new(peer, &counts, true);
    let (_others, held) = split_held(events, peer.trade_id);
    owner.engine.borrow_mut().process(&held.expect("held T1"));
    let opened = finish_socket(peer);
    let accepted = owner.read(peer, peer.trade_id, is_complete(&opened.outcome), &counts);
    assert!(accepted.complete && accepted.ready, "{opened:?}");
    assert_eq!(accepted.manager, 1);
    assert_eq!(accepted.cache_trades, 1);
    (owner, counts)
}

/// Case 4. Live fill debt withholds the close. A covered applied partial releases it once.
#[tokio::test]
async fn piece7_late_partial_withholds_close_until_covered() {
    let mut peer = ProofPeer::open_fill_socket().await;
    let (owner, counts) = accept_socket(&mut peer).await;
    let (sender, registration, close, mut output) = arm_close(&peer, &owner);
    peer.notices
        .send(fill_frame(&peer, TRADE_TWO, TRADE_TWO_TS))
        .expect("late T2");
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    while notice_facts(&peer, TRADE_TWO).is_none() {
        assert!(std::time::Instant::now() < deadline, "T2 was not recorded");
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert!(!super::super::settlement::publish_close(&sender, close).expect("close check"));
    assert!(output.try_recv().is_err(), "debt sends no close");
    assert!(
        peer.private
            .state
            .lock()
            .expect("private state")
            .barrier
            .lock()
            .expect("barrier")
            .requested()
            .iter()
            .any(|(id, _, _)| *id == peer.instrument_id),
        "the close stays pending"
    );
    let decision = peer
        .private
        .recover(&mut peer.ws_events, &mut peer.requests, &peer.refresh_again)
        .await;
    match decision {
        Ok(outcome) => assert!(!is_complete(&outcome), "{outcome:?}"),
        Err(error) => assert!(!format!("{error:#}").contains("Complete"), "{error:#}"),
    }
    let withheld = finish_socket(&mut peer);
    assert!(!is_complete(&withheld.outcome), "{withheld:?}");
    assert!(notice_facts(&peer, TRADE_TWO).is_some());
    assert_eq!(owner.read(&peer, peer.trade_id, false, &counts).manager, 1);
    drop(registration);
    drop(owner);
    peer.shutdown().await;

    let mut peer = ProofPeer::open_fill_socket().await;
    let (owner, counts) = accept_socket(&mut peer).await;
    let (sender, registration, close, mut output) = arm_close(&peer, &owner);
    // The applied partial's notice is recorded by the same registry writer the
    // socket hook uses. Nothing is queued, so the covering read can finish.
    let message: KalshiWsMessage =
        serde_json::from_str(&fill_frame(&peer, TRADE, 1_760_672_490)).expect("local frame");
    assert!(matches!(
        peer.private.test_admit(message),
        ExecutionNotice::Fill(..)
    ));
    assert!(notice_facts(&peer, TRADE).is_some());
    assert!(!super::super::settlement::publish_close(&sender, close).expect("held close"));
    assert!(output.try_recv().is_err());
    // The refused request still occupies the barrier. Withdraw it so this covering
    // read stays the pre-settlement fill collection, then arm the close again.
    {
        let state = peer.private.state.lock().expect("private state");
        state
            .barrier
            .lock()
            .expect("barrier")
            .withdraw_unreleased(peer.instrument_id);
    }

    let covered = recover_socket(&mut peer).await;
    let covered_events = peer.drain();
    assert_eq!(
        count_trade(&covered_events, peer.trade_id),
        0,
        "{covered:?}"
    );
    let finish = finish_socket(&mut peer);
    assert!(
        is_complete(&finish.outcome),
        "fresh REST covers the applied partial: {finish:?}"
    );
    let open = {
        let state = peer.private.state.lock().expect("private state");
        state
            .registry
            .lock()
            .expect("fill registry")
            .open_fill_instruments()
    };
    {
        let state = peer.private.state.lock().expect("private state");
        let mut barrier = state.barrier.lock().expect("barrier");
        barrier
            .prepare(
                peer.instrument_id,
                close.close_price.as_decimal(),
                close.ts_event,
                position_net(&owner, &peer),
            )
            .expect("re-arm the covered close");
        barrier.observe(&owner.cache.borrow(), peer.account_id, &open);
    }
    // The recovered exposure has a payout, so the held close also needs
    // an independently sampled balance after the settlement was armed.
    assert!(!super::super::settlement::publish_close(&sender, close).unwrap());
    {
        let mut state = peer.private.state.lock().unwrap();
        state.install_worker_generation();
        state.note_worker_spawned();
        state.release_worker_generation();
    }
    let refresh = super::super::account::AccountRefresh {
        config: peer.private.config.clone(),
        http: peer.private.http.clone(),
        emitter: peer.private.emitter.clone(),
        state: Arc::clone(&peer.private.state),
        ws: peer.ws.clone(),
        cancellation: CancellationToken::new(),
        ready: Arc::clone(&peer.private.ready),
    };
    assert!(refresh.refresh(false).await.unwrap());
    let account = take_account(&mut peer);
    assert!(account.is_reported);
    stage_account(&owner.cache, &account);
    peer.private
        .state
        .lock()
        .unwrap()
        .observe_cached(&owner.cache.borrow(), peer.account_id);
    state_registry_retain_other(&peer);
    assert!(
        super::super::settlement::publish_close(&sender, close).expect("covered close"),
        "other-market debt does not veto"
    );
    assert!(matches!(
        output.try_recv().expect("one close"),
        DataEvent::Data(Data::InstrumentClose(actual)) if actual == close
    ));
    assert!(output.try_recv().is_err());
    assert_eq!(owner.read(&peer, peer.trade_id, true, &counts).manager, 1);

    let debt_barrier = Arc::new(std::sync::Mutex::new(
        super::super::settlement::SettlementBarrier::default(),
    ));
    let debt_registry = FillRegistry::shared();
    debt_registry.lock().expect("debt registry").retain_rest(
        "fill-t2",
        "fill-t2",
        peer.instrument_id.symbol.as_str(),
        VENUE_ORDER,
        UnixNanos::from(1),
        None,
    );
    let mut debt_cache = Cache::default();
    let debt_account = session_account(peer.account_id, "");
    debt_cache
        .add_account(nautilus_model::accounts::AccountAny::from(debt_account))
        .expect("debt account");
    {
        let mut barrier = debt_barrier.lock().expect("debt barrier");
        barrier.track(peer.instrument_id);
        barrier
            .prepare(
                peer.instrument_id,
                close.close_price.as_decimal(),
                close.ts_event,
                Decimal::ZERO,
            )
            .expect("arm the debt scope");
        barrier.observe(
            &debt_cache,
            peer.account_id,
            &std::collections::HashSet::new(),
        );
    }
    let _debt =
        super::super::settlement::Registration::new(sender.clone(), &debt_barrier, &debt_registry);
    assert!(!super::super::settlement::publish_close(&sender, close).expect("second scope"));
    assert!(
        output.try_recv().is_err(),
        "a second scope sends no second close"
    );
    drop(registration);
    drop(owner);
    peer.shutdown().await;
}

fn state_registry_retain_other(peer: &ProofPeer) {
    peer.private
        .state
        .lock()
        .expect("private state")
        .registry
        .lock()
        .expect("fill registry")
        .retain_rest(
            "fill-other",
            "fill-other",
            "OTHER-MARKET",
            "order-z",
            UnixNanos::from(1),
            None,
        );
}

fn session_account(id: AccountId, session: &str) -> AccountState {
    let total = Money::new(100.0, Currency::USD());
    let zero = Money::zero(Currency::USD());
    let mut account = AccountState::new(
        id,
        AccountType::Cash,
        vec![AccountBalance::new(total, zero, total)],
        Vec::new(),
        true,
        nautilus_core::UUID4::new(),
        UnixNanos::from(1),
        UnixNanos::from(2),
        Some(Currency::USD()),
    );
    account.info = Some(nautilus_core::Params::new(
        [(
            "kalshi_session".into(),
            serde_json::Value::String(session.to_owned()),
        )]
        .into(),
    ));
    account
}

const SCOPED_PREVIOUS: &str = "KXBTC15M-26OCT162330-30";
const SCOPED_PREVIOUS_EVENT: &str = "KXBTC15M-26OCT162330";
const SCOPED_ORDER: &str = "338eb276-86c9-4a52-b524-90d9270563ac";
const SCOPED_TRADE: &str = "scoped-maker-partial";

struct CutoffArrival {
    collection: u64,
    release: tokio::sync::oneshot::Sender<()>,
}

impl CutoffArrival {
    fn release(self) {
        self.release.send(()).expect("cutoff response open");
    }
}

struct ProofCutoffs {
    arrivals: tokio::sync::mpsc::UnboundedReceiver<CutoffArrival>,
    seen: u64,
}

impl ProofCutoffs {
    async fn next(&mut self, venue: &ScopedProofVenue) -> CutoffArrival {
        let expected = self.seen + 1;
        let arrival = tokio::time::timeout(Duration::from_secs(5), self.arrivals.recv())
            .await
            .ok()
            .flatten()
            .unwrap_or_else(|| {
                panic!(
                    "expected cutoff for collection {expected}, requests {:?}",
                    venue.targets.lock().unwrap()
                )
            });
        assert_eq!(
            arrival.collection,
            expected,
            "{:?}",
            venue.targets.lock().unwrap()
        );
        self.seen = expected;
        arrival
    }
}

struct ScopedProofVenue {
    config: KalshiExecutionClientConfig,
    instrument: BinaryOption,
    balance_start: u64,
    books: Arc<Mutex<serde_json::Value>>,
    targets: Arc<Mutex<Vec<String>>>,
    frames: tokio::sync::mpsc::UnboundedSender<serde_json::Value>,
    http: tokio::task::JoinHandle<()>,
    ws: tokio::task::JoinHandle<()>,
}

impl ScopedProofVenue {
    async fn open() -> Self {
        Self::open_with_cutoff(None).await
    }

    async fn open_with_cutoff(
        cutoff: Option<tokio::sync::mpsc::UnboundedSender<CutoffArrival>>,
    ) -> Self {
        use futures_util::{SinkExt, StreamExt};
        use serde_json::{Value, json};
        use tokio_tungstenite::tungstenite::Message;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let socket = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let config = KalshiExecutionClientConfig {
            api_key_id: Some("scoped-proof".into()),
            private_key: Some(keys::rsa_pkcs8().into()),
            base_url_http: Some(format!("http://{}", listener.local_addr().unwrap()).into()),
            base_url_ws: Some(format!("ws://{}/ws", socket.local_addr().unwrap()).into()),
            exchange_index: 3,
            ..Default::default()
        };

        let defs: Value =
            serde_json::from_str(include_str!("../../test_data/instruments.json")).unwrap();
        let mut market = defs["definitions"]["live"]["market"].clone();
        let mut event = defs["definitions"]["live"]["event"].clone();
        market["exchange_index"] = 3.into();
        market["open_time"] = "2020-01-01T00:00:00Z".into();
        market["close_time"] = "2100-01-01T00:00:00Z".into();
        event["exchange_index"] = 3.into();
        let instrument = crate::http::parse::parse_instrument(
            &serde_json::from_value(market.clone()).unwrap(),
            &serde_json::from_value(event.clone()).unwrap(),
            UnixNanos::from(1),
        )
        .unwrap();

        let mut f: Value =
            serde_json::from_str(include_str!("../../test_data/rest_responses.json")).unwrap();
        if cutoff.is_some() {
            f["limits"]["usage_tier"] = "expert".into();
            f["limits"]["read"] = json!({"refill_rate": 1000, "bucket_capacity": 3000});
        }
        let mut balance = f["balance"].clone();
        balance["balance_dollars"] = "100.0000".into();
        let balance_start = u64::try_from(jiff::Timestamp::now().as_second()).unwrap();
        balance["updated_ts"] = balance_start.into();
        let mut previous_market = market.clone();
        previous_market["ticker"] = SCOPED_PREVIOUS.into();
        previous_market["event_ticker"] = SCOPED_PREVIOUS_EVENT.into();
        previous_market["open_time"] = "2026-10-17T03:15:00Z".into();
        previous_market["close_time"] = "2026-10-17T03:30:00Z".into();
        previous_market["result"] = "yes".into();
        previous_market["status"] = "finalized".into();
        previous_market["settlement_value_dollars"] = "1.00".into();
        previous_market["settlement_ts"] = "2026-10-17T03:45:00Z".into();
        let mut previous_event = event.clone();
        previous_event["event_ticker"] = SCOPED_PREVIOUS_EVENT.into();
        previous_event["strike_date"] = previous_market["close_time"].clone();
        let mut settled = f["positions"]["market_positions"][0].clone();
        settled["ticker"] = SCOPED_PREVIOUS.into();
        settled["exchange_index"] = 3.into();
        settled["position_fp"] = "0.00".into();
        settled["last_updated_ts"] = "2026-10-17T03:44:00Z".into();
        settled["total_traded_dollars"] = "0.60".into();
        settled["market_exposure_dollars"] = "0.00".into();
        settled["realized_pnl_dollars"] = "0.40".into();
        settled["fees_paid_dollars"] = "0.00".into();
        let settled_page =
            json!({"market_positions": [settled], "event_positions": [], "cursor": ""});
        let mut settlement = f["settlements"]["settlements"][0].clone();
        settlement["ticker"] = SCOPED_PREVIOUS.into();
        settlement["event_ticker"] = SCOPED_PREVIOUS_EVENT.into();
        settlement["market_result"] = previous_market["result"].clone();
        settlement["yes_count_fp"] = "1.00".into();
        settlement["no_count_fp"] = "0.00".into();
        settlement["yes_total_cost_dollars"] = "0.60".into();
        settlement["no_total_cost_dollars"] = "0.00".into();
        settlement["fee_cost"] = "0.00".into();
        settlement["revenue"] = 100.into();
        settlement["settled_time"] = previous_market["settlement_ts"].clone();
        let books = Arc::new(Mutex::new(json!({
            "orders": f["empty_orders"], "fills": f["empty_fills"],
            "positions": f["empty_positions"], "previous_tier": null,
        })));
        let http_books = Arc::clone(&books);
        let targets = Arc::new(Mutex::new(Vec::new()));
        let http = tokio::spawn(serve_recovery_with_cutoff(
            listener,
            Arc::clone(&targets),
            cutoff,
            move |target| {
                let path = target.split('?').next().unwrap();
                let mut book = http_books.lock().unwrap();
                let body = match path {
                    "/account/limits" => f["limits"].clone(),
                    "/account/endpoint_costs" => f["costs"].clone(),
                    "/historical/cutoff" => f["cutoff"].clone(),
                    "/portfolio/balance" => balance.clone(),
                    "/portfolio/orders" => book["orders"].clone(),
                    _ if path.starts_with("/portfolio/orders/") => {
                        let Some(order) = book["orders"]["orders"].get(0) else {
                            return (404, json!({"error": "order not yet listed"}));
                        };
                        json!({"order": order})
                    }
                    "/historical/orders" => f["empty_orders"].clone(),
                    "/portfolio/fills" => book["fills"].clone(),
                    "/historical/fills" => f["empty_fills"].clone(),
                    "/historical/positions" | "/portfolio/positions"
                        if path == "/historical/positions"
                            || target.contains("settlement_status=settled") =>
                    {
                        if book["previous_tier"] == path && target.contains(SCOPED_PREVIOUS) {
                            settled_page.clone()
                        } else {
                            f["empty_positions"].clone()
                        }
                    }
                    "/portfolio/positions" => {
                        if book["previous_tier"] == "handoff" {
                            book["previous_tier"] = "/historical/positions".into();
                        }
                        book["positions"].clone()
                    }
                    "/portfolio/settlements" => json!({"settlements": [settlement], "cursor": ""}),
                    _ if path.ends_with(SCOPED_PREVIOUS) && path.starts_with("/markets/") => {
                        json!({"market": previous_market})
                    }
                    _ if path.starts_with("/markets/") => {
                        let mut selected = market.clone();
                        if let Some(settled_at) = book["selected_finalized_at"].as_str() {
                            selected["status"] = "finalized".into();
                            selected["settlement_value_dollars"] = "1.00".into();
                            selected["settlement_ts"] = settled_at.into();
                        }
                        json!({"market": selected})
                    }
                    _ if path.strip_prefix("/events/") == Some(SCOPED_PREVIOUS_EVENT) => {
                        json!({"event": previous_event, "markets": []})
                    }
                    _ if path.starts_with("/events/") => json!({"event": event, "markets": []}),
                    _ if path.starts_with("/series/") => defs["series"].clone(),
                    _ => panic!("unexpected execution request {target}"),
                };
                (200, body)
            },
        ));

        let (frames, mut frames_rx) = tokio::sync::mpsc::unbounded_channel::<Value>();
        let ws = tokio::spawn(async move {
            loop {
                let (connection, _) = socket.accept().await.unwrap();
                let mut connection = tokio_tungstenite::accept_async(connection).await.unwrap();
                let mut sids = HashMap::new();
                loop {
                    tokio::select! {
                        frame = connection.next() => {
                            let Some(Ok(Message::Text(text))) = frame else { break; };
                            let request: Value = serde_json::from_str(text.as_str()).unwrap();
                            let channel = request["params"]["channels"][0].as_str().unwrap();
                            let sid = sids.len() + 1;
                            sids.insert(channel.to_string(), sid);
                            let ack = json!({
                                "type": "subscribed", "id": request["id"],
                                "msg": {"channel": channel, "sid": sid},
                            });
                            connection.send(Message::text(ack.to_string())).await.unwrap();
                        }
                        frame = frames_rx.recv() => {
                            let Some(mut frame) = frame else { return; };
                            let channel = if frame["type"] == "fill" { "fill" } else { "market_positions" };
                            frame["sid"] = sids[channel].into();
                            connection.send(Message::text(frame.to_string())).await.unwrap();
                        }
                    }
                }
            }
        });
        Self {
            config,
            instrument,
            balance_start,
            books,
            targets,
            frames,
            http,
            ws,
        }
    }

    fn cash_mark(
        &self,
        collection: u64,
        cash: &AccountState,
        account_id: AccountId,
        session: &str,
    ) -> (nautilus_core::UUID4, UnixNanos, String) {
        let delivered_session = cash
            .info
            .as_ref()
            .and_then(|info| info.get("kalshi_session"))
            .and_then(serde_json::Value::as_str);
        assert_eq!(
            (
                cash.account_id,
                cash.ts_event.as_seconds(),
                delivered_session
            ),
            (account_id, self.balance_start, Some(session)),
            "collection {collection}, delivered Cash {cash:?}, requests {:?}",
            self.targets.lock().unwrap()
        );
        (cash.event_id, cash.ts_event, session.to_owned())
    }

    fn client(&self, cache: &Rc<RefCell<Cache>>) -> super::super::KalshiExecutionClient {
        let core = nautilus_live::ExecutionClientCore::new(
            "TRADER-001".into(),
            "KALSHI".into(),
            *crate::common::consts::KALSHI_VENUE,
            nautilus_model::enums::OmsType::Netting,
            self.config.account_id,
            AccountType::Cash,
            Some(Currency::USD()),
            Rc::clone(cache),
        );
        super::super::KalshiExecutionClient::new_with_instrument_ids(
            core,
            self.config.clone(),
            Rc::clone(cache).into(),
            &[self.instrument.id],
        )
        .unwrap()
    }

    async fn notify(
        &self,
        ticker: &str,
        net: &str,
        receiver: &mut tokio::sync::mpsc::UnboundedReceiver<PrivateEvent>,
    ) -> PrivateEvent {
        self.frames
            .send(serde_json::json!({
                "type": "market_position",
                "msg": {
                    "market_ticker": ticker, "exchange_index": 3, "subaccount": 0,
                    "user_id": "scoped-test-user", "position_fp": net, "volume_fp": "1.00",
                    "position_cost_dollars": if net == "0.00" { "0.00" } else { "0.60" },
                    "realized_pnl_dollars": if net == "0.00" { "0.40" } else { "0.00" },
                    "fees_paid_dollars": "0.00", "position_fee_cost_dollars": "0.00",
                },
            }))
            .unwrap();
        loop {
            let event = receiver.recv().await.unwrap();
            if matches!(&event, PrivateEvent::Notice(ExecutionNotice::Position(id, _))
                if id.symbol.as_str() == ticker)
                || (ticker == SCOPED_PREVIOUS
                    && matches!(&event, PrivateEvent::Notice(ExecutionNotice::Ignored)))
            {
                return event;
            }
            assert!(!matches!(event, PrivateEvent::Notice(_)), "{event:?}");
        }
    }

    fn assert_no_previous_requests(&self) {
        let targets = self.targets.lock().unwrap();
        assert!(
            !targets
                .iter()
                .any(|target| target.contains(SCOPED_PREVIOUS_EVENT)
                    || target.starts_with("/portfolio/settlements")),
            "{targets:?}"
        );
    }

    fn maker_partial(&self, order: &OrderAny) {
        self.maker_partial_quantity(order, Decimal::ONE);
    }

    fn maker_order_row(
        &self,
        order: &OrderAny,
        quantity: Decimal,
        now: jiff::Timestamp,
        fixture: &serde_json::Value,
    ) -> serde_json::Value {
        let ticker = self.instrument.id.symbol.as_str();
        let cost = (quantity * Decimal::new(60, 2)).round_dp(2).to_string();
        let mut venue_order = fixture.clone();
        venue_order["order_id"] = SCOPED_ORDER.into();
        venue_order["client_order_id"] = SCOPED_ORDER.into();
        venue_order["ticker"] = ticker.into();
        venue_order["outcome_side"] = "yes".into();
        venue_order["book_side"] = "bid".into();
        venue_order["status"] = "resting".into();
        venue_order["time_in_force"] = "good_till_canceled".into();
        venue_order["exchange_index"] = 3.into();
        venue_order["subaccount_number"] = 0.into();
        venue_order["initial_count_fp"] = "2.00".into();
        venue_order["fill_count_fp"] = quantity.to_string().into();
        venue_order["remaining_count_fp"] = (Decimal::TWO - quantity).to_string().into();
        venue_order["yes_price_dollars"] = "0.600000".into();
        venue_order["no_price_dollars"] = "0.400000".into();
        venue_order["created_time"] =
            jiff::Timestamp::from_nanosecond(i128::from(order.ts_init().as_u64()))
                .unwrap()
                .to_string()
                .into();
        venue_order["last_update_time"] = now.to_string().into();
        venue_order["taker_fees_dollars"] = "0.00".into();
        venue_order["maker_fees_dollars"] = "0.00".into();
        venue_order["taker_fill_cost_dollars"] = "0.00".into();
        venue_order["maker_fill_cost_dollars"] = cost.clone().into();

        venue_order
    }

    fn maker_partial_quantity(&self, order: &OrderAny, quantity: Decimal) {
        use serde_json::{Value, json};

        let f: Value =
            serde_json::from_str(include_str!("../../test_data/rest_responses.json")).unwrap();
        let ticker = self.instrument.id.symbol.as_str();
        let now = jiff::Timestamp::now();
        let cost = (quantity * Decimal::new(60, 2)).round_dp(2).to_string();
        let venue_order = self.maker_order_row(order, quantity, now, &f["order"]["order"]);

        let mut fill = f["fills"]["fills"][0].clone();
        fill["fill_id"] = SCOPED_TRADE.into();
        fill["trade_id"] = SCOPED_TRADE.into();
        fill["order_id"] = SCOPED_ORDER.into();
        fill["ticker"] = ticker.into();
        fill["market_ticker"] = ticker.into();
        fill["outcome_side"] = "yes".into();
        fill["book_side"] = "bid".into();
        fill["count_fp"] = quantity.to_string().into();
        fill["yes_price_dollars"] = "0.600000".into();
        fill["no_price_dollars"] = "0.400000".into();
        fill["is_taker"] = false.into();
        fill["exchange_index"] = 3.into();
        fill["subaccount_number"] = 0.into();
        fill["fee_cost"] = "0.00".into();
        fill["created_time"] = now.to_string().into();
        fill["ts"] = now.as_second().into();

        let mut position = f["positions"]["market_positions"][0].clone();
        position["ticker"] = ticker.into();
        position["exchange_index"] = 3.into();
        position["position_fp"] = quantity.to_string().into();
        position["last_updated_ts"] = now.to_string().into();
        position["total_traded_dollars"] = cost.clone().into();
        position["market_exposure_dollars"] = cost.into();
        position["realized_pnl_dollars"] = "0.00".into();
        position["fees_paid_dollars"] = "0.00".into();
        let mut books = self.books.lock().unwrap();
        books["orders"] = json!({"orders": [venue_order], "cursor": ""});
        books["fills"] = json!({"fills": [fill], "cursor": ""});
        books["positions"] =
            json!({"market_positions": [position], "event_positions": [], "cursor": ""});
    }

    fn second_partial(&self, trade: TradeId, ts: jiff::Timestamp) {
        let mut books = self.books.lock().unwrap();
        let stamp = ts.to_string();
        let order = &mut books["orders"]["orders"][0];
        order["fill_count_fp"] = "0.50".into();
        order["remaining_count_fp"] = "1.50".into();
        order["last_update_time"] = stamp.clone().into();
        order["maker_fill_cost_dollars"] = "0.30".into();

        let mut fill = books["fills"]["fills"][0].clone();
        fill["trade_id"] = trade.as_str().into();
        fill["fill_id"] = trade.as_str().into();
        fill["count_fp"] = "0.20".into();
        fill["created_time"] = stamp.clone().into();
        fill["ts"] = ts.as_second().into();
        books["fills"]["fills"].as_array_mut().unwrap().push(fill);

        let position = &mut books["positions"]["market_positions"][0];
        position["position_fp"] = "0.50".into();
        position["last_updated_ts"] = stamp.into();
        position["total_traded_dollars"] = "0.30".into();
        position["market_exposure_dollars"] = "0.30".into();
    }
}

impl Drop for ScopedProofVenue {
    fn drop(&mut self) {
        self.http.abort();
        self.ws.abort();
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum CashDelivery {
    FillFirst,
    CashFirst,
    WithRefresh,
    MixedBurst { cash_first: bool },
    WithStaleAmendment,
    WithSecondFill,
    WithFinalClose,
    PendingPartials,
    ReceiptBeforeDelivery,
}

#[rstest]
#[case::fill_before_cash(CashDelivery::FillFirst)]
#[case::cash_before_fill(CashDelivery::CashFirst)]
#[case::cash_and_independent_refresh(CashDelivery::WithRefresh)]
#[case::ordinary_cash_then_refresh(CashDelivery::MixedBurst { cash_first: true })]
#[case::ordinary_refresh_then_cash(CashDelivery::MixedBurst { cash_first: false })]
#[case::delayed_amendment_needs_venue(CashDelivery::WithStaleAmendment)]
#[case::second_fill(CashDelivery::WithSecondFill)]
#[case::final_close_with_second_fill_unresolved(CashDelivery::WithFinalClose)]
#[tokio::test]
async fn real_cash_and_fill_complete_while_recovery_is_parked(#[case] delivery: CashDelivery) {
    cash_and_fill_recovery(delivery, false).await;
}

#[rstest]
#[case::fill_before_cash(CashDelivery::FillFirst)]
#[case::cash_before_fill(CashDelivery::CashFirst)]
#[case::second_fill(CashDelivery::WithSecondFill)]
#[tokio::test]
async fn direct_manager_invocations_during_cash_recovery(#[case] delivery: CashDelivery) {
    cash_and_fill_recovery(delivery, true).await;
}

#[tokio::test]
async fn block7_pending_maker_partials_have_no_speculative_execution() {
    cash_and_fill_recovery(CashDelivery::PendingPartials, false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn block7_maker_receipt_precedes_worker_delivery() {
    cash_and_fill_recovery(CashDelivery::ReceiptBeforeDelivery, false).await;
    snapshot_covered_copy_applies_once().await;
}

async fn cash_and_fill_recovery(delivery: CashDelivery, direct_manager: bool) {
    use nautilus_common::{
        clients::ExecutionClient,
        component::Component,
        messages::{
            ExecutionEvent,
            execution::{ModifyOrder, SubmitOrder},
        },
    };
    use nautilus_model::{
        data::InstrumentClose,
        enums::{InstrumentCloseType, OrderStatus, TimeInForce},
    };
    use nautilus_trading::strategy::{Strategy, StrategyConfig, StrategyCore};
    use serde_json::json;

    tokio::time::timeout(Duration::from_secs(12), async {
        let (arrived, arrivals) = tokio::sync::mpsc::unbounded_channel();
        let mut cutoffs = ProofCutoffs { arrivals, seen: 0 };
        let venue = ScopedProofVenue::open_with_cutoff(Some(arrived)).await;
        let (sender, mut output) = tokio::sync::mpsc::unbounded_channel();
        nautilus_common::live::runner::replace_exec_event_sender(sender);
        let (data_sender, mut data) = tokio::sync::mpsc::unbounded_channel();
        nautilus_common::live::runner::replace_data_event_sender(data_sender.clone());
        let cache = Rc::new(RefCell::new(Cache::default()));
        let instrument = venue.instrument.id;
        cache
            .borrow_mut()
            .add_instrument(venue.instrument.clone().into())
            .unwrap();
        let clock: Rc<RefCell<dyn Clock>> = Rc::new(RefCell::new(VirtualClock::new()));
        let mut engine = ExecutionEngine::new(Rc::clone(&clock), Rc::clone(&cache), None);
        let portfolio = Rc::new(RefCell::new(portfolio_on(&cache)));
        let strategy_id = StrategyId::from("CASH-PROOF-001");
        let fills = Arc::new(Mutex::new(Vec::new()));
        let mut client = venue.client(&cache);
        let trader = client.core.trader_id;
        let handler = if direct_manager {
            let manager = RefCell::new(OrderManager::new(clock, Rc::clone(&cache), false));
            let deliveries = Arc::clone(&fills);
            TypedHandler::from(move |event: &OrderEventAny| {
                if let OrderEventAny::Filled(fill) = event {
                    deliveries.lock().unwrap().push(Piece6Delivery {
                        client: fill.client_order_id,
                        trade: fill.trade_id,
                        event: fill.event_id,
                    });
                }
                manager.borrow_mut().handle_event(event);
            })
        } else {
            let mut strategy = Piece6Strategy {
                core: StrategyCore::new(
                    StrategyConfig::builder()
                        .strategy_id(strategy_id)
                        .manage_contingent_orders(true)
                        .build()
                        .unwrap(),
                ),
                fills: Arc::clone(&fills),
                release_on_fill: None,
            };
            strategy
                .core
                .register(trader, clock, Rc::clone(&cache), Rc::clone(&portfolio))
                .unwrap();
            strategy.initialize().unwrap();
            strategy.start().unwrap();
            let strategy = RefCell::new(strategy);
            TypedHandler::from(move |event: &OrderEventAny| {
                strategy.borrow_mut().handle_order_event(event.clone());
            })
        };
        let topic = format!("events.order.{strategy_id}");
        msgbus::subscribe_order_events(topic.as_str().into(), handler.clone(), None);

        client.start().unwrap();
        let ((), opening) = tokio::join!(async { cutoffs.next(&venue).await.release() }, async {
            let mut opening = None;
            let connect = client.connect();
            tokio::pin!(connect);
            loop {
                tokio::select! {
                    result = &mut connect => { result.unwrap(); break; }
                    event = output.recv() => {
                        let ExecutionEvent::Account(account) = event.unwrap() else {
                            panic!("expected opening Cash");
                        };
                        portfolio.borrow_mut().update_account(&account);
                        assert!(opening.replace(account).is_none());
                    }
                }
            }
            opening.expect("opening Cash was delivered")
        });
        assert!(client.is_connected());
        let account_id = client.account_id();
        let cash_mark = |collection, cash: &AccountState| {
            let session = client.private.lock().unwrap().session.clone();
            venue.cash_mark(collection, cash, account_id, &session)
        };
        let opening_mark = cash_mark(1, &opening);
        assert_eq!(client.private.lock().unwrap().cleared_cash_mark(), Some(opening_mark));

        // Leave the startup tick's Cash outstanding so later ticks wait during submission
        cutoffs.next(&venue).await.release();
        let startup = output.recv().await.unwrap();
        let ExecutionEvent::Account(earlier) = startup else {
            panic!("collection 2, expected startup Cash, received {startup:?}");
        };
        cash_mark(2, &earlier);

        let id = ClientOrderId::from(SCOPED_ORDER);
        let trade = TradeId::from(SCOPED_TRADE);
        let order = OrderTestBuilder::new(OrderType::Limit)
            .trader_id(trader)
            .strategy_id(strategy_id)
            .instrument_id(instrument)
            .client_order_id(id)
            .side(OrderSide::Buy)
            .quantity(Quantity::from("2.00"))
            .price(Price::from("0.600000"))
            .time_in_force(TimeInForce::Gtc)
            .post_only(true)
            .ts_init(get_atomic_clock_realtime().get_time_ns())
            .build();
        cache
            .borrow_mut()
            .add_order(order.clone(), None, Some(client.client_id()), false)
            .unwrap();
        client
            .submit_order(SubmitOrder::from_order(
                &order,
                trader,
                Some(client.client_id()),
                None,
                nautilus_core::UUID4::new(),
                order.ts_init(),
            ))
            .unwrap();
        let ExecutionEvent::Account(reservation) = output.recv().await.unwrap() else {
            panic!("expected the submission reservation Cash");
        };
        let ExecutionEvent::Order(submitted) = output.recv().await.unwrap() else {
            panic!("expected OrderSubmitted after reservation Cash");
        };
        let OrderEventAny::Submitted(event) = &submitted else {
            panic!("expected OrderSubmitted, received {submitted:?}");
        };
        assert_eq!(
            (reservation.account_id, reservation.ts_event),
            (account_id, opening.ts_event)
        );
        assert!(!reservation.is_reported);
        assert_eq!(event.client_order_id, id);
        portfolio.borrow_mut().update_account(&reservation);
        engine.process(&submitted);
        while cache.borrow().order(&id).unwrap().status() != OrderStatus::Accepted {
            match output.recv().await.unwrap() {
                ExecutionEvent::Order(event) => engine.process(&event),
                other => panic!("unexpected submission event {other:?}"),
            }
        }
        let submission = cutoffs.next(&venue).await;
        let submission_collection = submission.collection;
        let deliver_cash = |collection, cash: &AccountState| {
            let mark = cash_mark(collection, cash);
            portfolio.borrow_mut().update_account(cash);
            let cleared = client.private.lock().unwrap().cleared_cash_mark();
            assert_eq!(
                cleared.as_ref(),
                Some(&mark),
                "collection {collection}, delivered Cash {mark:?}, cleared Cash {cleared:?}, requests {:?}",
                venue.targets.lock().unwrap()
            );
        };
        let refresh = || {
            client.refresh.as_ref().unwrap().send(PrivateStreamCommand::Refresh).unwrap();
        };

        if delivery == CashDelivery::WithStaleAmendment {
            let fixtures: serde_json::Value =
                serde_json::from_str(include_str!("../../test_data/rest_responses.json")).unwrap();
            let row = venue.maker_order_row(
                &order,
                Decimal::ZERO,
                jiff::Timestamp::now(),
                &fixtures["order"]["order"],
            );
            venue.books.lock().unwrap()["orders"] = json!({"orders": [row], "cursor": ""});
            submission.release();
            let event = output.recv().await.unwrap();
            let ExecutionEvent::Account(submission_cash) = event else {
                panic!(
                    "collection {submission_collection}, expected submission Cash, received {event:?}, requests {:?}",
                    venue.targets.lock().unwrap()
                );
            };
            cash_mark(submission_collection, &submission_cash);
            let before_amendment = venue.targets.lock().unwrap().len();
            let cached = cache.borrow().order(&id).unwrap().clone();
            let price = Price::from("0.500000");
            client
                .modify_order(ModifyOrder::new(
                    trader,
                    Some(client.client_id()),
                    strategy_id,
                    instrument,
                    id,
                    cached.venue_order_id(),
                    None,
                    Some(price),
                    None,
                    nautilus_core::UUID4::new(),
                    get_atomic_clock_realtime().get_time_ns(),
                    None,
                    None,
                ))
                .unwrap();

            let amendment = cutoffs.next(&venue).await;
            let amendment_collection = amendment.collection;
            deliver_cash(submission_collection, &submission_cash);
            // Reserve independent coverage while the stale amendment read is parked.
            refresh();
            amendment.release();
            let event = output.recv().await.unwrap();
            let ExecutionEvent::Account(cash) = event else {
                panic!(
                    "collection {amendment_collection}, expected amendment Cash, received {event:?}, requests {:?}",
                    venue.targets.lock().unwrap()
                );
            };
            let authority = cutoffs.next(&venue).await;
            let authority_collection = authority.collection;
            let requests = venue.targets.lock().unwrap().len();
            let decisions = client.private.lock().unwrap().inflight_finishes().len();
            deliver_cash(amendment_collection, &cash);
            loop {
                {
                    let state = client.private.lock().unwrap();
                    if let Some(decision) = state.inflight_finishes().get(decisions) {
                        let trace = venue.targets.lock().unwrap();
                        let diagnostic = || format!(
                            "collection {amendment_collection}, decision {decision:?}, delivered Cash {cash:?}, cleared Cash {:?}, requests {trace:?}",
                            state.cleared_cash_mark(),
                        );
                        assert_eq!(decision.continuation, PassContinuation::NeedsVenue, "{}", diagnostic());
                        assert!(!decision.complete && !client.ready.load(Ordering::Acquire), "{}", diagnostic());
                        assert!(state.owner_account_ready(), "{}", diagnostic());
                        let cache = cache.borrow();
                        let order = cache.order(&id).unwrap();
                        assert_eq!(order.price(), cached.price(), "{}", diagnostic());
                        assert!(order.filled_qty().is_zero(), "{}", diagnostic());
                        assert_eq!(fills.lock().unwrap().len(), 0, "{}", diagnostic());
                        assert_eq!(trace.len(), requests, "{}", diagnostic());
                        assert!(output.is_empty(), "Cash emitted a replacement publication, {}", diagnostic());
                        break;
                    }
                }
                tokio::task::yield_now().await;
            }
            let writes = venue.targets.lock().unwrap()[before_amendment..]
                .iter()
                .filter(|target| target.starts_with("POST "))
                .count();
            assert_eq!(writes, 1);
            {
                let mut books = venue.books.lock().unwrap();
                let row = &mut books["orders"]["orders"][0];
                row["yes_price_dollars"] = "0.500000".into();
                row["no_price_dollars"] = "0.500000".into();
                row["last_update_time"] = jiff::Timestamp::now().to_string().into();
            }
            authority.release();
            loop {
                match output.recv().await.unwrap() {
                    ExecutionEvent::Order(event) => engine.process(&event),
                    ExecutionEvent::Account(cash) => {
                        deliver_cash(authority_collection, &cash);
                        break;
                    }
                    other => panic!("unexpected amendment event {other:?}"),
                }
            }
            assert_eq!(cache.borrow().order(&id).unwrap().price(), Some(price));
            while !client.is_connected() {
                tokio::task::yield_now().await;
            }
            client.disconnect().await.unwrap();
            client.dispose().unwrap();
            msgbus::unsubscribe_order_events(topic.as_str().into(), &handler);
            return;
        }

        let another_fill = matches!(
            delivery,
            CashDelivery::WithSecondFill | CashDelivery::WithFinalClose | CashDelivery::PendingPartials
        );
        let first_qty = if another_fill {
            Decimal::new(30, 2)
        } else {
            Decimal::ONE
        };
        venue.maker_partial_quantity(&order, first_qty);
        if delivery == CashDelivery::ReceiptBeforeDelivery {
            let report = {
                let books = venue.books.lock().unwrap();
                let mut report = crate::execution::reports::fill(
                    &serde_json::from_value(books["fills"]["fills"][0].clone()).unwrap(),
                    &venue.instrument,
                    account_id,
                    &serde_json::from_value(books["orders"]["orders"][0].clone()).unwrap(),
                    get_atomic_clock_realtime().get_time_ns(),
                ).unwrap();
                report.client_order_id = Some(id);
                report
            };
            let (prepared, wait_prepared) = tokio::sync::oneshot::channel();
            let (resume, wait_resume) = std::sync::mpsc::channel();
            let prepared = Mutex::new(Some(prepared));
            let wait_resume = Mutex::new(wait_resume);
            client.private.lock().unwrap().set_prepare_gap(Some(Arc::new(move || {
                prepared.lock().unwrap().take().unwrap().send(()).unwrap();
                wait_resume.lock().unwrap().recv_timeout(Duration::from_secs(5)).unwrap();
            })));
            submission.release();
            wait_prepared.await.unwrap();
            {
                let state = client.private.lock().unwrap();
                let registry = state.registry.lock().unwrap();
                assert_eq!(registry.expectation(id, trade),
                    Some(super::super::context::terms_of(&report)));
                assert_eq!(registry.state(id, trade), Some(ApplicationState::Noticed));
            }
            engine.reconcile_fill_report(&report);
            assert_eq!(fills.lock().unwrap().len(), 1);
            resume.send(()).unwrap();
            let cash = loop {
                match output.recv().await.unwrap() {
                    ExecutionEvent::Account(cash) => break cash,
                    ExecutionEvent::Report(report) => engine.reconcile_execution_report(&report),
                    event => panic!("receipt already applied, unexpected {event:?}"),
                }
            };
            deliver_cash(submission_collection, &cash);
            while !client.is_connected() {
                tokio::task::yield_now().await;
            }
            refresh();
            cutoffs.next(&venue).await.release();
            loop {
                match output.recv().await.unwrap() {
                    ExecutionEvent::Account(cash) => {
                        portfolio.borrow_mut().update_account(&cash);
                        break;
                    }
                    ExecutionEvent::Report(report) => engine.reconcile_execution_report(&report),
                    event => panic!("identical replay emitted {event:?}"),
                }
            }
            while !client.is_connected() {
                tokio::task::yield_now().await;
            }
            {
                let cache = cache.borrow();
                let order = cache.order(&id).unwrap();
                assert_eq!(order.trade_ids(), [&trade]);
                let OrderEventAny::Filled(receipt) = order.last_event() else { unreachable!() };
                assert_eq!(receipt.commission, Some(report.commission));
                assert_eq!(receipt.ts_event, report.ts_event);
                assert_eq!(receipt.liquidity_side, report.liquidity_side);
                assert_eq!(cache.position_for_order(&id).unwrap().signed_decimal_qty(), Decimal::ONE);
            }
            assert_eq!(fills.lock().unwrap().len(), 1);
            client.disconnect().await.unwrap();
            client.dispose().unwrap();
            msgbus::unsubscribe_order_events(topic.as_str().into(), &handler);
            return;
        }

        submission.release();

        let mut held = None;
        let due = loop {
            match output.recv().await.unwrap() {
                ExecutionEvent::Order(event @ OrderEventAny::Filled(_)) => {
                    assert!(held.replace(event).is_none());
                }
                ExecutionEvent::Order(event) => engine.process(&event),
                ExecutionEvent::Report(report) => {
                    engine.reconcile_execution_report(&report);
                }
                ExecutionEvent::Account(cash) => {
                    cash_mark(submission_collection, &cash);
                    assert!(
                        held.is_some(),
                        "collection {submission_collection} published Cash before the fill, requests {:?}",
                        venue.targets.lock().unwrap()
                    );
                    break cash;
                }
                other => panic!("unexpected coverage event {other:?}"),
            }
        };
        let fill = held.unwrap();
        let OrderEventAny::Filled(execution) = &fill else {
            unreachable!()
        };
        assert_eq!((execution.client_order_id, execution.trade_id), (id, trade));

        let parked_start = venue.targets.lock().unwrap().len();
        refresh();
        let parked_cutoff = cutoffs.next(&venue).await;
        let parked = venue.targets.lock().unwrap().len();
        let baseline = client.private.lock().unwrap().inflight_finishes().len();

        let observe_decision = |number: usize,
                                expected: PassContinuation,
                                application: ApplicationState,
                                quantity: Decimal,
                                raw: usize| {
            let client = &client;
            let cache = &cache;
            let venue = &venue;
            let fills = &fills;
            async move {
                loop {
                    {
                        let private = client.private.lock().unwrap();
                        let decisions = &private.inflight_finishes()[baseline..];
                        if let Some(decision) = decisions
                            .iter()
                            .skip(number)
                            .find(|decision| decision.continuation == expected)
                        {
                            let registry = private.registry.lock().unwrap();
                            let cache = cache.borrow();
                            let order = cache.order(&id).unwrap();
                            let net: Decimal = cache
                                .positions_open(None, Some(&instrument), None, None, None)
                                .iter()
                                .map(|position| position.signed_decimal_qty())
                                .sum();
                            let deliveries = fills.lock().unwrap();
                            assert_eq!(
                                (decision.complete, decision.continuation),
                                (expected == PassContinuation::Settled, expected),
                                "{decision:?}"
                            );
                            assert_eq!(registry.state(id, trade), Some(application));
                            assert_eq!(deliveries.len(), raw);
                            assert_eq!(order.filled_qty().as_decimal(), quantity);
                            assert_eq!(order.leaves_qty().as_decimal(), Decimal::TWO - quantity);
                            if another_fill {
                                assert_eq!(private.ledger.working_amount().unwrap(), Decimal::new(10200, 4));
                                assert_eq!(private.ledger.unsettled_amount().unwrap(), Decimal::new(1800, 4));
                            }
                            assert_eq!(net, quantity);
                            assert_eq!(order.trade_ids().contains(&&trade), raw == 1);
                            assert_eq!(client.ready.load(Ordering::Acquire), decision.complete);
                            assert_eq!(
                                venue.targets.lock().unwrap().len(),
                                parked,
                                "no HTTP or balance reads while parked"
                            );
                            if raw == 1 {
                                assert_eq!(
                                    (
                                        deliveries[0].client,
                                        deliveries[0].trade,
                                        deliveries[0].event
                                    ),
                                    (id, trade, execution.event_id)
                                );
                            }
                            return;
                        }
                    }
                    tokio::task::yield_now().await;
                }
            }
        };
        portfolio.borrow_mut().update_account(&earlier);
        observe_decision(
            0,
            PassContinuation::Waiting,
            ApplicationState::Pending,
            Decimal::ZERO,
            0,
        )
        .await;
        assert!(client.private.lock().unwrap().cleared_cash_mark().is_none());

        if let CashDelivery::MixedBurst { cash_first } = delivery {
            let commit = Arc::new(tokio::sync::Notify::new());
            let (release, parked_commit) = std::sync::mpsc::channel();
            let parked_commit = Mutex::new(parked_commit);
            let reached = Arc::clone(&commit);
            client
                .private
                .lock()
                .unwrap()
                .set_commit_gap(Some(Arc::new(move || {
                    reached.notify_one();
                    parked_commit
                        .lock()
                        .unwrap()
                        .recv_timeout(Duration::from_secs(5))
                        .unwrap();
                })));
            let mixed_collection = parked_cutoff.collection;
            parked_cutoff.release();
            commit.notified().await;
            let wake = client.refresh.as_ref().unwrap();
            // The account event was already observed above. Queue its wake and a
            // genuine query together while the worker cannot drain either one.
            if cash_first {
                wake.send(PrivateStreamCommand::AccountObserved).unwrap();
                refresh();
            } else {
                refresh();
                wake.send(PrivateStreamCommand::AccountObserved).unwrap();
            }
            let decisions = client.private.lock().unwrap().inflight_finishes().len();
            release.send(()).unwrap();
            let cash = loop {
                match output.recv().await.unwrap() {
                    ExecutionEvent::Account(cash) => break cash,
                    ExecutionEvent::Report(report) => {
                        engine.reconcile_execution_report(&report);
                    }
                    other => panic!("ordinary burst emitted {other:?}"),
                }
            };
            let _mixed_cutoff = cutoffs.next(&venue).await;
            let reads = venue.targets.lock().unwrap().len();
            assert_eq!(
                client.private.lock().unwrap().inflight_finishes().len(),
                decisions
            );
            assert!(!client.is_connected());
            assert_eq!(fills.lock().unwrap().len(), 0);
            // Apply the real fill after the burst. Its registry wake can still
            // recheck the retained pass while the mixed burst's read is parked.
            engine.process(&fill);
            loop {
                {
                    let state = client.private.lock().unwrap();
                    if let Some(decision) = state.inflight_finishes().get(decisions) {
                        assert_eq!(decision.continuation, PassContinuation::Waiting);
                        assert!(!decision.complete && !client.ready.load(Ordering::Acquire));
                        assert_eq!(
                            state.registry.lock().unwrap().state(id, trade),
                            Some(ApplicationState::Accepted)
                        );
                        assert_eq!(fills.lock().unwrap().len(), 1);
                        assert_eq!(
                            cache.borrow().order(&id).unwrap().filled_qty(),
                            Quantity::from("1.00")
                        );
                        assert_eq!(venue.targets.lock().unwrap().len(), reads);
                        break;
                    }
                }
                tokio::task::yield_now().await;
            }
            deliver_cash(mixed_collection, &cash);
            while !client.is_connected() {
                tokio::task::yield_now().await;
            }
            client.disconnect().await.unwrap();
            client.dispose().unwrap();
            msgbus::unsubscribe_order_events(topic.as_str().into(), &handler);
            return;
        }

        if delivery == CashDelivery::PendingPartials {
            deliver_cash(submission_collection, &due);
            observe_decision(1, PassContinuation::Waiting, ApplicationState::Pending, Decimal::ZERO, 0).await;
            {
                let state = client.private.lock().unwrap();
                assert!(state.orders[&id].order.trade_ids().is_empty());
                assert_eq!(state.positions[&instrument], Decimal::ZERO);
            }
            let balance_reads = || venue.targets.lock().unwrap().iter()
                .filter(|target| target.starts_with("/portfolio/balance?")).count();
            let initial_balance_reads = balance_reads();
            let second_trade = TradeId::from("scoped-maker-partial-two");
            venue.second_partial(second_trade, jiff::Timestamp::now());
            let second_collection = parked_cutoff.collection;
            parked_cutoff.release();
            let mut second = None;
            let cash = loop {
                match output.recv().await.unwrap() {
                    ExecutionEvent::Order(event @ OrderEventAny::Filled(_)) => {
                        assert!(second.replace(event).is_none(), "one new offer");
                    }
                    ExecutionEvent::Report(report) => engine.reconcile_execution_report(&report),
                    ExecutionEvent::Account(cash) => break cash,
                    event => panic!("unexpected second partial event {event:?}"),
                }
            };
            let second = second.expect("second partial was offered while the first was pending");
            let OrderEventAny::Filled(second_fill) = &second else { unreachable!() };
            assert_eq!(second_fill.trade_id, second_trade);
            assert_eq!(second_fill.last_qty, Quantity::from("0.20"));
            deliver_cash(second_collection, &cash);
            {
                let state = client.private.lock().unwrap();
                assert!(state.orders[&id].order.trade_ids().is_empty());
                assert_eq!(state.positions[&instrument], Decimal::ZERO);
                assert_eq!(state.ledger.working_amount().unwrap(), Decimal::new(9000, 4));
                assert_eq!(state.ledger.unsettled_amount().unwrap(), Decimal::new(3000, 4));
            }
            assert!(fills.lock().unwrap().is_empty());
            engine.process(&fill);
            assert_eq!(cache.borrow().order(&id).unwrap().trade_ids(), [&trade]);
            assert_eq!(fills.lock().unwrap().len(), 1);
            assert!(!client.is_connected());
            assert_eq!(
                client.private.lock().unwrap().registry.lock().unwrap().state(id, second_trade),
                Some(ApplicationState::Pending)
            );
            engine.process(&second);
            while !client.is_connected() {
                tokio::task::yield_now().await;
            }
            {
                let state = client.private.lock().unwrap();
                assert_eq!(state.ledger.working_amount().unwrap(), Decimal::new(9000, 4));
                assert_eq!(state.ledger.unsettled_amount().unwrap(), Decimal::new(3000, 4));
            }
            refresh();
            cutoffs.next(&venue).await.release();
            loop {
                match output.recv().await.unwrap() {
                    ExecutionEvent::Account(cash) => {
                        portfolio.borrow_mut().update_account(&cash);
                        break;
                    }
                    ExecutionEvent::Report(report) => engine.reconcile_execution_report(&report),
                    event => panic!("replay produced another event {event:?}"),
                }
            }
            while !client.is_connected() {
                tokio::task::yield_now().await;
            }
            assert_eq!(balance_reads(), initial_balance_reads);
            assert_eq!(fills.lock().unwrap().iter().map(|fill| fill.trade).collect::<Vec<_>>(), [trade, second_trade]);
            {
                let cache = cache.borrow();
                let order = cache.order(&id).unwrap();
                assert_eq!(order.trade_ids(), [&trade, &second_trade]);
                assert_eq!(order.filled_qty(), Quantity::from("0.50"));
                assert_eq!(order.leaves_qty(), Quantity::from("1.50"));
                assert_eq!(cache.position_for_order(&id).unwrap().signed_decimal_qty(), Decimal::new(50, 2));
                let state = client.private.lock().unwrap();
                assert_eq!(state.ledger.working_amount().unwrap(), Decimal::new(9000, 4));
                assert_eq!(state.ledger.unsettled_amount().unwrap(), Decimal::new(3000, 4));
            }
            client.disconnect().await.unwrap();
            client.dispose().unwrap();
            msgbus::unsubscribe_order_events(topic.as_str().into(), &handler);
            return;
        }

        if another_fill {
            let close_hold = delivery == CashDelivery::WithFinalClose;
            engine.process(&fill);
            // Drain Application and Portfolio's AccountObserved after the earlier Cash wake
            observe_decision(
                2,
                PassContinuation::Waiting,
                ApplicationState::Accepted,
                first_qty,
                1,
            )
            .await;
            let trade_two = TradeId::from("scoped-maker-partial-two");
            let now = jiff::Timestamp::now();
            let frame = json!({
                "type": "fill", "msg": {
                    "trade_id": trade_two.as_str(), "fill_id": trade_two.as_str(),
                    "order_id": SCOPED_ORDER, "market_ticker": instrument.symbol.as_str(),
                    "ts": now.as_second(), "ts_ms": now.as_millisecond(),
                    "exchange_index": 3, "subaccount": 0, "post_position_fp": "0.50",
                    "side": "yes", "action": "buy", "purchased_side": "yes",
                    "outcome_side": "yes", "book_side": "bid", "is_taker": false,
                    "count_fp": "0.20", "yes_price_dollars": "0.600000", "fee_cost": "0.00",
                },
            });
            let registry = Arc::clone(&client.private.lock().unwrap().registry);
            let covering_cutoff = if !close_hold {
                // The fresh pass has retained its snapshot by the time this hook runs.
                // Let the socket's real producer enqueue the second fill in that gap.
                let frames = venue.frames.clone();
                let socket = client.ws_client.clone().unwrap();
                let wake = client.refresh.clone().unwrap();
                let registry = Arc::clone(&registry);
                client
                    .private
                    .lock()
                    .unwrap()
                    .set_commit_gap(Some(Arc::new(move || {
                        frames.send(frame.clone()).unwrap();
                        let watchdog = std::time::Instant::now() + Duration::from_secs(5);
                        while !registry.lock().unwrap().notices().contains_key(&trade_two) {
                            assert!(
                                std::time::Instant::now() < watchdog,
                                "second fill never reached the producer"
                            );
                            std::thread::yield_now();
                        }
                        socket.with_producer_epoch(|_| ());
                        wake.send(PrivateStreamCommand::AccountObserved).unwrap();
                    })));

                let before_commit = client.private.lock().unwrap().inflight_finishes().len();
                parked_cutoff.release();
                let obsolete_cash = loop {
                    match output.recv().await.unwrap() {
                        ExecutionEvent::Report(report) => {
                            engine.reconcile_execution_report(&report);
                        }
                        ExecutionEvent::Account(cash) => break cash,
                        other => panic!("obsolete snapshot emitted {other:?}"),
                    }
                };
                assert_ne!(obsolete_cash.event_id, due.event_id);
                let covering = cutoffs.next(&venue).await;
                {
                    let state = client.private.lock().unwrap();
                    let decision = &state.inflight_finishes()[before_commit];
                    // The command was queued before the fresh commit. The ordinary
                    // select gives it priority over any tick. Only the immediate
                    // venue follow-up can process it inside the next collection.
                    assert_eq!(decision.continuation, PassContinuation::Absent);
                    assert!(!decision.complete && !client.ready.load(Ordering::Acquire));
                    let registry = state.registry.lock().unwrap();
                    assert!(registry.notices().contains_key(&trade_two));
                    assert_eq!(registry.state(id, trade), Some(ApplicationState::Accepted));
                    assert_eq!(fills.lock().unwrap().len(), 1);
                    let cache = cache.borrow();
                    let order = cache.order(&id).unwrap();
                    assert_eq!(order.filled_qty(), Quantity::from("0.30"));
                    assert_eq!(order.leaves_qty(), Quantity::from("1.70"));
                    assert_eq!(
                        cache.position_for_order(&id).unwrap().signed_decimal_qty(),
                        first_qty
                    );
                }
                Some(covering)
            } else {
                venue.frames.send(frame).unwrap();
                while !registry.lock().unwrap().notices().contains_key(&trade_two) {
                    tokio::task::yield_now().await;
                }
                None
            };

            let close = if close_hold {
                venue.books.lock().unwrap()["selected_finalized_at"] = now.to_string().into();
                let finalized = client
                    .http
                    .get_market(instrument.symbol.as_str())
                    .await
                    .unwrap()
                    .market;
                assert_eq!(finalized.status, MarketStatus::Finalized);
                let Field::Value(value) = finalized.settlement_value_dollars else {
                    panic!("finalized market has no settlement value");
                };
                let ts = timestamp(&finalized.settlement_ts).unwrap();
                let close = InstrumentClose::new(
                    instrument,
                    Price::from_decimal(value.0).unwrap(),
                    InstrumentCloseType::ContractExpired,
                    ts,
                    ts,
                );
                assert!(
                    !super::super::settlement::publish_close(&data_sender.into(), close).unwrap()
                );
                Some(close)
            } else {
                None
            };

            if close_hold {
                let before_cash = client.private.lock().unwrap().inflight_finishes().len();
                portfolio.borrow_mut().update_account(&due);
                loop {
                    {
                        let state = client.private.lock().unwrap();
                        if let Some(decision) = state.inflight_finishes().get(before_cash) {
                            assert!(!decision.complete, "obsolete pass reopened: {decision:?}");
                            assert!(matches!(
                                decision.continuation,
                                PassContinuation::Absent | PassContinuation::Stale
                            ));
                            assert!(!client.ready.load(Ordering::Acquire));
                            let registry = state.registry.lock().unwrap();
                            assert!(registry.notices().contains_key(&trade_two));
                            assert_eq!(registry.state(id, trade), Some(ApplicationState::Accepted));
                            assert_eq!(fills.lock().unwrap().len(), 1);
                            let cache = cache.borrow();
                            let order = cache.order(&id).unwrap();
                            assert_eq!(order.filled_qty(), Quantity::from("0.30"));
                            assert_eq!(order.leaves_qty(), Quantity::from("1.70"));
                            assert_eq!(
                                cache.position_for_order(&id).unwrap().signed_decimal_qty(),
                                first_qty
                            );
                            break;
                        }
                    }
                    tokio::task::yield_now().await;
                }
                assert_eq!(
                    venue.targets.lock().unwrap().len(),
                    parked + usize::from(close_hold)
                );
            }

            if let Some(close) = close {
                let state = client.private.lock().unwrap();
                assert!(state.barrier.lock().unwrap().requested().contains(&(
                    instrument,
                    close.close_price.as_decimal(),
                    close.ts_event,
                )));
                assert!(!std::iter::from_fn(|| data.try_recv().ok()).any(|event| {
                    matches!(
                        event,
                        DataEvent::Data(nautilus_model::data::Data::InstrumentClose(_))
                    )
                }));
                assert!(cache.borrow().instrument_close(&instrument).is_none());
            } else {
                venue.second_partial(trade_two, now);
                let covering_cutoff = covering_cutoff.unwrap();
                let covering_collection = covering_cutoff.collection;
                covering_cutoff.release();
                let mut second = None;
                let covering_cash = loop {
                    match output.recv().await.unwrap() {
                        ExecutionEvent::Order(event @ OrderEventAny::Filled(_)) => {
                            assert!(second.replace(event).is_none());
                        }
                        ExecutionEvent::Report(report) => {
                            engine.reconcile_execution_report(&report);
                        }
                        ExecutionEvent::Account(cash) => break cash,
                        other => {
                            panic!("unexpected event while covering the second fill: {other:?}")
                        }
                    }
                };
                let second = second.expect("the independent collection offers the second fill");
                let OrderEventAny::Filled(execution) = &second else {
                    unreachable!()
                };
                assert_eq!(
                    (execution.trade_id, execution.last_qty),
                    (trade_two, Quantity::from("0.20"))
                );
                refresh();
                let _next_cutoff = cutoffs.next(&venue).await;
                let reads = venue.targets.lock().unwrap().len();
                let before_fill = client.private.lock().unwrap().inflight_finishes().len();
                deliver_cash(covering_collection, &covering_cash);
                loop {
                    {
                        let state = client.private.lock().unwrap();
                        if let Some(decision) = state.inflight_finishes().get(before_fill) {
                            assert_eq!(decision.continuation, PassContinuation::Waiting);
                            assert!(!decision.complete && !client.ready.load(Ordering::Acquire));
                            assert_eq!(
                                state.registry.lock().unwrap().state(id, trade_two),
                                Some(ApplicationState::Pending)
                            );
                            assert_eq!(fills.lock().unwrap().len(), 1);
                            break;
                        }
                    }
                    tokio::task::yield_now().await;
                }
                engine.process(&second);
                loop {
                    {
                        let state = client.private.lock().unwrap();
                        if state.inflight_finishes()[before_fill..]
                            .iter()
                            .any(|finish| {
                                finish.complete && finish.continuation == PassContinuation::Settled
                            })
                        {
                            let registry = state.registry.lock().unwrap();
                            assert_eq!(registry.accepted_trades(id), [trade, trade_two]);
                            assert!(client.ready.load(Ordering::Acquire));
                            assert_eq!(state.ledger.working_amount().unwrap(), Decimal::new(9000, 4));
                            assert_eq!(state.ledger.unsettled_amount().unwrap(), Decimal::new(3000, 4));
                            let raw = fills.lock().unwrap();
                            assert_eq!(
                                raw.iter().map(|fill| fill.trade).collect::<Vec<_>>(),
                                [trade, trade_two]
                            );
                            let cache = cache.borrow();
                            let order = cache.order(&id).unwrap();
                            assert_eq!(order.trade_ids(), [&trade, &trade_two]);
                            assert_eq!(order.filled_qty(), Quantity::from("0.50"));
                            assert_eq!(order.leaves_qty(), Quantity::from("1.50"));
                            assert_eq!(
                                cache.position_for_order(&id).unwrap().signed_decimal_qty(),
                                Decimal::new(50, 2)
                            );
                            assert_eq!(venue.targets.lock().unwrap().len(), reads);
                            break;
                        }
                    }
                    tokio::task::yield_now().await;
                }
            }
            client.disconnect().await.unwrap();
            if close.is_some() {
                let state = client.private.lock().unwrap();
                assert!(
                    state
                        .barrier
                        .lock()
                        .unwrap()
                        .requested()
                        .iter()
                        .any(|(id, _, _)| *id == instrument)
                );
                assert_eq!(
                    cache
                        .borrow()
                        .position_for_order(&id)
                        .unwrap()
                        .signed_decimal_qty(),
                    first_qty
                );
            }
            client.dispose().unwrap();
            msgbus::unsubscribe_order_events(topic.as_str().into(), &handler);
            return;
        }

        let later_refresh = delivery == CashDelivery::WithRefresh;
        if later_refresh {
            refresh();
        }
        if matches!(
            delivery,
            CashDelivery::CashFirst | CashDelivery::WithRefresh
        ) {
            deliver_cash(submission_collection, &due);
            observe_decision(
                1,
                PassContinuation::Waiting,
                ApplicationState::Pending,
                Decimal::ZERO,
                0,
            )
            .await;
            engine.process(&fill);
        } else {
            engine.process(&fill);
            observe_decision(
                1,
                PassContinuation::Waiting,
                ApplicationState::Accepted,
                Decimal::ONE,
                1,
            )
            .await;
            deliver_cash(submission_collection, &due);
        }
        observe_decision(
            2,
            PassContinuation::Settled,
            ApplicationState::Accepted,
            Decimal::ONE,
            1,
        )
        .await;
        assert!(client.is_connected());
        assert!(output.is_empty());

        parked_cutoff.release();
        loop {
            match output.recv().await.unwrap() {
                ExecutionEvent::Account(_) => break,
                ExecutionEvent::Report(report) => {
                    engine.reconcile_execution_report(&report);
                }
                other => panic!("parked read republished execution: {other:?}"),
            }
        }
        if later_refresh {
            cutoffs.next(&venue).await.release();
            loop {
                match output.recv().await.unwrap() {
                    ExecutionEvent::Account(_) => break,
                    ExecutionEvent::Report(report) => {
                        engine.reconcile_execution_report(&report);
                    }
                    other => panic!("follow-up republished execution: {other:?}"),
                }
            }
        }
        let targets = venue.targets.lock().unwrap()[parked_start..].to_vec();
        let collections = 1 + usize::from(later_refresh);
        assert_eq!(
            targets
                .iter()
                .filter(|target| *target == "/historical/cutoff")
                .count(),
            collections
        );
        assert_eq!(
            targets
                .iter()
                .filter(|target| target.starts_with("/portfolio/balance?"))
                .count(),
            0
        );
        assert!(
            targets.iter().all(|target| target.starts_with('/')),
            "recovery must only read"
        );
        client.disconnect().await.unwrap();
        client.dispose().unwrap();
        msgbus::unsubscribe_order_events(topic.as_str().into(), &handler);
    })
    .await
    .unwrap();
}

async fn scoped_foreground_stream(
    client: &mut super::super::KalshiExecutionClient,
) -> (
    PrivateStream,
    tokio::sync::mpsc::UnboundedReceiver<PrivateEvent>,
) {
    use crate::websocket::messages::{KalshiChannel, KalshiSubscription};

    client.restore_cache().unwrap();
    super::super::account::fixtures::seed_total(
        &mut client.private.lock().unwrap().ledger,
        Decimal::from(100),
        UnixNanos::from(BALANCE_VENUE_NANOS),
    )
    .unwrap();
    client.install_fill_watch();
    client.install_account_watch();
    let (ws, mut receiver) =
        KalshiWebSocketClient::new_execution(client.transport.clone(), client.scoped_intake())
            .unwrap();
    ws.subscribe(KalshiSubscription {
        channel: KalshiChannel::MarketPositions,
        market_tickers: client
            .instrument_ids
            .iter()
            .map(|id| id.symbol.to_string())
            .collect(),
    })
    .unwrap();
    ws.subscribe(KalshiSubscription {
        channel: KalshiChannel::Fill,
        market_tickers: Vec::new(),
    })
    .unwrap();
    ws.connect().await.unwrap();
    while !matches!(receiver.recv().await.unwrap(), PrivateEvent::Ready { .. }) {}
    (
        PrivateStream {
            config: client.config.clone(),
            http: client.http.clone(),
            emitter: client.emitter.clone(),
            data_sender: None,
            state: Arc::clone(&client.private),
            definitions: Arc::clone(&client.definitions),
            instrument_ids: Arc::clone(&client.instrument_ids),
            instruments: client
                .core
                .cache()
                .instruments(&crate::common::consts::KALSHI_VENUE, None)
                .iter()
                .map(|instrument| instrument.id())
                .collect(),
            ready: Arc::clone(&client.ready),
            ws_client: ws,
            spawned_generation: 0,
        },
        receiver,
    )
}

fn assert_excluded_notice(worker: &PrivateStream, event: PrivateEvent) {
    let PrivateEvent::Notice(notice @ ExecutionNotice::Ignored) = event else {
        panic!("expected skipped position notification");
    };
    assert!(
        !worker
            .consume_notice(&mut worker.state.lock().unwrap(), notice, None)
            .unwrap()
    );
}

#[rstest]
#[case::before_live("/portfolio/positions", "before")]
#[case::before_archived("/historical/positions", "before")]
#[case::handoff_to_archive("handoff", "before")]
#[case::during_collection("/portfolio/positions", "collection")]
#[case::preparation_drain("/portfolio/positions", "preparation")]
#[tokio::test]
async fn scoped_previous_settlement_cannot_obstruct_recovery(
    #[case] tier: &str,
    #[case] when: &str,
) {
    use nautilus_common::{
        clients::ExecutionClient, live::runner::replace_exec_event_sender, messages::ExecutionEvent,
    };

    tokio::time::timeout(Duration::from_secs(20), async {
        let venue = ScopedProofVenue::open().await;
        let cache = Rc::new(RefCell::new(Cache::default()));
        cache
            .borrow_mut()
            .add_instrument(venue.instrument.clone().into())
            .unwrap();
        let mut portfolio = nautilus_portfolio::portfolio::Portfolio::new(
            Rc::new(RefCell::new(VirtualClock::new())),
            Rc::clone(&cache),
            None,
        );
        let (send, mut output) = tokio::sync::mpsc::unbounded_channel();
        replace_exec_event_sender(send);
        let mut client = venue.client(&cache);
        client.start().unwrap();
        let (worker, mut receiver) = scoped_foreground_stream(&mut client).await;
        let (send, mut incoming) = tokio::sync::mpsc::unbounded_channel();
        let (_commands, mut requests) = tokio::sync::mpsc::unbounded_channel();
        let refresh = AtomicBool::new(false);
        venue.books.lock().unwrap()["previous_tier"] = tier.into();

        if when == "before" {
            let event = venue.notify(SCOPED_PREVIOUS, "0.00", &mut receiver).await;
            assert_excluded_notice(&worker, event);
        }
        let mut prepared = {
            let prepared = worker.prepare_pass(&mut incoming, &mut requests, &refresh);
            tokio::pin!(prepared);
            if when == "collection" {
                std::future::poll_fn(|cx| {
                    assert!(std::future::Future::poll(prepared.as_mut(), cx).is_pending());
                    std::task::Poll::Ready(())
                })
                .await;
                let event = venue.notify(SCOPED_PREVIOUS, "0.00", &mut receiver).await;
                send.send(event).unwrap();
            }
            prepared.await.unwrap()
        };
        if when == "preparation" {
            send.send(venue.notify(SCOPED_PREVIOUS, "0.00", &mut receiver).await)
                .unwrap();
            worker
                .check_preparation(&mut incoming, &mut prepared.notices)
                .await
                .unwrap();
            assert!(incoming.is_empty());
        }
        assert!(prepared.notices.positions.is_empty());
        assert!(prepared.settlements.is_empty());
        assert!(prepared.snapshot.positions_settled.is_empty());
        let outcome = worker
            .apply_collected(&mut incoming, prepared, &refresh)
            .await
            .unwrap();
        assert!(matches!(outcome, RecoveryOutcome::Incomplete(_)));
        let ExecutionEvent::Account(account) = output.recv().await.unwrap() else {
            panic!("expected opening cash");
        };
        portfolio.update_account(&account);
        let finish = worker.finish_retained(&mut incoming);
        assert_eq!(finish.continuation, PassContinuation::Settled);
        assert!(is_complete(&finish.outcome));
        assert!(worker.ready.load(Ordering::Acquire));

        let (session, start) = {
            let state = worker.state.lock().unwrap();
            (state.session.clone(), state.start)
        };
        let requests = venue.targets.lock().unwrap().len();
        let event = venue.notify(SCOPED_PREVIOUS, "0.00", &mut receiver).await;
        assert_excluded_notice(&worker, event);
        assert!(worker.ready.load(Ordering::Acquire));
        let state = worker.state.lock().unwrap();
        assert_eq!(state.session, session);
        assert_eq!(state.start, start);
        assert!(state.recovery_targets().is_empty());
        assert_eq!(venue.targets.lock().unwrap().len(), requests);
        assert!(output.try_recv().is_err());
        venue.assert_no_previous_requests();
    })
    .await
    .unwrap();
}

#[derive(Clone, Copy, Debug)]
enum ScopedProofSchedule {
    InFlight,
    Queued,
    QueuedBeforeSelected,
    CloseHold,
}

#[rstest]
#[case::in_flight(ScopedProofSchedule::InFlight)]
#[case::queued(ScopedProofSchedule::Queued)]
#[case::queued_before_selected(ScopedProofSchedule::QueuedBeforeSelected)]
#[case::close_hold(ScopedProofSchedule::CloseHold)]
#[tokio::test]
async fn scoped_maker_fill_uses_one_populated_recovery_pass(#[case] schedule: ScopedProofSchedule) {
    use nautilus_common::{
        clients::ExecutionClient,
        live::runner::{replace_data_event_sender, replace_exec_event_sender},
        messages::{
            DataEvent, ExecutionEvent,
            execution::{ExecutionReport, SubmitOrder},
        },
    };
    use nautilus_model::{
        data::Data,
        enums::{LiquiditySide, OrderStatus, TimeInForce},
    };

    tokio::time::timeout(Duration::from_secs(30), async {
        let venue = ScopedProofVenue::open().await;
        let instrument = venue.instrument.id;
        let (sender, mut output) = tokio::sync::mpsc::unbounded_channel();
        replace_exec_event_sender(sender);
        let (data_tx, mut data) = tokio::sync::mpsc::unbounded_channel();
        replace_data_event_sender(data_tx.clone());

        let cache = Rc::new(RefCell::new(Cache::default()));
        cache
            .borrow_mut()
            .add_instrument(venue.instrument.clone().into())
            .unwrap();
        let clock: Rc<RefCell<dyn Clock>> = Rc::new(RefCell::new(VirtualClock::new()));
        let mut engine = ExecutionEngine::new(Rc::clone(&clock), Rc::clone(&cache), None);
        let mut portfolio = nautilus_portfolio::portfolio::Portfolio::new(
            Rc::clone(&clock),
            Rc::clone(&cache),
            None,
        );
        let manager = Rc::new(RefCell::new(OrderManager::new(
            clock,
            Rc::clone(&cache),
            false,
        )));
        let strategy_id = StrategyId::from("SCOPED-PROOF-001");
        let topic = format!("events.order.{strategy_id}");
        let raw_fills = Rc::new(std::cell::Cell::new(0));
        let count = Rc::clone(&raw_fills);
        let handler = TypedHandler::from(move |event: &OrderEventAny| {
            if matches!(event, OrderEventAny::Filled(_)) {
                count.set(count.get() + 1);
            }
            manager.borrow_mut().handle_event(event);
        });
        msgbus::subscribe_order_events(topic.as_str().into(), handler.clone(), None);

        let mut client = venue.client(&cache);
        client.start().unwrap();
        {
            let connect = client.connect();
            tokio::pin!(connect);
            loop {
                tokio::select! {
                    result = &mut connect => { result.unwrap(); break; }
                    event = output.recv() => match event.unwrap() {
                        ExecutionEvent::Account(account) => portfolio.update_account(&account),
                        other => panic!("unexpected fresh-start event {other:?}"),
                    }
                }
            }
        }
        assert!(client.is_connected());
        let DataEvent::Data(Data::Instrument(definition)) = data.try_recv().unwrap() else {
            panic!("expected the selected startup instrument");
        };
        assert_eq!(definition.id(), instrument);
        assert!(data.try_recv().is_err());
        let id = ClientOrderId::from(SCOPED_ORDER);
        let trade = TradeId::from(SCOPED_TRADE);
        let order = OrderTestBuilder::new(OrderType::Limit)
            .trader_id("TRADER-001".into())
            .strategy_id(strategy_id)
            .instrument_id(instrument)
            .client_order_id(id)
            .side(OrderSide::Buy)
            .quantity(Quantity::from("2.00"))
            .price(Price::from("0.600000"))
            .time_in_force(TimeInForce::Gtc)
            .post_only(true)
            .ts_init(get_atomic_clock_realtime().get_time_ns())
            .build();
        cache
            .borrow_mut()
            .add_order(order.clone(), None, Some(client.client_id()), false)
            .unwrap();
        client
            .submit_order(SubmitOrder::from_order(
                &order,
                order.trader_id(),
                Some(client.client_id()),
                None,
                nautilus_core::UUID4::new(),
                order.ts_init(),
            ))
            .unwrap();

        while cache.borrow().order(&id).unwrap().status() != OrderStatus::Accepted {
            match output.recv().await.unwrap() {
                ExecutionEvent::Order(event) => engine.process(&event),
                ExecutionEvent::Account(account) => portfolio.update_account(&account),
                other => panic!("unexpected submission event {other:?}"),
            }
        }
        assert_eq!(
            cache.borrow().order(&id).unwrap().venue_order_id(),
            Some(SCOPED_ORDER.into())
        );
        assert!(
            venue
                .targets
                .lock()
                .unwrap()
                .iter()
                .any(|target| target.split('?').next() == Some("POST /portfolio/events/orders"))
        );
        client.disconnect().await.unwrap();
        client.dispose().unwrap();
        while let Ok(event) = output.try_recv() {
            match event {
                ExecutionEvent::Order(event) => engine.process(&event),
                ExecutionEvent::Account(account) => portfolio.update_account(&account),
                other => panic!("unexpected shutdown event {other:?}"),
            }
        }

        // Drive the reconnect's recovery explicitly on the owner runtime. The new worker restores
        // the actual accepted order through the same Cache restoration used by connect.
        let mut client = venue.client(&cache);
        client.start().unwrap();
        let (worker, mut socket) = scoped_foreground_stream(&mut client).await;
        let (send, mut incoming) = tokio::sync::mpsc::unbounded_channel();
        let (_commands, mut requests) = tokio::sync::mpsc::unbounded_channel();
        let refresh = AtomicBool::new(false);
        venue.maker_partial(&order);
        let outcome = {
            let recover = worker.recover(&mut incoming, &mut requests, &refresh);
            tokio::pin!(recover);
            if matches!(schedule, ScopedProofSchedule::InFlight) {
                std::future::poll_fn(|cx| {
                    assert!(std::future::Future::poll(recover.as_mut(), cx).is_pending());
                    std::task::Poll::Ready(())
                })
                .await;
                send.send(venue.notify(SCOPED_PREVIOUS, "0.00", &mut socket).await)
                    .unwrap();
            }
            recover.await.unwrap()
        };

        let mut held = None;
        let mut emitted_fills = 0;
        let mut emitted_positions = 0;
        while let Ok(event) = output.try_recv() {
            match event {
                ExecutionEvent::Order(event @ OrderEventAny::Filled(_)) => {
                    emitted_fills += 1;
                    assert!(held.replace(event).is_none());
                }
                ExecutionEvent::Order(event) => engine.process(&event),
                ExecutionEvent::Account(account) => portfolio.update_account(&account),
                ExecutionEvent::Report(ExecutionReport::Position(report)) => {
                    emitted_positions += 1;
                    assert_eq!(report.instrument_id, instrument);
                    assert_eq!(report.quantity, Quantity::from("1.00"));
                }
                other => panic!("unexpected recovery evidence {other:?}"),
            }
        }
        assert_eq!(emitted_fills, 1);
        assert_eq!(emitted_positions, 1);
        let held = held.unwrap();
        let OrderEventAny::Filled(fill) = &held else {
            unreachable!()
        };
        assert_eq!(fill.instrument_id, instrument);
        assert_eq!(fill.trade_id, trade);
        assert_eq!(fill.client_order_id, id);
        assert_eq!(fill.venue_order_id, SCOPED_ORDER.into());
        assert_eq!(fill.last_px, Price::from("0.600000"));
        assert_eq!(fill.last_qty, Quantity::from("1.00"));
        assert_eq!(fill.liquidity_side, LiquiditySide::Maker);

        let read = |actual_outcome: &RecoveryOutcome| {
            let state = worker.state.lock().unwrap();
            let registry = state.registry.lock().unwrap();
            let cache = cache.borrow();
            let order = cache.order(&id).unwrap();
            let net: Decimal = cache
                .positions_open(None, Some(&instrument), None, None, None)
                .iter()
                .map(|position| position.signed_decimal_qty())
                .sum();
            (
                is_complete(actual_outcome),
                worker.ready.load(Ordering::Acquire),
                registry.state(id, trade),
                raw_fills.get(),
                order.filled_qty().as_decimal(),
                order.leaves_qty().as_decimal(),
                net,
            )
        };
        let before = read(&outcome);
        assert_eq!(
            before,
            (
                false,
                false,
                Some(ApplicationState::Pending),
                0,
                Decimal::ZERO,
                Decimal::TWO,
                Decimal::ZERO
            )
        );
        {
            let state = worker.state.lock().unwrap();
            let registry = state.registry.lock().unwrap();
            assert_eq!(registry.attempt_id(id, trade), Some(fill.event_id));
        }

        engine.process(&held);
        let applied = read(&outcome);
        assert_eq!(
            applied,
            (
                false,
                false,
                Some(ApplicationState::Accepted),
                1,
                Decimal::ONE,
                Decimal::ONE,
                Decimal::ONE
            )
        );
        {
            let state = worker.state.lock().unwrap();
            let registry = state.registry.lock().unwrap();
            assert_eq!(registry.proof_of(id, trade), Some(ProofSource::Publication));
            assert_eq!(registry.accepted_trades(id), vec![trade]);
        }
        let reads = venue.targets.lock().unwrap().len();
        if matches!(
            schedule,
            ScopedProofSchedule::Queued | ScopedProofSchedule::QueuedBeforeSelected
        ) {
            send.send(venue.notify(SCOPED_PREVIOUS, "0.00", &mut socket).await)
                .unwrap();
            if matches!(schedule, ScopedProofSchedule::QueuedBeforeSelected) {
                send.send(
                    venue
                        .notify(instrument.symbol.as_str(), "1.00", &mut socket)
                        .await,
                )
                .unwrap();
                assert_eq!(incoming.len(), 2);
            } else {
                assert_eq!(incoming.len(), 1);
            }
        }

        let (finish, venue_refresh) = worker.recheck_retained(&mut incoming).await;
        let finished = read(&finish.outcome);
        if matches!(schedule, ScopedProofSchedule::QueuedBeforeSelected) {
            assert_eq!(finish.continuation, PassContinuation::Stale);
            assert!(
                venue_refresh,
                "the dequeued current-contract notice requires recovery"
            );
            assert_eq!(finished, applied);
            assert!(
                worker
                    .state
                    .lock()
                    .unwrap()
                    .notices_positions
                    .contains_key(&instrument)
            );
        } else {
            assert_eq!(finish.continuation, PassContinuation::Settled);
            assert!(!venue_refresh);
            assert_eq!(
                finished,
                (
                    true,
                    true,
                    Some(ApplicationState::Accepted),
                    1,
                    Decimal::ONE,
                    Decimal::ONE,
                    Decimal::ONE
                )
            );
        }
        assert!(incoming.is_empty());
        assert_eq!(venue.targets.lock().unwrap().len(), reads);
        assert!(output.try_recv().is_err());
        assert!(
            worker
                .state
                .lock()
                .unwrap()
                .recovery_targets()
                .iter()
                .all(|id| *id == instrument)
        );
        venue.assert_no_previous_requests();

        if matches!(schedule, ScopedProofSchedule::CloseHold) {
            let debt = TradeId::from("4dc337d8-00bb-4d37-983f-c90d3344647d");
            let now = jiff::Timestamp::now();
            venue
                .frames
                .send(serde_json::json!({
                    "type": "fill", "msg": {
                        "trade_id": debt.as_str(), "fill_id": debt.as_str(),
                        "order_id": SCOPED_ORDER, "market_ticker": instrument.symbol.as_str(),
                        "ts": now.as_second(), "ts_ms": now.as_millisecond(),
                        "exchange_index": 3, "subaccount": 0, "post_position_fp": "2.00",
                        "side": "yes", "action": "buy", "purchased_side": "yes",
                        "outcome_side": "yes", "book_side": "bid", "is_taker": false,
                        "count_fp": "1.00", "yes_price_dollars": "0.600000", "fee_cost": "0.00",
                    },
                }))
                .unwrap();
            loop {
                if matches!(
                    socket.recv().await.unwrap(),
                    PrivateEvent::Notice(ExecutionNotice::Fill(..))
                ) {
                    break;
                }
            }
            let settled_time = get_atomic_clock_realtime().get_time_ns();
            venue.books.lock().unwrap()["selected_finalized_at"] =
                jiff::Timestamp::from_nanosecond(i128::from(settled_time.as_u64()))
                    .unwrap()
                    .to_string()
                    .into();
            let finalized = worker
                .http
                .get_market(instrument.symbol.as_str())
                .await
                .unwrap()
                .market;
            assert_eq!(
                finalized.status,
                crate::common::enums::MarketStatus::Finalized
            );
            let Field::Value(value) = finalized.settlement_value_dollars else {
                panic!("settlement must include its payout");
            };
            let close_time = timestamp(&finalized.settlement_ts).unwrap();
            assert_eq!(close_time, settled_time);
            let close = InstrumentClose::new(
                instrument,
                Price::from_decimal(value.0).unwrap(),
                InstrumentCloseType::ContractExpired,
                close_time,
                settled_time,
            );
            assert!(!super::super::settlement::publish_close(&data_tx.into(), close).unwrap());
            assert!(data.try_recv().is_err());
            let state = worker.state.lock().unwrap();
            assert!(
                state
                    .barrier
                    .lock()
                    .unwrap()
                    .requested()
                    .iter()
                    .any(|(id, _, _)| *id == instrument)
            );
            let registry = state.registry.lock().unwrap();
            assert!(registry.notices().contains_key(&debt));
            assert!(registry.open_fill_instruments().contains(&instrument));
            drop(registry);
            drop(state);
            let cache = cache.borrow();
            assert!(cache.instrument_close(&instrument).is_none());
            let net: Decimal = cache
                .positions_open(None, Some(&instrument), None, None, None)
                .iter()
                .map(|position| position.signed_decimal_qty())
                .sum();
            assert_eq!(net, Decimal::ONE);
            assert_eq!(raw_fills.get(), 1);
        }
        worker.ws_client.stop().await.unwrap();
        msgbus::unsubscribe_order_events(topic.as_str().into(), &handler);
    })
    .await
    .unwrap();
}

#[rstest]
#[case::yes("yes", "1.000000")]
#[case::no("no", "0.000000")]
#[tokio::test]
async fn maker_pending_close_survives_delayed_final_metadata(
    #[case] result: &str,
    #[case] payout: &str,
) {
    use nautilus_common::messages::DataEvent;
    use nautilus_model::{
        data::{Data, InstrumentClose},
        enums::InstrumentCloseType,
    };
    use serde_json::{Value, json};

    use super::super::settlement::{Registration, publish_close};

    tokio::time::timeout(Duration::from_secs(5), async {
        let definitions: Value =
            serde_json::from_str(include_str!("../../test_data/instruments.json")).unwrap();
        let definition = &definitions["definitions"]["settled"];
        let mut market = definition["market"].clone();
        market["status"] = "determined".into();
        market["result"] = result.into();
        market["settlement_value_dollars"] = payout.into();
        let ts = timestamp(&Field::Value(
            market["settlement_ts"].as_str().unwrap().parse().unwrap(),
        ))
        .unwrap();
        let instrument = crate::http::parse::parse_instrument(
            &serde_json::from_value(market.clone()).unwrap(),
            &serde_json::from_value(definition["event"].clone()).unwrap(),
            ts,
        )
        .unwrap();
        let id = instrument.id;
        let close = InstrumentClose::new(
            id,
            Price::from(payout),
            InstrumentCloseType::ContractExpired,
            ts,
            ts,
        );
        let requested = vec![(id, Decimal::from_str_exact(payout).unwrap(), ts)];

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let transport = KalshiDataClientConfig {
            base_url_http: Some(format!("http://{}", listener.local_addr().unwrap()).into()),
            ..Default::default()
        };
        let market = Arc::new(Mutex::new(market));
        let response = Arc::clone(&market);
        let server = tokio::spawn(serve_recovery(listener, Arc::default(), move |target| {
            assert_eq!(target, format!("/markets/{}", id.symbol));
            (200, json!({"market": *response.lock().unwrap()}))
        })); // tokio-import-ok

        let mut worker = stream(&transport);
        worker.config.exchange_index = 2;
        worker.instruments.insert(id);
        let (send, mut output) = tokio::sync::mpsc::unbounded_channel();
        let sender: nautilus_common::live::sender::EventSender<DataEvent> = send.into();
        let mut cache = Cache::default();
        cache.add_instrument(instrument.clone().into()).unwrap();
        let account = worker.emitter.account_id();
        let (barrier, registry) = {
            let mut state = worker.state.lock().unwrap();
            state.invalidate();
            state.positions.insert(id, Decimal::ZERO);
            state.barrier.lock().unwrap().track(id);
            cache
                .update_account_state(&session_account(account, &state.session))
                .unwrap();
            state.observe_cached(&cache, account);
            (Arc::clone(&state.barrier), Arc::clone(&state.registry))
        };
        let _registration = Registration::new(sender.clone(), &barrier, &registry);
        assert!(!publish_close(&sender, close).unwrap());
        assert!(output.is_empty());
        assert_eq!(barrier.lock().unwrap().requested(), requested);

        let fixtures: Value =
            serde_json::from_str(include_str!("../../test_data/rest_responses.json")).unwrap();
        let snapshot = KalshiExecutionSnapshot {
            orders: Vec::new(),
            fills: Vec::new(),
            positions: Vec::new(),
            positions_settled: Vec::new(),
            cutoff: serde_json::from_value(fixtures["cutoff"].clone()).unwrap(),
            lookback_start: None,
            ts_init: ts,
        };
        assert_eq!(
            worker
                .prepare_settlements(&snapshot)
                .await
                .err()
                .expect("determined metadata must withhold the settlement")
                .to_string(),
            "final close lacks authoritative settlement metadata"
        );
        {
            let mut state = worker.state.lock().unwrap();
            state.invalidate();
            cache
                .update_account_state(&session_account(account, &state.session))
                .unwrap();
            state.observe_cached(&cache, account);
        }
        assert_eq!(barrier.lock().unwrap().requested(), requested);
        assert!(output.is_empty());

        market.lock().unwrap()["status"] = "finalized".into();
        let (settlements, _) = worker.prepare_settlements(&snapshot).await.unwrap();
        let [(settlement, _)] = settlements.as_slice() else {
            panic!("expected one validated settlement");
        };
        assert_eq!(
            (
                settlement.instrument_id,
                settlement.value,
                settlement.ts_event
            ),
            requested[0]
        );
        assert_eq!(settlement.net, None);
        {
            let mut state = worker.state.lock().unwrap();
            state
                .settle(
                    &instrument,
                    settlement.value,
                    settlement.ts_event,
                    ts,
                    None,
                    &worker.emitter,
                )
                .unwrap();
            state.observe_cached(&cache, account);
        }
        assert!(publish_close(&sender, close).unwrap());
        let DataEvent::Data(Data::InstrumentClose(actual)) = output.try_recv().unwrap() else {
            panic!("expected the requested instrument close");
        };
        assert_eq!(actual, close);
        assert!(output.is_empty());
        assert!(barrier.lock().unwrap().requested().is_empty());
        server.abort();
    })
    .await
    .unwrap();
}

#[rstest]
#[case::positive("0.75")]
#[case::negative("-0.75")]
#[tokio::test]
async fn scoped_selected_cold_opening_is_typed_even_with_a_previous_notice(#[case] net: &str) {
    use nautilus_common::{clients::ExecutionClient, live::runner::replace_exec_event_sender};

    tokio::time::timeout(Duration::from_secs(20), async {
        let venue = ScopedProofVenue::open().await;
        let cache = Rc::new(RefCell::new(Cache::default()));
        cache.borrow_mut().add_instrument(venue.instrument.clone().into()).unwrap();
        let (emitter, mut output) = tokio::sync::mpsc::unbounded_channel();
        replace_exec_event_sender(emitter);
        let mut client = venue.client(&cache);
        client.start().unwrap();
        let (worker, mut socket) = scoped_foreground_stream(&mut client).await;
        venue.books.lock().unwrap()["positions"] = serde_json::json!({
            "market_positions": [{
                "ticker": venue.instrument.id.symbol.as_str(), "exchange_index": 3,
                "position_fp": net, "market_exposure_dollars": "0.30", "total_traded_dollars": "0.30",
                "realized_pnl_dollars": "0.00", "fees_paid_dollars": "0.00",
                "last_updated_ts": "2026-10-17T03:32:00Z",
            }],
            "event_positions": [], "cursor": "",
        });
        let (send, mut incoming) = tokio::sync::mpsc::unbounded_channel();
        let (_commands, mut requests) = tokio::sync::mpsc::unbounded_channel();
        let refresh = AtomicBool::new(false);
        let recover = worker.recover(&mut incoming, &mut requests, &refresh);
        tokio::pin!(recover);
        std::future::poll_fn(|cx| {
            assert!(std::future::Future::poll(recover.as_mut(), cx).is_pending());
            std::task::Poll::Ready(())
        }).await;
        send.send(venue.notify(SCOPED_PREVIOUS, "0.00", &mut socket).await).unwrap();
        let error = recover.await.unwrap_err();
        assert!(matches!(
            error.downcast_ref::<RecoveryContextError>(),
            Some(RecoveryContextError::Position),
        ), "{error:#}");
        assert!(!worker.ready.load(Ordering::Acquire));
        assert!(output.try_recv().is_err());
        venue.assert_no_previous_requests();
        worker.ws_client.stop().await.unwrap();
    }).await.unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn cash_callback_returns_before_worker_decides() {
    let (mut peer, owner, _counts, due, _) = piece5_accepted_pass(true).await;
    let cache = Rc::clone(&owner.cache);
    let mut client = admission_client(&peer, Rc::clone(&cache));
    client.install_account_watch();
    let mut portfolio = portfolio_on(&cache);
    while peer.requests.try_recv().is_ok() {}
    drain_socket_controls(&mut peer.ws_events);

    // No driver is running. The callback must return with the wake still queued.
    let started = std::time::Instant::now();
    portfolio.update_account(&due);
    assert!(started.elapsed() < std::time::Duration::from_secs(1));
    assert!(!peer.private.ready.load(Ordering::Acquire));
    assert!(matches!(
        peer.requests.try_recv().unwrap(),
        PrivateStreamCommand::AccountObserved
    ));
    let decision = finish_socket(&mut peer);
    assert_eq!(decision.continuation, PassContinuation::Settled);
    assert!(peer.private.ready.load(Ordering::Acquire));
    peer.shutdown().await;
}

#[tokio::test]
async fn validated_fill_replay_survives_decline_and_balance_release() {
    later_positive_after_decline(true).await;
}

#[tokio::test]
async fn partial_fill_then_amend_then_cancel_preserves_consumed_principal() {
    let mut peer = ProofPeer::open_book("1.00", "0.25", "0.75").await;
    {
        peer.books.lock().unwrap().fills["fills"][0]["fee_cost"] = "0.00".into();
        let mut state = peer.private.state.lock().unwrap();
        super::super::account::fixtures::seed_total(
            &mut state.ledger,
            "1.0001".parse().unwrap(),
            UnixNanos::from(BALANCE_VENUE_NANOS),
        )
        .unwrap();
    }
    let _ = peer.recover().await;
    let mut events = peer.drain();
    let counts = Counts::new();
    let owner = Owner::new(&peer, &counts, true);
    let (_, filled) = split_held(std::mem::take(&mut events), peer.trade_id);
    owner.engine.borrow_mut().process(&filled.unwrap());
    assert_proof_cash(&peer, "0.4500", "0.1500", "0.4001");
    {
        let mut books = peer.books.lock().unwrap();
        let order = &mut books.orders["orders"][0];
        order["initial_count_fp"] = "0.75".into();
        order["remaining_count_fp"] = "0.50".into();
        order["yes_price_dollars"] = "0.7500".into();
        order["no_price_dollars"] = "0.2500".into();
        order["last_update_time"] = "2026-10-17T03:32:01Z".into();
    }
    let _ = peer.recover().await;
    assert_eq!(count_trade(&peer.drain(), peer.trade_id), 0);
    assert_proof_cash(&peer, "0.3750", "0.1500", "0.4751");
    {
        let mut books = peer.books.lock().unwrap();
        let order = &mut books.orders["orders"][0];
        order["status"] = "canceled".into();
        order["remaining_count_fp"] = "0.00".into();
        order["last_update_time"] = "2026-10-17T03:32:02Z".into();
    }
    let _ = peer.recover().await;
    assert_eq!(count_trade(&peer.drain(), peer.trade_id), 0);
    assert_proof_cash(&peer, "0", "0.1500", "0.8501");
    peer.shutdown().await;
}

fn assert_proof_cash(peer: &ProofPeer, working: &str, unsettled: &str, free: &str) {
    let state = peer.private.state.lock().unwrap();
    assert_eq!(
        state.ledger.working_amount().unwrap(),
        working.parse::<Decimal>().unwrap()
    );
    assert_eq!(
        state.ledger.unsettled_amount().unwrap(),
        unsettled.parse::<Decimal>().unwrap()
    );
    let cash = state.ledger.balance().unwrap();
    assert_eq!(
        cash.total.as_decimal(),
        "1.0001".parse::<Decimal>().unwrap()
    );
    assert_eq!(cash.free.as_decimal(), free.parse::<Decimal>().unwrap());
}

#[tokio::test]
async fn settlement_credit_cannot_discharge_unresolved_execution() {
    use super::super::settlement::{Registration, publish_close};

    let mut peer = ProofPeer::open_fill_socket().await;
    let (owner, counts) = accept_socket(&mut peer).await;
    peer.push_fill(TRADE_TWO, "0.20", "2026-10-17T03:31:40Z");
    {
        let mut books = peer.books.lock().unwrap();
        books.orders["orders"][0]["fill_count_fp"] = "1.20".into();
        books.orders["orders"][0]["remaining_count_fp"] = "0.80".into();
        books.positions["market_positions"][0]["position_fp"] = "1.20".into();
    }
    let _ = recover_socket(&mut peer).await;
    let events = peer.drain();
    let second_trade = TradeId::from(TRADE_TWO);
    let (_, second) = split_held(events, second_trade);
    let second = second.expect("second venue execution");
    let id = peer.instrument_id;
    let ts = UnixNanos::from(BALANCE_VENUE_NANOS);
    let close = InstrumentClose::new(
        id,
        Price::from("1.00"),
        InstrumentCloseType::ContractExpired,
        ts,
        ts,
    );
    let (data, mut closes) = tokio::sync::mpsc::unbounded_channel();
    let sender: EventSender<DataEvent> = data.into();
    let (barrier, registry) = {
        let state = peer.private.state.lock().unwrap();
        (Arc::clone(&state.barrier), Arc::clone(&state.registry))
    };
    let _registration = Registration::new(sender.clone(), &barrier, &registry);
    let sampled_before_settlement = get_atomic_clock_realtime().get_time_ns();
    barrier
        .lock()
        .unwrap()
        .prepare(id, Decimal::ONE, ts, Decimal::new(120, 2))
        .unwrap();
    let publish_sample = |peer: &mut ProofPeer, sampled_at: UnixNanos| {
        let mut state = peer.private.state.lock().unwrap();
        state
            .ledger
            .install_total(
                Decimal::from(101),
                ts,
                get_atomic_clock_realtime().get_time_ns(),
                sampled_at,
                &std::collections::HashSet::new(),
            )
            .unwrap();
        state
            .publish_balance(&peer.private.emitter, true, false)
            .unwrap();
        drop(state);
        let event = take_account(peer);
        stage_account(&owner.cache, &event);
        peer.private
            .state
            .lock()
            .unwrap()
            .observe_cached(&owner.cache.borrow(), peer.account_id);
    };
    publish_sample(&mut peer, sampled_before_settlement);
    assert!(!publish_close(&sender, close).unwrap());
    owner.engine.borrow_mut().process(&second);
    assert_eq!(counts.manager.load(Ordering::SeqCst), 2);
    peer.private
        .state
        .lock()
        .unwrap()
        .observe_cached(&owner.cache.borrow(), peer.account_id);
    assert!(
        !publish_close(&sender, close).unwrap(),
        "payable exposure requires a later balance sample"
    );
    {
        let mut state = peer.private.state.lock().unwrap();
        assert!(
            state
                .ledger
                .install_total(
                    Decimal::from(102),
                    UnixNanos::from(1),
                    ts,
                    ts,
                    &std::collections::HashSet::new(),
                )
                .is_err()
        );
        assert_eq!(
            state.ledger.balance().unwrap().total.as_decimal(),
            Decimal::from(101)
        );
    }
    assert!(!publish_close(&sender, close).unwrap());
    publish_sample(&mut peer, get_atomic_clock_realtime().get_time_ns());
    assert!(publish_close(&sender, close).unwrap());
    assert!(
        matches!(closes.try_recv(), Ok(DataEvent::Data(Data::InstrumentClose(actual))) if actual == close)
    );
    assert!(closes.try_recv().is_err());
    peer.shutdown().await;

    let mut flat = ProofPeer::open().await;
    let _ = grant_without_local_fill(&mut flat).await;
    let owner = Owner::new(&flat, &Counts::new(), true);
    let (sender, _registration, close, _closes) = arm_close(&flat, &owner);
    assert!(
        publish_close(&sender, close).unwrap(),
        "a flat close needs no newer balance"
    );
    flat.shutdown().await;
}

#[tokio::test]
async fn cumulative_gap_without_fill_rows_holds_close() {
    assert_cumulative_gap_holds_close(None, None).await;
}

#[tokio::test]
async fn cumulative_gap_survives_sibling_error() {
    for sibling in ["order-0", "order-b"] {
        assert_cumulative_gap_holds_close(Some(sibling), None).await;
    }
}

#[tokio::test]
async fn report_gaps_retain_cumulative_evidence() {
    use nautilus_model::orders::stubs::TestOrderEventStubs;

    for schedule in ["positions", "mass page", "fill page", "fill zero"] {
        assert_cumulative_gap_holds_close(None, Some(schedule)).await;
    }
    let mut peer = ProofPeer::open_book_scoped("0.60", "0.30", "0.30", false, false, false).await;
    let mut init = peer.cached_order.init_event().clone();
    init.client_order_id = CLIENT.into();
    let mut order = OrderAny::try_from(init).unwrap();
    order
        .apply(TestOrderEventStubs::submitted(&order, peer.account_id))
        .unwrap();
    peer.private.state.lock().unwrap().restore(order);
    replace_row_client_id(&peer, VENUE_ORDER, CLIENT);
    peer.set_fill("0.50", "0.10", "0.30");
    peer.books.lock().unwrap().fills["fills"][0]["is_taker"] = false.into();
    assert!(!is_complete(&peer.recover().await));
    {
        let state = peer.private.state.lock().unwrap();
        assert!(state.bindings.get(&VENUE_ORDER.into()).is_none());
        let registry = state.registry.lock().unwrap();
        assert!(registry.expectation(CLIENT.into(), peer.trade_id).is_some());
    }
    let client = admission_client(&peer, Rc::new(RefCell::new(Cache::default())));
    {
        let mut books = peer.books.lock().unwrap();
        books.orders["orders"] = serde_json::json!([]);
        books.fills["fills"][0]["count_fp"] = "0.31".into();
    }
    let err = run_fill_report(&client, &peer, false).await.unwrap_err();
    assert_eq!(err.to_string(), "orphan fill contradicts bound execution");
    peer.shutdown().await;
}

async fn assert_cumulative_gap_holds_close(failing_sibling: Option<&str>, schedule: Option<&str>) {
    use nautilus_common::messages::{ExecutionEvent, ExecutionReport};

    use super::super::settlement::{Registration, publish_close};

    let mut peer = ProofPeer::open_book("0.50", "0.00", "0.50").await;
    peer.set_fill("0.00", "0.50", "0.00");
    let sibling_id = failing_sibling.unwrap_or("order-b");
    let b = restore_sibling(&peer, "client-b", sibling_id, "0.50");
    {
        let mut books = peer.books.lock().unwrap();
        let mut sibling = books.orders["orders"][0].clone();
        sibling["client_order_id"] = "client-b".into();
        sibling["order_id"] = sibling_id.into();
        books.orders["orders"].as_array_mut().unwrap().push(sibling);
    }
    let baseline = peer.recover().await;
    peer.drain();
    open_observed_replay(&mut peer, &baseline);
    let owner = Owner::new(&peer, &Counts::new(), true);
    let (barrier, registry) = {
        let state = peer.private.state.lock().unwrap();
        owner
            .cache
            .borrow_mut()
            .add_order(state.orders[&b].order.clone(), None, None, false)
            .unwrap();
        assert!(state.start > peer.cached_order.ts_init());
        (Arc::clone(&state.barrier), Arc::clone(&state.registry))
    };

    let (data, mut closes) = tokio::sync::mpsc::unbounded_channel();
    let data = EventSender::from(data);
    let _registration = Registration::new(data.clone(), &barrier, &registry);
    let settled = "2026-10-24T00:00:00Z";
    let ts = timestamp(&Field::Value(settled.parse().unwrap())).unwrap();
    let close = InstrumentClose::new(
        peer.instrument_id,
        Price::from("0.00"),
        InstrumentCloseType::ContractExpired,
        ts,
        ts,
    );

    peer.set_fill("0.50", "0.00", "0.50");
    {
        let mut books = peer.books.lock().unwrap();
        books.orders["orders"][0]["status"] = "executed".into();
    }
    use super::super::FILL_SHORTFALL;
    let shortfall =
        |result: anyhow::Result<()>| assert_eq!(result.unwrap_err().to_string(), FILL_SHORTFALL);
    let client = schedule.map(|_| admission_client(&peer, Rc::clone(&owner.cache)));
    if let (Some(schedule), Some(client)) = (schedule, &client) {
        stage_account(&owner.cache, peer.emitted_account.as_ref().unwrap());
        assert!(passive_connected(client));
        let page = schedule.ends_with("page");
        if page {
            peer.push_fill("maker-b", "0.30", "2026-10-17T03:31:31Z");
            if schedule == "mass page" {
                peer.push_fill(TRADE, "0.30", "2026-10-17T03:31:30Z");
            }
            let mut books = peer.books.lock().unwrap();
            books.fills["fills"][0]["order_id"] = "order-b".into();
            for fill in books.fills["fills"].as_array_mut().unwrap() {
                fill["is_taker"] = false.into();
            }
            books.orders["orders"][1]["fill_count_fp"] = "0.30".into();
            books.fills["cursor"] = "next".into();
            books.fail_live_fills_after = Some(books.live_fill_hits + 1);
        } else if schedule == "positions" {
            peer.books.lock().unwrap().overrides.push((
                "/portfolio/positions",
                500,
                serde_json::Value::Null,
            ));
        }
        let mass = matches!(schedule, "positions" | "mass page");
        let err = run_fill_report(client, &peer, mass).await.unwrap_err();
        let expected = if schedule == "fill zero" {
            FILL_SHORTFALL
        } else {
            "500"
        };
        assert!(format!("{err:#}").contains(expected));
        assert_eq!(peer.requests.len(), 1);
        assert!(!passive_connected(client));
        let start = peer.private.state.lock().unwrap().start;
        assert_eq!(start, peer.cached_order.ts_init());

        if page {
            assert_eq!(rest_contains(&peer, TRADE), mass);
            assert_eq!(rest_contains(&peer, "maker-b"), mass);
        }
        peer.books.lock().unwrap().overrides.clear();
        omit_local_fill(&peer);
        peer.set_fill("0.00", "0.50", "0.00");
        let orders = {
            let mut books = peer.books.lock().unwrap();
            books.orders["orders"][0]["status"] = "resting".into();
            std::mem::replace(&mut books.orders["orders"], serde_json::json!([]))
        };
        shortfall(run_fill_report(client, &peer, false).await);
        peer.books.lock().unwrap().orders["orders"] = orders;
        shortfall(run_fill_report(client, &peer, false).await);
        assert_eq!(peer.requests.len(), 1);
        if page {
            let required = peer
                .private
                .state
                .lock()
                .unwrap()
                .report_gap(VENUE_ORDER.into(), None);
            assert_eq!(required, Decimal::new(50, 2));
            assert!(!publish_close(&data, close).unwrap());
            peer.shutdown().await;
            return;
        }
    } else if failing_sibling.is_some() {
        peer.books.lock().unwrap().orders["orders"][1]["no_price_dollars"] = "0.45".into();
        let e = peer
            .recover_result()
            .await
            .expect_err("invalid sibling price");
        assert_eq!(e.to_string(), "inconsistent complementary execution prices");
        assert!(!peer.private.note_pass_error(&e));
        assert!(peer.drain().is_empty());
        let earliest = peer.cached_order.ts_init();
        assert_eq!(peer.private.state.lock().unwrap().start, earliest);
    } else {
        assert!(!is_complete(&peer.recover().await));
        assert!(
            peer.drain()
                .iter()
                .all(|event| matches!(event, ExecutionEvent::Account(_)))
        );
    }
    assert!(!peer.private.ready.load(Ordering::Acquire));
    assert!(peer.private.state.lock().unwrap().epoch.is_none());
    {
        let registry = registry.lock().unwrap();
        assert!(registry.rest_rows().is_empty());
        assert!(registry.notices().is_empty());
        assert!(registry.open_fill_instruments().is_empty());
    }
    assert!(!publish_close(&data, close).unwrap());

    {
        let mut books = peer.books.lock().unwrap();
        books.finalized_at = Some(settled.into());
        books.orders["orders"][0]["status"] = "resting".into();
        books.orders["orders"][1]["status"] = "canceled".into();
        books.orders["orders"][1]["remaining_count_fp"] = "0.00".into();
        if failing_sibling.is_some() {
            books.orders["orders"][1]["no_price_dollars"] = "0.40".into();
        }
    }
    peer.set_fill("0.30", "0.20", "0.50");
    assert!(!is_complete(&peer.recover().await));
    for event in peer.drain() {
        match event {
            ExecutionEvent::Order(event @ OrderEventAny::Canceled(_)) => {
                assert_eq!(event.client_order_id(), b);
                owner.engine.borrow_mut().process(&event);
            }
            ExecutionEvent::Account(_) => {}
            event => panic!("unexpected gap publication {event:?}"),
        }
    }
    assert!(owner.cache.borrow().is_order_closed(&b));
    peer.push_fill(TRADE, "0.30", "2026-10-17T03:31:30Z");
    if schedule.is_some() {
        peer.books.lock().unwrap().fills["fills"][0]["is_taker"] = false.into();
    }
    assert!(!is_complete(&peer.recover().await));
    assert!(
        peer.drain()
            .iter()
            .all(|event| matches!(event, ExecutionEvent::Account(_)))
    );
    assert_eq!(
        peer.private.state.lock().unwrap().start,
        peer.cached_order.ts_init()
    );
    assert_eq!(
        barrier.lock().unwrap().requested(),
        vec![(peer.instrument_id, Decimal::ZERO, ts)]
    );
    assert!(!publish_close(&data, close).unwrap());

    peer.set_fill("0.50", "0.00", "0.50");
    peer.books.lock().unwrap().orders["orders"][0]["status"] = "executed".into();
    peer.push_fill("fill-a2", "0.20", "2026-10-17T03:31:35Z");
    let outcome = peer.recover().await;
    assert!(!is_complete(&outcome));
    let events = peer.drain();
    let [
        ExecutionEvent::Order(a1 @ OrderEventAny::Filled(_)),
        ExecutionEvent::Order(a2 @ OrderEventAny::Filled(_)),
        ExecutionEvent::Report(ExecutionReport::Position(flat)),
        ExecutionEvent::Account(cash),
    ] = events.as_slice()
    else {
        panic!("unexpected recovery publication {events:?}")
    };
    assert_eq!(count_trade(&events, peer.trade_id), 1);
    assert_eq!(count_trade(&events, TradeId::from("fill-a2")), 1);
    assert_eq!((flat.signed_decimal_qty, flat.ts_last), (Decimal::ZERO, ts));
    assert!(!publish_close(&data, close).unwrap());
    owner.engine.borrow_mut().process(a1);
    owner.engine.borrow_mut().process(a2);
    stage_account(&owner.cache, cash);
    peer.private
        .state
        .lock()
        .unwrap()
        .observe_cached(&owner.cache.borrow(), peer.account_id);
    open_observed_replay(&mut peer, &outcome);
    assert!(publish_close(&data, close).unwrap());
    assert!(
        matches!(closes.try_recv().unwrap(), DataEvent::Data(Data::InstrumentClose(actual)) if actual == close)
    );
    assert!(closes.try_recv().is_err());
    let filled = owner
        .cache
        .borrow()
        .order(&peer.client_id)
        .unwrap()
        .filled_qty();
    assert_eq!(filled, Quantity::from("0.50"));
    if schedule == Some("fill zero") {
        let client = client.as_ref().unwrap();
        assert!(passive_connected(client));
        let requests = peer.requests.len();
        let mut saved = std::mem::take(&mut peer.books.lock().unwrap().fills["fills"]);
        for rows in [1, 0] {
            peer.books.lock().unwrap().fills["fills"] =
                saved.as_array().unwrap()[..rows].to_vec().into();
            shortfall(run_fill_report(client, &peer, false).await);
            assert!(passive_connected(client));
            assert_eq!(peer.requests.len(), requests);
        }
        {
            let mut books = peer.books.lock().unwrap();
            books.orders["orders"] = serde_json::json!([]);
            books.fills["fills"] = saved.clone();
        }
        let err = run_fill_report(client, &peer, false).await.unwrap_err();
        assert_eq!(err.to_string(), "fill lacks order evidence");
        assert!(passive_connected(client));
        assert_eq!(peer.requests.len(), requests);
        saved[0]["yes_price_dollars"] = "0.610000".into();
        saved[0]["no_price_dollars"] = "0.390000".into();
        peer.books.lock().unwrap().fills["fills"] = saved;
        let err = run_fill_report(client, &peer, false).await.unwrap_err();
        assert_eq!(err.to_string(), "orphan fill contradicts bound execution");
    }
    peer.shutdown().await;
}

async fn collect_block5a(
    peer: &ProofPeer,
    start: UnixNanos,
    owned: &[OrderAny],
) -> Result<super::super::snapshot::RecoveryRows, crate::http::error::KalshiHttpError> {
    let registry = Arc::clone(&peer.private.state.lock().unwrap().registry);
    collect_recovery_snapshot(
        &peer.private.http,
        &peer.private.config.account_query(),
        start,
        &[],
        owned,
        &HashMap::new(),
        Some(&registry),
        &[],
    )
    .await
}

fn block5a_targets(peer: &ProofPeer, key: &str) -> usize {
    let targets = peer.http_targets.lock().unwrap();
    targets.iter().filter(|path| path.contains(key)).count()
}

fn split_block5a_fill(peer: &ProofPeer) {
    peer.set_fill("0.50", "1.50", "0.50");
    peer.push_fill(TRADE, "0.30", "2026-10-17T03:31:30Z");
    peer.push_fill("fill-b", "0.20", "2026-10-17T03:31:35Z");
}

#[tokio::test]
async fn complete_bulk_fills_need_no_targeted_reads() {
    let peer = ProofPeer::open().await;
    split_block5a_fill(&peer);
    {
        let mut books = peer.books.lock().unwrap();
        let a = books.fills["fills"][0].clone();
        let b = books.fills["fills"][1].clone();
        let page = |fill, cursor| serde_json::json!({"fills": [fill], "cursor": cursor});
        books.overrides.extend([
            ("cursor=next", 200, page(b, "")),
            ("/portfolio/fills?", 200, page(a.clone(), "next")),
            ("/historical/fills?", 200, page(a, "")),
        ]);
    }
    assert!(peer.cached_order.filled_qty().is_zero());
    let owned = std::slice::from_ref(&peer.cached_order);
    let (snapshot, groups, _) = collect_block5a(&peer, 1.into(), owned).await.unwrap();
    assert_eq!(snapshot.fills.len(), 2);
    assert_eq!(groups[VENUE_ORDER].len(), 2);
    assert_eq!(block5a_targets(&peer, "/portfolio/fills?"), 2);
    assert_eq!(block5a_targets(&peer, "/historical/fills?"), 1);
    assert_eq!(block5a_targets(&peer, "order_id="), 0);
    assert_eq!(block5a_targets(&peer, "/portfolio/orders/"), 0);
    peer.shutdown().await;
}

#[tokio::test]
async fn cached_and_bulk_execution_coverage_is_distinct() {
    for (overlap, cumulative, targeted) in [
        (true, "0.50", false),
        (false, "0.50", false),
        (true, "0.60", true),
    ] {
        let mut peer = ProofPeer::open_book("2.00", "0.30", "1.70").await;
        let _ = peer.recover().await;
        let (_, execution) = split_held(peer.drain(), peer.trade_id);
        let owner = Owner::new(&peer, &Counts::new(), true);
        owner
            .engine
            .borrow_mut()
            .process(&execution.expect("first execution"));
        let order = owner.cache.borrow().order(&peer.client_id).unwrap().clone();
        assert_eq!(order.filled_qty().as_decimal(), Decimal::new(30, 2));
        split_block5a_fill(&peer);
        {
            let mut books = peer.books.lock().unwrap();
            books.orders["orders"][0]["fill_count_fp"] = cumulative.into();
            if !overlap {
                books.fills["fills"].as_array_mut().unwrap().remove(0);
            }
        }
        let (snapshot, _, _) = collect_block5a(&peer, 1.into(), &[order]).await.unwrap();
        assert_eq!(snapshot.fills.len(), if overlap { 2 } else { 1 });
        let targeted_reads = block5a_targets(&peer, "order_id=order-a");
        assert_eq!(targeted_reads, usize::from(targeted));
        drop(owner);
        peer.shutdown().await;
    }
}

#[tokio::test]
async fn missing_parent_is_requested_once_per_pass() {
    let peer = ProofPeer::open().await;
    hide_block5a_parent(&peer);
    for pass in 1..=3 {
        if pass == 3 {
            peer.books.lock().unwrap().fills = serde_json::json!({"fills": [], "cursor": ""});
        }
        let (snapshot, _, missing) =
            collect_block5a(&peer, 1.into(), std::slice::from_ref(&peer.cached_order))
                .await
                .unwrap();
        let [gap] = missing.as_slice() else {
            panic!("{missing:?}")
        };
        assert_eq!(gap.venue_order_id.as_str(), VENUE_ORDER);
        assert_eq!(gap.ticker, Some(peer.instrument_id.symbol.inner()));
        let earliest = timestamp(&Field::Value("2026-10-17T03:31:30Z".parse().unwrap())).unwrap();
        assert_eq!(gap.earliest, (pass < 3).then_some(earliest));
        assert_eq!(snapshot.fills.len(), if pass == 3 { 0 } else { 2 });
        for path in [
            "/portfolio/orders/order-a",
            "/portfolio/orders?ticker=",
            "/historical/orders?ticker=",
        ] {
            assert_eq!(block5a_targets(&peer, path), pass, "{path}");
        }
    }
    assert!(rest_contains(&peer, TRADE));
    assert!(rest_contains(&peer, "fill-b"));
    peer.shutdown().await;
}

fn hide_block5a_parent(peer: &ProofPeer) {
    split_block5a_fill(peer);
    let mut books = peer.books.lock().unwrap();
    books.orders = serde_json::json!({"orders": [], "cursor": ""});
    books
        .overrides
        .push(("/portfolio/orders/order-a", 404, serde_json::json!({})));
}

#[tokio::test]
async fn bound_orphan_rejects_contrary_direction() {
    let mut peer = ProofPeer::open().await;
    hide_block5a_parent(&peer);
    let (_, _, consistent) =
        collect_block5a(&peer, 1.into(), std::slice::from_ref(&peer.cached_order))
            .await
            .unwrap();
    {
        let mut books = peer.books.lock().unwrap();
        let contrary = &mut books.fills["fills"][1];
        contrary["book_side"] = "ask".into();
        contrary["outcome_side"] = "no".into();
    }
    let (_, _, unbound) = collect_block5a(&peer, 1.into(), &[]).await.unwrap();
    for gaps in [consistent, unbound] {
        assert_eq!(gaps.len(), 1);
        assert_eq!(gaps[0].venue_order_id.as_str(), VENUE_ORDER);
    }
    let e = peer
        .recover_result()
        .await
        .expect_err("bound Buy cannot have a Sell orphan");
    assert!(format!("{e:#}").contains("orphan fill direction contradicts bound order"));
    assert!(!peer.private.note_pass_error(&e));
    for path in [
        "/portfolio/orders/order-a",
        "/portfolio/orders?ticker=",
        "/historical/orders?ticker=",
    ] {
        assert_eq!(block5a_targets(&peer, path), 3, "{path}");
    }
    assert!(rest_contains(&peer, TRADE) && rest_contains(&peer, "fill-b"));
    assert!(peer.drain().is_empty());
    assert!(!peer.private.ready.load(Ordering::Acquire));
    peer.shutdown().await;
}

#[tokio::test]
async fn conflicting_order_fallback_is_rejected_in_both_lookup_orders() {
    for (sibling, lookup, direct_hits) in [
        ("order-b", "/portfolio/orders/order-b", 0),
        ("order-0", "/portfolio/orders/order-0", 1),
    ] {
        let peer = ProofPeer::open().await;
        split_block5a_fill(&peer);
        {
            let mut books = peer.books.lock().unwrap();
            let empty = serde_json::json!({"orders": [], "cursor": ""});
            let mut fallback = std::mem::replace(&mut books.orders, empty);
            let mut order = fallback["orders"][0].clone();
            order["order_id"] = sibling.into();
            order["client_order_id"] = sibling.into();
            let direct = serde_json::json!({"order": order});
            order["ticker"] = "OTHER-MARKET".into();
            fallback["orders"].as_array_mut().unwrap().push(order);
            books.fills["fills"][1]["order_id"] = sibling.into();
            books.overrides.extend([
                ("/portfolio/orders/order-a", 404, serde_json::json!({})),
                (lookup, 200, direct),
                ("/portfolio/orders?ticker=", 200, fallback),
            ]);
        }
        let error = collect_block5a(&peer, 1.into(), &[]).await.unwrap_err();
        let expected = "parse error: order lookup identity mismatch";
        assert_eq!(error.to_string(), expected);
        assert_eq!(block5a_targets(&peer, lookup), direct_hits);
        peer.shutdown().await;
    }
}

#[tokio::test]
async fn targeted_fill_collection_only_reads_shortfalls() {
    let peer = ProofPeer::open().await;
    let history = "/historical/fills?ticker=";
    let mut owned = vec![peer.cached_order.clone()];
    {
        let mut books = peer.books.lock().unwrap();
        let base = books.orders["orders"][0].clone();
        let mut historical = Vec::new();
        for (id, fill_id) in [
            ("order-b", "fill-b"),
            ("order-c", "fill-c"),
            ("unrequested", "fill-u"),
        ] {
            let mut fill = books.fills["fills"][0].clone();
            fill["order_id"] = id.into();
            fill["fill_id"] = fill_id.into();
            fill["trade_id"] = fill_id.into();
            fill["created_time"] = "2026-10-17T03:30:00Z".into();
            historical.push(fill);
            if id == "unrequested" {
                continue;
            }
            let client = restore_sibling(&peer, id, id, "2.00");
            let state = peer.private.state.lock().unwrap();
            owned.push(state.orders[&client].order.clone());
            let mut source = base.clone();
            source["order_id"] = id.into();
            source["client_order_id"] = id.into();
            source["created_time"] = "2026-10-17T03:29:00Z".into();
            books.orders["orders"].as_array_mut().unwrap().push(source);
        }
        let page = serde_json::json!({"fills": historical, "cursor": ""});
        books.overrides.push((history, 200, page));
    }
    let start = T1_NANOS.into();
    let (snapshot, index, _) = collect_block5a(&peer, start, &owned).await.unwrap();
    assert_eq!(snapshot.fills.len(), 3);
    assert!(!index.contains_key("unrequested"));
    assert_eq!(block5a_targets(&peer, "order_id=order-a"), 0);
    assert_eq!(block5a_targets(&peer, "order_id=order-b"), 1);
    assert_eq!(block5a_targets(&peer, "order_id=order-c"), 1);
    assert_eq!(block5a_targets(&peer, history), 1);
    peer.shutdown().await;
}

#[tokio::test]
async fn targeted_page_failure_keeps_earliest_evidence() {
    let mut peer = ProofPeer::open().await;
    let original = grant_without_local_fill(&mut peer).await;
    let owner = Owner::new(&peer, &Counts::new(), true);
    let (sender, _registration, close, mut output) = arm_close(&peer, &owner);
    peer.set_fill("1.00", "1.00", "1.00");
    let failed = serde_json::json!({"error": "targeted page failed"});
    let first = serde_json::json!({"fills": [original], "cursor": "next"});
    peer.books.lock().unwrap().overrides.extend([
        ("cursor=next", 500, failed),
        ("order_id=order-a", 200, first),
    ]);
    let error = peer
        .private
        .recover(&mut peer.receiver, &mut peer.requests, &peer.refresh_again)
        .await
        .expect_err("the targeted continuation fails");
    assert!(format!("{error:#}").contains("500"), "{error:#}");
    assert!(!peer.private.note_pass_error(&error));
    assert!(rest_contains(&peer, TRADE));
    assert_eq!(obligation_floor(&peer), Some(T1_NANOS.into()));
    assert!(!peer.private.ready.load(Ordering::Acquire));
    assert!(
        peer.requests.len() <= 1,
        "the next-page failure requested duplicate recovery"
    );
    assert!(!super::super::settlement::publish_close(&sender, close).unwrap());
    assert!(output.try_recv().is_err());
    drop(owner);
    peer.shutdown().await;
}

#[rstest]
#[case::newer_definition(false, None)]
#[case::pending_conflict(false, Some("settlement signature changed"))]
#[case::invalidated(true, Some("settlement observation changed"))]
#[tokio::test]
async fn block8_selected_settlement_reuses_market_metadata(
    #[case] invalidate: bool,
    #[case] refusal: Option<&'static str>,
) {
    use super::super::settlement::{Registration, publish_close};

    let mut peer = ProofPeer::open_book_scoped("1.00", "1.00", "0.00", false, true, true).await;
    settle_socket(&mut peer).await;
    let settled = "2026-10-24T00:00:00Z";
    let ts = piece6_ns(settled);
    let id = peer.instrument_id;
    let definitions = Arc::clone(&peer.private.definitions);
    let mut newer = definitions.write().unwrap().remove(&id).unwrap();
    newer.ts_init = UnixNanos::max();
    let info = newer.info.as_ref().unwrap();
    let event = info.get("event").unwrap();
    let series = event["series_ticker"].as_str().unwrap();
    let expected = [
        format!("/markets/{}", id.symbol),
        format!("/events/{}", newer.event_id.unwrap()),
        format!("/series/{series}"),
    ];
    let mut determined = info.get("market").unwrap().clone();

    let (sender, output) = tokio::sync::mpsc::unbounded_channel();
    let sender = EventSender::from(sender);
    peer.private.data_sender = Some(sender.clone());
    let _registration = {
        let state = peer.private.state.lock().unwrap();
        Registration::new(sender.clone(), &state.barrier, &state.registry)
    };
    {
        let mut books = peer.books.lock().unwrap();
        books.finalized_at = Some(settled.into());
        books.orders["orders"][0]["status"] = "executed".into();
        let definitions = Arc::clone(&definitions);
        let state = Arc::clone(&peer.private.state);
        books.on_event_lookup = Some(Box::new(move || {
            if invalidate {
                state.lock().unwrap().invalidate();
            } else if refusal.is_some() {
                let expiry = InstrumentCloseType::ContractExpired;
                let close = InstrumentClose::new(id, Price::from("1.00"), expiry, ts, ts);
                assert!(!publish_close(&sender, close).unwrap());
            } else {
                definitions.write().unwrap().insert(id, newer);
            }
        }));
    }
    peer.http_targets.lock().unwrap().clear();
    let result = peer
        .private
        .prepare_pass(&mut peer.ws_events, &mut peer.requests, &peer.refresh_again)
        .await;
    assert!(output.is_empty());
    if let Some(refusal) = refusal {
        assert_eq!(result.err().unwrap().to_string(), refusal);
        assert!(!definitions.read().unwrap().contains_key(&id));
    } else {
        let prepared = result.unwrap();
        assert_eq!(prepared.settlements[0].instrument_id, id);
        assert_eq!(prepared.settlements[0].ts_event, ts);
        assert_eq!(definitions.read().unwrap()[&id].ts_init, UnixNanos::max());
        {
            let targets = peer.http_targets.lock().unwrap();
            let metadata: Vec<_> = targets
                .iter()
                .map(|target| target.split('?').next().unwrap())
                .filter(|path| {
                    ["/markets/", "/events/", "/series/"]
                        .iter()
                        .any(|prefix| path.starts_with(prefix))
                })
                .collect();
            assert_eq!(metadata, expected);
        }
        determined["status"] = "determined".into();
        determined["settlement_value_dollars"] = "0.000000".into();
        peer.books.lock().unwrap().overrides.push((
            "/markets/",
            200,
            serde_json::json!({"market": determined}),
        ));
        peer.private.invalidate();
        assert_eq!(
            peer.recover_result().await.unwrap_err().to_string(),
            "settlement market identity or shard mismatch"
        );
    }
    peer.shutdown().await;
}
