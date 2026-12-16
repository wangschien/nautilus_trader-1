// Piece 6 proofs. Each schedule is one populated collection on the production
// client: real fill and account watches, `ExecutionEngine::process`,
// `OrderManager::handle_event`, and `observe_recovery` on the same receiver.
// A reading is `RecoveryOutcome` plus the registry row plus the raw manager
// count for that same pass. One fill belongs to one order.

use std::cell::RefMut;

use nautilus_model::{
    events::{OrderCanceled, OrderFilled},
    reports::FillReport,
};

thread_local! {
    static PIECE6_CACHE_BORROW: RefCell<Option<RefMut<'static, Cache>>> = RefCell::new(None);
}

/// Hold the shared `Cache` for the rest of this decline publication.
///
/// The engine has already dropped its borrow. The priority-zero watch then
/// calls `CacheView::try_borrow` and must observe the conflict. The borrow is
/// released by [`piece6_release_cache`] on this same thread.
#[allow(unsafe_code)]
fn piece6_hold_cache(cache: &Rc<RefCell<Cache>>) {
    let borrow = cache.borrow_mut();
    // SAFETY: `borrow` is a `RefMut` of the `RefCell` inside this `Rc`. The test
    // keeps that `Rc` alive and drops the leaked guard, on this thread, before
    // the `RefCell` is dropped and before any other borrow.
    let leaked: RefMut<'static, Cache> = unsafe { std::mem::transmute(borrow) };
    PIECE6_CACHE_BORROW.with(|slot| {
        assert!(slot.borrow().is_none(), "a decline borrow is already held");
        *slot.borrow_mut() = Some(leaked);
    });
}

fn piece6_release_cache() {
    PIECE6_CACHE_BORROW.with(|slot| {
        slot.borrow_mut().take();
    });
}

struct Piece6BorrowGuard;

impl Drop for Piece6BorrowGuard {
    fn drop(&mut self) {
        piece6_release_cache();
    }
}

/// Holds the process-wide fence from arming through disarm.
///
/// A registry address does not stop another test from replacing the same slot.
struct Piece6FenceGuard {
    _common: FenceGuard,
}

impl Piece6FenceGuard {
    fn enter() -> Self {
        Self {
            _common: FenceGuard::enter(),
        }
    }
}

impl Drop for Piece6FenceGuard {
    fn drop(&mut self) {
        super::super::context::disarm_send_fence();
    }
}

fn piece6_norm(value: Decimal) -> Decimal {
    value.normalize()
}

fn piece6_ns(text: &str) -> UnixNanos {
    let timestamp: jiff::Timestamp = text.parse().expect("venue timestamp");
    nautilus_core::datetime::try_datetime_to_unix_nanos(timestamp).expect("unix nanos")
}

fn piece6_money(text: &str) -> Money {
    Money::from_decimal_exact(text.parse().expect("fee"), Currency::USD()).expect("usd fee")
}

struct Piece6Row {
    state: Option<ApplicationState>,
    attempt: Option<UUID4>,
    proof: Option<ProofSource>,
    verification: bool,
    deferred: Option<UUID4>,
    conflicted: Option<UUID4>,
    lookback: Option<UnixNanos>,
    retry: bool,
    floor: Option<UnixNanos>,
}

fn piece6_row(
    registry: &Arc<Mutex<FillRegistry>>,
    client: ClientOrderId,
    trade: TradeId,
) -> Piece6Row {
    read_piece6_row(&registry.lock().expect("fill registry"), client, trade)
}

fn read_piece6_row(registry: &FillRegistry, client: ClientOrderId, trade: TradeId) -> Piece6Row {
    Piece6Row {
        state: registry.state(client, trade),
        attempt: registry.attempt_id(client, trade),
        proof: registry.proof_of(client, trade),
        verification: registry.verification_is_due(client, trade),
        deferred: registry.deferred_rejection_of(client, trade),
        conflicted: registry.conflicted_attempt_of(client, trade),
        lookback: registry.lookback_of(client, trade),
        retry: registry.has_retry_obligation(),
        floor: registry.obligation_floor(),
    }
}

struct Piece6Cache {
    quantity: Decimal,
    filled: Decimal,
    leaves: Decimal,
    fee: Decimal,
    trades: Vec<TradeId>,
    position: Decimal,
    ts_event: Option<UnixNanos>,
    ts_init: Option<UnixNanos>,
}

fn piece6_cache(
    cache: &Rc<RefCell<Cache>>,
    client: &ClientOrderId,
    trade: TradeId,
    instrument: &InstrumentId,
) -> Piece6Cache {
    let cache = cache.borrow();
    let order = cache.order(client);
    let mut fee = Decimal::ZERO;
    let mut trades = Vec::new();
    let mut ts_event = None;
    let mut ts_init = None;
    if let Some(order) = order.as_ref() {
        if let Some(commission) = order.commissions().get(&Currency::USD()) {
            fee = commission.as_decimal();
        }
        for event in order.events() {
            if let OrderEventAny::Filled(fill) = event {
                trades.push(fill.trade_id);
                if fill.trade_id == trade {
                    ts_event = Some(fill.ts_event);
                    ts_init = Some(fill.ts_init);
                }
            }
        }
    }
    let position = cache
        .positions_open(None, Some(instrument), None, None, None)
        .into_iter()
        .map(|position| position.signed_decimal_qty())
        .fold(Decimal::ZERO, |total, qty| total + qty);
    Piece6Cache {
        quantity: order
            .as_ref()
            .map(|order| order.quantity().as_decimal())
            .unwrap_or(Decimal::ZERO),
        filled: order
            .as_ref()
            .map(|order| order.filled_qty().as_decimal())
            .unwrap_or(Decimal::ZERO),
        leaves: order
            .as_ref()
            .map(|order| order.leaves_qty().as_decimal())
            .unwrap_or(Decimal::ZERO),
        fee,
        trades,
        position,
        ts_event,
        ts_init,
    }
}

struct Piece6Delivery {
    client: ClientOrderId,
    trade: TradeId,
    event: UUID4,
}

struct Piece6Strategy {
    core: nautilus_trading::strategy::StrategyCore,
    fills: Arc<Mutex<Vec<Piece6Delivery>>>,
    /// Runs once, inside `on_order_filled`, after the manager records the fill
    /// and before the engine publishes the position event. The rollback worker
    /// is released here so the account callback can take private state.
    release_on_fill: Option<Box<dyn FnMut(&OrderFilled)>>,
}

impl std::fmt::Debug for Piece6Strategy {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("Piece6Strategy")
    }
}

impl nautilus_common::actor::DataActor for Piece6Strategy {}

nautilus_trading::nautilus_strategy!(Piece6Strategy, {
    fn on_order_filled(&mut self, event: &OrderFilled) {
        self.fills
            .lock()
            .expect("manager fills")
            .push(Piece6Delivery {
                client: event.client_order_id,
                trade: event.trade_id,
                event: event.event_id,
            });
        if let Some(mut release) = self.release_on_fill.take() {
            release(event);
        }
    }
});

struct Piece6Desk {
    clock: Rc<RefCell<VirtualClock>>,
    engine: Rc<RefCell<ExecutionEngine>>,
    cache: Rc<RefCell<Cache>>,
    portfolio: Rc<RefCell<nautilus_portfolio::Portfolio>>,
    strategy: Rc<RefCell<Piece6Strategy>>,
    strategy_handler: TypedHandler<OrderEventAny>,
    strategy_topic: String,
    instrument: TypedHandler<OrderEventAny>,
    instrument_topic: String,
    declines: TypedHandler<OrderEventAny>,
    contender: TypedHandler<OrderEventAny>,
    contend: Arc<AtomicBool>,
    manager_fills: Arc<Mutex<Vec<Piece6Delivery>>>,
    instrument_fills: Arc<Mutex<Vec<(TradeId, UUID4)>>>,
    decline_ids: Arc<Mutex<Vec<UUID4>>>,
}

impl Piece6Desk {
    fn new(peer: &ProofPeer) -> Self {
        let clock = Rc::new(RefCell::new(VirtualClock::new()));
        clock.borrow().set_time(UnixNanos::from(10_000));
        let cache = Rc::new(RefCell::new(Cache::default()));
        cache
            .borrow_mut()
            .add_instrument(
                peer.private
                    .definitions
                    .read()
                    .expect("definitions")
                    .get(&peer.instrument_id)
                    .expect("binary option")
                    .clone()
                    .into(),
            )
            .expect("instrument");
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
                UUID4::new(),
                UnixNanos::from(1),
                UnixNanos::from(2),
                Some(Currency::USD()),
            )))
            .expect("cash account");
        let engine = Rc::new(RefCell::new(ExecutionEngine::new(
            Rc::clone(&clock) as Rc<RefCell<dyn Clock>>,
            Rc::clone(&cache),
            None,
        )));
        let portfolio_config = nautilus_portfolio::config::PortfolioConfig::builder()
            .equity_curve(false)
            .bar_updates(false)
            .use_mark_prices(false)
            .build()
            .expect("portfolio config");
        let portfolio = Rc::new(RefCell::new(nautilus_portfolio::Portfolio::new(
            Rc::clone(&clock) as Rc<RefCell<dyn Clock>>,
            Rc::clone(&cache),
            Some(portfolio_config),
        )));
        let manager_fills = Arc::new(Mutex::new(Vec::new()));
        let strategy_config = nautilus_trading::strategy::StrategyConfig::builder()
            .strategy_id(peer.strategy_id)
            .manage_contingent_orders(true)
            .log_events(false)
            .log_commands(false)
            .build()
            .expect("strategy config");
        let mut strategy = Piece6Strategy {
            core: nautilus_trading::strategy::StrategyCore::new(strategy_config),
            fills: Arc::clone(&manager_fills),
            release_on_fill: None,
        };
        strategy
            .core
            .register(
                peer.private.emitter.trader_id(),
                Rc::clone(&clock) as Rc<RefCell<dyn Clock>>,
                Rc::clone(&cache),
                Rc::clone(&portfolio),
            )
            .expect("register strategy");
        {
            use nautilus_common::component::Component;
            strategy.initialize().expect("strategy initialize");
            strategy.start().expect("strategy start");
            assert!(
                strategy.is_running(),
                "manage_contingent_orders runs only while the strategy is running"
            );
        }
        let strategy = Rc::new(RefCell::new(strategy));
        let strategy_for_handler = Rc::clone(&strategy);
        let strategy_handler = TypedHandler::from(move |event: &OrderEventAny| {
            use nautilus_trading::strategy::Strategy;
            strategy_for_handler
                .borrow_mut()
                .handle_order_event(event.clone());
        });
        let instrument_fills = Arc::new(Mutex::new(Vec::new()));
        let decline_ids = Arc::new(Mutex::new(Vec::new()));
        let contend = Arc::new(AtomicBool::new(false));
        let instrument_count = Arc::clone(&instrument_fills);
        let instrument = TypedHandler::from(move |event: &OrderEventAny| {
            if let OrderEventAny::Filled(fill) = event {
                instrument_count
                    .lock()
                    .expect("instrument fills")
                    .push((fill.trade_id, fill.event_id));
            }
        });
        let decline_count = Arc::clone(&decline_ids);
        let declines = TypedHandler::from(move |event: &OrderEventAny| {
            if let OrderEventAny::Filled(fill) = event {
                decline_count.lock().expect("declines").push(fill.event_id);
            }
        });
        let contend_flag = Arc::clone(&contend);
        let contend_cache = Rc::clone(&cache);
        let contender = TypedHandler::from(move |_event: &OrderEventAny| {
            if contend_flag.load(Ordering::SeqCst) {
                piece6_hold_cache(&contend_cache);
            }
        });
        let strategy_topic = format!("events.order.{}", peer.strategy_id);
        let instrument_topic = format!("events.order_filled.{}", peer.instrument_id);
        msgbus::subscribe_order_events(
            strategy_topic.clone().into(),
            strategy_handler.clone(),
            None,
        );
        msgbus::subscribe_order_events(instrument_topic.clone().into(), instrument.clone(), None);
        msgbus::subscribe_order_events(
            "events.order_fill_declined.*".into(),
            declines.clone(),
            None,
        );
        msgbus::subscribe_order_events(
            "events.order_fill_declined.*".into(),
            contender.clone(),
            Some(10),
        );
        Self {
            clock,
            engine,
            cache,
            portfolio,
            strategy,
            strategy_handler,
            strategy_topic,
            instrument,
            instrument_topic,
            declines,
            contender,
            contend,
            manager_fills,
            instrument_fills,
            decline_ids,
        }
    }

    fn process(&self, event: &OrderEventAny) {
        self.engine.borrow_mut().process(event);
    }

    fn strategy_running(&self) -> bool {
        use nautilus_common::component::Component;
        self.strategy.borrow().is_running()
    }

    fn manager(&self, trade: TradeId) -> usize {
        self.manager_fills
            .lock()
            .expect("manager fills")
            .iter()
            .filter(|fill| fill.trade == trade)
            .count()
    }

    fn manager_total(&self) -> usize {
        self.manager_fills.lock().expect("manager fills").len()
    }

    fn positives(&self, trade: TradeId) -> usize {
        self.instrument_fills
            .lock()
            .expect("instrument fills")
            .iter()
            .filter(|(id, _)| *id == trade)
            .count()
    }

    /// Order, trade, and event id of each raw manager delivery for this trade.
    fn manager_records(&self, trade: TradeId) -> Vec<(ClientOrderId, UUID4)> {
        self.manager_fills
            .lock()
            .expect("manager fills")
            .iter()
            .filter(|fill| fill.trade == trade)
            .map(|fill| (fill.client, fill.event))
            .collect()
    }

    fn positive_ids(&self, trade: TradeId) -> Vec<UUID4> {
        self.instrument_fills
            .lock()
            .expect("instrument fills")
            .iter()
            .filter(|(id, _)| *id == trade)
            .map(|(_, event)| *event)
            .collect()
    }

    fn decline_count(&self) -> usize {
        self.decline_ids.lock().expect("declines").len()
    }
}

impl Drop for Piece6Desk {
    fn drop(&mut self) {
        piece6_release_cache();
        msgbus::unsubscribe_order_events(
            self.strategy_topic.as_str().into(),
            &self.strategy_handler,
        );
        msgbus::unsubscribe_order_events(self.instrument_topic.as_str().into(), &self.instrument);
        msgbus::unsubscribe_order_events("events.order_fill_declined.*".into(), &self.declines);
        msgbus::unsubscribe_order_events("events.order_fill_declined.*".into(), &self.contender);
    }
}

/// Forwards engine routing to the real Kalshi client and keeps the watches releasable.
///
/// `register_client` consumes the boxed client. The shared `Rc` is the same client
/// the watches and `generate_fill_reports` use. `start` and `stop` on the route are
/// no-ops so dropping the engine does not retire the shared session.
struct Piece6Route {
    client: Rc<RefCell<super::super::KalshiExecutionClient>>,
}

#[async_trait::async_trait(?Send)]
impl nautilus_common::clients::ExecutionClient for Piece6Route {
    fn is_connected(&self) -> bool {
        use nautilus_common::clients::ExecutionClient;
        ExecutionClient::is_connected(&*self.client.borrow())
    }

    fn client_id(&self) -> nautilus_model::identifiers::ClientId {
        use nautilus_common::clients::ExecutionClient;
        ExecutionClient::client_id(&*self.client.borrow())
    }

    fn account_id(&self) -> AccountId {
        use nautilus_common::clients::ExecutionClient;
        ExecutionClient::account_id(&*self.client.borrow())
    }

    fn venue(&self) -> nautilus_model::identifiers::Venue {
        use nautilus_common::clients::ExecutionClient;
        ExecutionClient::venue(&*self.client.borrow())
    }

    fn oms_type(&self) -> nautilus_model::enums::OmsType {
        use nautilus_common::clients::ExecutionClient;
        ExecutionClient::oms_type(&*self.client.borrow())
    }

    fn get_account(&self) -> Option<AccountAny> {
        use nautilus_common::clients::ExecutionClient;
        ExecutionClient::get_account(&*self.client.borrow())
    }

    fn generate_account_state(
        &self,
        balances: Vec<AccountBalance>,
        margins: Vec<nautilus_model::types::MarginBalance>,
        reported: bool,
        ts_event: UnixNanos,
        info: Option<nautilus_core::Params>,
    ) -> anyhow::Result<()> {
        use nautilus_common::clients::ExecutionClient;
        ExecutionClient::generate_account_state(
            &*self.client.borrow(),
            balances,
            margins,
            reported,
            ts_event,
            info,
        )
    }

    fn start(&mut self) -> anyhow::Result<()> {
        Ok(())
    }

    fn stop(&mut self) -> anyhow::Result<()> {
        Ok(())
    }
}

struct Piece6Watches {
    client: Rc<RefCell<super::super::KalshiExecutionClient>>,
}

impl Piece6Watches {
    fn new(peer: &ProofPeer, cache: Rc<RefCell<Cache>>) -> Self {
        Self {
            client: Rc::new(RefCell::new(admission_client(peer, cache))),
        }
    }

    fn attach_ready(&self, registry: &Mutex<FillRegistry>) {
        registry
            .lock()
            .unwrap()
            .attach_ready(Arc::clone(&self.client.borrow().ready));
    }

    fn register_on(&self, engine: &Rc<RefCell<ExecutionEngine>>) {
        use nautilus_common::clients::ExecutionClient;
        let id = self.client_id();
        let venue = self.venue();
        engine
            .borrow_mut()
            .register_client(Box::new(Piece6Route {
                client: Rc::clone(&self.client),
            }))
            .expect("register the real Kalshi client");
        engine
            .borrow_mut()
            .register_venue_routing(id, venue)
            .expect("route the venue to the Kalshi client");
        let engine = engine.borrow();
        let routed = engine.get_client(&id).expect("engine routes this client");
        assert_eq!(ExecutionClient::client_id(routed), id);
        assert_eq!(ExecutionClient::account_id(routed), self.account_id());
        assert_eq!(ExecutionClient::venue(routed), venue);
    }

    fn client_id(&self) -> nautilus_model::identifiers::ClientId {
        use nautilus_common::clients::ExecutionClient;
        ExecutionClient::client_id(&*self.client.borrow())
    }

    fn account_id(&self) -> AccountId {
        use nautilus_common::clients::ExecutionClient;
        ExecutionClient::account_id(&*self.client.borrow())
    }

    fn venue(&self) -> nautilus_model::identifiers::Venue {
        use nautilus_common::clients::ExecutionClient;
        ExecutionClient::venue(&*self.client.borrow())
    }

    fn install_fill_watch(&self) {
        self.client.borrow_mut().install_fill_watch();
    }

    fn install_account_watch(&self) {
        self.client.borrow_mut().install_account_watch();
    }

    fn observe_settlement(&self) {
        self.client.borrow().observe_settlement();
    }

    fn start_settlement_timer(&self) {
        self.client.borrow_mut().start_settlement_timer();
    }

    fn cancel_settlement_timer(&self) {
        if let Some(timer) = self.client.borrow_mut().settlement_timer.as_mut() {
            timer.cancel();
        }
    }

    fn restore_cache(&self) -> anyhow::Result<()> {
        self.client.borrow().restore_cache()
    }

    /// Real `query_order` with no pending mutation. Restore changes the session.
    fn query_order(&self, client_order_id: ClientOrderId) -> anyhow::Result<()> {
        use nautilus_common::clients::ExecutionClient;
        let order = self
            .client
            .borrow()
            .core
            .get_order(&client_order_id)
            .expect("queried order");
        let command = nautilus_common::messages::execution::QueryOrder::new(
            order.trader_id(),
            Some(self.client_id()),
            order.strategy_id(),
            order.instrument_id(),
            client_order_id,
            order.venue_order_id(),
            UUID4::new(),
            UnixNanos::from(10_000),
            None,
            None,
        );
        ExecutionClient::query_order(&*self.client.borrow(), command)
    }
}

impl Drop for Piece6Watches {
    fn drop(&mut self) {
        self.client.borrow_mut().release_fill_watch();
        self.client.borrow_mut().release_account_watch();
        if let Some(timer) = self.client.borrow_mut().settlement_timer.as_mut() {
            timer.cancel();
        }
    }
}

fn piece6_accept_through_engine(
    desk: &Piece6Desk,
    client_id: nautilus_model::identifiers::ClientId,
    peer: &ProofPeer,
    qty: &str,
    post_only: bool,
) {
    let mut order = OrderTestBuilder::new(OrderType::Limit)
        .trader_id(peer.private.emitter.trader_id())
        .strategy_id(peer.strategy_id)
        .instrument_id(peer.instrument_id)
        .client_order_id(peer.client_id)
        .side(OrderSide::Buy)
        .quantity(Quantity::from(qty))
        .price(Price::from("0.600000"))
        .post_only(post_only)
        .build();
    desk.cache
        .borrow_mut()
        .add_order(order.clone(), None, Some(client_id), false)
        .expect("register initialized order");
    let submitted = OrderEventAny::Submitted(OrderSubmitted::new(
        order.trader_id(),
        order.strategy_id(),
        peer.instrument_id,
        peer.client_id,
        peer.account_id,
        UUID4::new(),
        UnixNanos::from(1),
        UnixNanos::from(1),
    ));
    desk.process(&submitted);
    order.apply(submitted).expect("local submitted mirror");
    let accepted = OrderEventAny::Accepted(OrderAccepted::new(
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
    ));
    desk.process(&accepted);
    let cached = desk
        .cache
        .borrow()
        .order(&peer.client_id)
        .expect("accepted order")
        .clone();
    assert_eq!(
        cached.venue_order_id().map(|id| id.to_string()),
        Some(VENUE_ORDER.to_string())
    );
    assert!(cached.is_open(), "setup leaves A open in Cache");
}

/// Register a second unfilled order on the same routed client before any restore.
fn piece6_accept_sibling(
    desk: &Piece6Desk,
    route: &Piece6Watches,
    peer: &ProofPeer,
    client: &str,
    venue: &str,
    qty: &str,
) {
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
    desk.cache
        .borrow_mut()
        .add_order(order.clone(), None, Some(route.client_id()), false)
        .expect("register sibling");
    let submitted = OrderEventAny::Submitted(OrderSubmitted::new(
        order.trader_id(),
        order.strategy_id(),
        peer.instrument_id,
        client_id,
        peer.account_id,
        UUID4::new(),
        UnixNanos::from(1),
        UnixNanos::from(1),
    ));
    desk.process(&submitted);
    order.apply(submitted).expect("sibling submitted");
    let accepted = OrderEventAny::Accepted(OrderAccepted::new(
        order.trader_id(),
        order.strategy_id(),
        peer.instrument_id,
        client_id,
        venue.into(),
        peer.account_id,
        UUID4::new(),
        UnixNanos::from(2),
        UnixNanos::from(2),
        false,
    ));
    desk.process(&accepted);
}

fn piece6_set_book(
    peer: &ProofPeer,
    initial: &str,
    fill_count: &str,
    remaining: &str,
    position: &str,
) {
    let mut books = peer.books.lock().expect("books");
    books.orders["orders"][0]["initial_count_fp"] = initial.into();
    books.orders["orders"][0]["fill_count_fp"] = fill_count.into();
    books.orders["orders"][0]["remaining_count_fp"] = remaining.into();
    books.positions["market_positions"][0]["position_fp"] = position.into();
}

fn piece6_set_fee(peer: &ProofPeer, trade: &str, fee: &str) {
    let mut books = peer.books.lock().expect("books");
    let fills = books.fills["fills"].as_array_mut().expect("fills");
    let row = fills
        .iter_mut()
        .find(|row| row["trade_id"] == trade)
        .expect("fill row");
    row["fee_cost"] = fee.into();
}

fn piece6_take(peer: &mut ProofPeer) -> Vec<nautilus_common::messages::ExecutionEvent> {
    let mut events = Vec::new();
    while let Ok(event) = peer.emitted.try_recv() {
        events.push(event);
    }
    events
}

fn piece6_assert_report_cash(peer: &mut ProofPeer, working: Decimal, unsettled: Decimal) {
    use nautilus_common::messages::ExecutionEvent;

    let events = piece6_take(peer);
    let [ExecutionEvent::Account(account)] = events.as_slice() else {
        panic!("expected one local Cash publication from the admitted report: {events:?}");
    };
    assert_eq!(account.account_id, peer.account_id);
    assert!(!account.is_reported);
    assert_eq!(account.ts_event, UnixNanos::from(BALANCE_VENUE_NANOS));
    let info = account.info.as_ref().unwrap();
    let parse = |key| {
        info.get(key)
            .unwrap()
            .as_str()
            .unwrap()
            .parse::<Decimal>()
            .unwrap()
    };
    assert_eq!(parse("kalshi_working_reservations"), working);
    assert_eq!(parse("kalshi_unsettled_reservations"), unsettled);
    assert_eq!(account.balances[0].locked.as_decimal(), working + unsettled);
    assert_eq!(
        account.balances[0].free.as_decimal(),
        Decimal::from(100) - working - unsettled
    );
}

struct Piece6Emitted {
    updates: Vec<OrderEventAny>,
    fills: Vec<OrderEventAny>,
    cancels: Vec<OrderEventAny>,
    account: Option<AccountState>,
}

fn piece6_split(events: Vec<nautilus_common::messages::ExecutionEvent>) -> Piece6Emitted {
    let mut updates = Vec::new();
    let mut fills = Vec::new();
    let mut cancels = Vec::new();
    let mut account = None;
    for event in events {
        match event {
            nautilus_common::messages::ExecutionEvent::Account(state) => account = Some(state),
            nautilus_common::messages::ExecutionEvent::Order(order) => match order {
                OrderEventAny::Updated(_) => updates.push(order),
                OrderEventAny::Filled(_) => fills.push(order),
                OrderEventAny::Canceled(_) => cancels.push(order),
                _ => {}
            },
            _ => {}
        }
    }
    Piece6Emitted {
        updates,
        fills,
        cancels,
        account,
    }
}

fn piece6_fill_id(event: &OrderEventAny) -> UUID4 {
    let OrderEventAny::Filled(fill) = event else {
        panic!("expected OrderFilled");
    };
    fill.event_id
}

fn piece6_trade(event: &OrderEventAny) -> TradeId {
    let OrderEventAny::Filled(fill) = event else {
        panic!("expected OrderFilled");
    };
    fill.trade_id
}

fn piece6_registry(peer: &ProofPeer) -> Arc<Mutex<FillRegistry>> {
    Arc::clone(&peer.private.state.lock().expect("private state").registry)
}

fn piece6_ready(peer: &ProofPeer) -> Arc<AtomicBool> {
    Arc::clone(&peer.private.ready)
}

struct Piece6Pass {
    outcome: RecoveryOutcome,
    session: String,
    epoch: Option<(u64, u64)>,
    window: UnixNanos,
    targets: usize,
}

fn piece6_pass(peer: &ProofPeer, outcome: RecoveryOutcome) -> Piece6Pass {
    let state = peer.private.state.lock().expect("private state");
    Piece6Pass {
        outcome,
        session: state.session.clone(),
        epoch: state.epoch,
        window: state.start,
        targets: peer.http_targets.lock().expect("targets").len(),
    }
}

fn piece6_same_pass(peer: &ProofPeer, pass: &Piece6Pass) {
    let state = peer.private.state.lock().expect("private state");
    assert_eq!(state.session, pass.session, "session");
    assert_eq!(state.epoch, pass.epoch, "transport epoch");
}

fn piece6_spawn_recover(
    peer: ProofPeer,
) -> std::thread::JoinHandle<(ProofPeer, RecoveryOutcome)> {
    piece6_spawn_collection(peer, None)
}

fn piece6_spawn_collection(
    mut peer: ProofPeer,
    targets: Option<Vec<InstrumentId>>,
) -> std::thread::JoinHandle<(ProofPeer, RecoveryOutcome)> {
    let handle = tokio::runtime::Handle::current();
    std::thread::spawn(move || {
        let outcome = handle
            .block_on(recover_socket_for(&mut peer, targets))
            .expect("populated pass");
        (peer, outcome)
    })
}

fn piece6_connected(client: &Piece6Watches) -> bool {
    use nautilus_common::clients::ExecutionClient;
    ExecutionClient::is_connected(&*client.client.borrow())
}

/// Install a nonzero generation, its release, and the registry's real command wake.
fn piece6_arm(peer: &mut ProofPeer) {
    install_worker_wake(peer);
    arm_worker(peer, true);
}

/// Register the order and install both production watches. Restore stays with the caller.
fn piece6_route(peer: &ProofPeer, qty: &str) -> (Piece6Desk, Piece6Watches) {
    let desk = Piece6Desk::new(peer);
    let client = Piece6Watches::new(peer, Rc::clone(&desk.cache));
    client.register_on(&desk.engine);
    piece6_accept_through_engine(&desk, client.client_id(), peer, qty, false);
    client.install_fill_watch();
    client.install_account_watch();
    assert!(
        desk.strategy_running(),
        "the strategy manager stays running"
    );
    (desk, client)
}

/// Register the order, restore private ownership, and install both production watches.
fn piece6_bind(peer: &ProofPeer, qty: &str) -> (Piece6Desk, Piece6Watches) {
    let (desk, client) = piece6_route(peer, qty);
    client
        .restore_cache()
        .expect("restore private ownership from cache history");
    (desk, client)
}

/// Finish queued Applications, then put Refresh back in its original order.
///
/// A Cash reading must not drop an independently due recovery request.
fn piece6_drain(peer: &mut ProofPeer) -> (Vec<RecoveryOutcome>, usize) {
    let mut incidental = Vec::new();
    let mut refreshes = Vec::new();
    loop {
        match peer.requests.try_recv() {
            Ok(PrivateStreamCommand::Application | PrivateStreamCommand::AccountObserved) => {
                incidental.push(finish_socket(peer));
            }
            Ok(PrivateStreamCommand::Refresh) => refreshes.push(PrivateStreamCommand::Refresh),
            Err(_) => break,
        }
    }
    let count = refreshes.len();
    for command in refreshes {
        peer.command_sender.send(command).expect("requeue Refresh");
    }
    (incidental, count)
}

/// Consume the Refresh that starts the next recovery and service any Application in its burst.
async fn piece6_consume_refresh(peer: &mut ProofPeer) {
    assert_eq!(PrivateStreamCommand::next_refresh(&mut peer.requests).await, Some(true));
    assert!(!is_complete(&peer.private.observe_recovery(&mut peer.ws_events)));
}

/// `OrderUpdated` republishes Cash while the account watch is installed.
///
/// The driver consumes that one Application. It is not the pass's due Cash decision.
fn piece6_service_event(
    peer: &mut ProofPeer,
    desk: &Piece6Desk,
    event: &OrderEventAny,
) -> Vec<RecoveryOutcome> {
    let (_prior, _refresh) = piece6_drain(peer);
    let requeue = peer.command_sender.clone();
    let private = &peer.private;
    let requests = &mut peer.requests;
    let events = &mut peer.ws_events;
    std::thread::scope(|scope| {
        let worker = scope.spawn(|| drive_wakes(private, requests, events, &requeue, 1));
        desk.process(event);
        worker.join().expect("order update driver")
    })
}

fn piece6_open_cash(
    peer: &mut ProofPeer,
    portfolio: &Rc<RefCell<nautilus_portfolio::Portfolio>>,
    account: &AccountState,
    targets: usize,
) -> RecoveryOutcome {
    let (incidental, _preserved_refresh) = piece6_drain(peer);
    for finish in &incidental {
        assert!(
            !is_complete(&finish),
            "an incidental wake is not this pass's Cash decision: {finish:?}"
        );
    }
    let session = peer
        .private
        .state
        .lock()
        .expect("private state")
        .session
        .clone();
    let requeue = peer.command_sender.clone();
    let private = &peer.private;
    let requests = &mut peer.requests;
    let events = &mut peer.ws_events;
    let decision = std::thread::scope(|scope| {
        let worker = scope.spawn(|| drive_wakes(private, requests, events, &requeue, 1));
        portfolio.borrow_mut().update_account(account);
        worker.join().expect("account driver")
    });
    let finish = decision.into_iter().next().expect("one cash decision");
    assert_eq!(
        peer.http_targets.lock().expect("targets").len(),
        targets,
        "the account wake does not start another collection"
    );
    let mark = peer
        .private
        .state
        .lock()
        .expect("private state")
        .cleared_cash_mark();
    assert_eq!(
        mark,
        Some((account.event_id, account.ts_event, session)),
        "the due mark cleared for this account, session, event id and venue time"
    );

    finish
}

fn piece6_hydrated(peer: &ProofPeer) -> Vec<ClientOrderId> {
    peer.private
        .state
        .lock()
        .expect("private state")
        .registry
        .lock()
        .expect("fill registry")
        .hydrated_clients()
        .to_vec()
}

fn piece6_dispatch(peer: &ProofPeer) -> (Vec<ClientOrderId>, usize) {
    let state = peer.private.state.lock().expect("private state");
    (
        state.last_mapped_clients().to_vec(),
        state.last_retry_offers(),
    )
}

/// Actual locked cash. `snap.holds` is the leaves formula, not this reservation.
fn piece6_locked(peer: &ProofPeer) -> Decimal {
    peer.private
        .state
        .lock()
        .expect("private state")
        .ledger
        .balance()
        .expect("ledger")
        .locked
        .as_decimal()
}

type Piece6Tuple = (Decimal, Decimal, Decimal, Decimal);

fn piece6_expect_tuple(got: Piece6Tuple, expect: Piece6Tuple, label: &str) {
    assert!(
        piece6_norm(got.0) == piece6_norm(expect.0),
        "{label} filled {}",
        got.0
    );
    assert!(
        piece6_norm(got.1) == piece6_norm(expect.1),
        "{label} leaves {}",
        got.1
    );
    assert!(
        piece6_norm(got.2) == piece6_norm(expect.2),
        "{label} net {}",
        got.2
    );
    assert!(
        piece6_norm(got.3) == piece6_norm(expect.3),
        "{label} locked {}",
        got.3
    );
}

fn piece6_installed(peer: &ProofPeer) -> Piece6Tuple {
    let (filled, leaves, net) = piece6_private(peer);
    let locked = piece6_locked(peer);
    (filled, leaves, net, locked)
}

fn piece6_size3_removed() -> Piece6Tuple {
    (
        Decimal::ZERO,
        Decimal::from(3),
        Decimal::ZERO,
        Decimal::new(30_001, 4),
    )
}

fn piece6_size3_installed() -> Piece6Tuple {
    (
        Decimal::from(2),
        Decimal::ONE,
        Decimal::from(2),
        Decimal::new(18_001, 4),
    )
}

/// Private filled quantity, leaves, and signed net after the worker returned.
fn piece6_private(peer: &ProofPeer) -> (Decimal, Decimal, Decimal) {
    let state = peer.private.state.lock().expect("private state");
    let order = &state.orders.get(&peer.client_id).expect("private A").order;
    let net = state
        .positions
        .get(&peer.instrument_id)
        .copied()
        .unwrap_or(Decimal::ZERO);
    (
        order.filled_qty().as_decimal(),
        order.leaves_qty().as_decimal(),
        net,
    )
}

fn piece6_filled_count(events: &[nautilus_common::messages::ExecutionEvent]) -> usize {
    events
        .iter()
        .filter(|event| {
            matches!(
                event,
                nautilus_common::messages::ExecutionEvent::Order(OrderEventAny::Filled(_))
            )
        })
        .count()
}

/// An unarmed balance has no due mark. The wake is still the real Application.
fn piece6_absent_wake(
    peer: &mut ProofPeer,
    portfolio: &Rc<RefCell<nautilus_portfolio::Portfolio>>,
    account: &AccountState,
) -> RecoveryOutcome {
    let requeue = peer.command_sender.clone();
    let private = &peer.private;
    let requests = &mut peer.requests;
    let events = &mut peer.ws_events;
    let decision = std::thread::scope(|scope| {
        let worker = scope.spawn(|| drive_wakes(private, requests, events, &requeue, 1));
        portfolio.borrow_mut().update_account(account);
        worker.join().expect("unarmed account driver")
    });
    decision.into_iter().next().expect("one unarmed wake")
}

/// Check that the worker can recover the disputed child without unrelated work.
fn piece6_require_recovery(peer: &ProofPeer) -> Option<Vec<InstrumentId>> {
    assert!(peer.private.reevaluate(), "venue evidence is still due");
    let targets = peer.private.recovery_scope();
    assert_eq!(targets, Some(vec![peer.instrument_id]));
    assert!(!peer.private.ready.load(Ordering::Acquire));
    targets
}

fn piece6_recovery_targets(peer: &mut ProofPeer) -> Option<Vec<InstrumentId>> {
    use futures_util::FutureExt;
    let refresh = PrivateStreamCommand::next_refresh(&mut peer.requests).now_or_never();
    let targets = piece6_require_recovery(peer);
    if refresh == Some(Some(true)) { None } else { targets }
}

fn piece6_clear_fills(peer: &ProofPeer) {
    let mut books = peer.books.lock().expect("books");
    books.fills["fills"] = serde_json::json!([]);
}

fn piece6_iso(nanos: UnixNanos) -> String {
    jiff::Timestamp::from_nanosecond(i128::from(nanos.as_u64()))
        .expect("venue timestamp")
        .to_string()
}

fn piece6_set_times(peer: &ProofPeer, updated: &str) {
    let mut books = peer.books.lock().expect("books");
    books.orders["orders"][0]["last_update_time"] = updated.into();
    books.positions["market_positions"][0]["last_updated_ts"] = updated.into();
}

fn piece6_example_book(peer: &ProofPeer) {
    peer.push_fill(TRADE, "2.00", "2026-10-17T03:31:30Z");
    piece6_set_fee(peer, TRADE, "0.0001");
    piece6_set_book(peer, "3.00", "2.00", "1.00", "2.00");
}

fn piece6_assert_example_cache(cache: &Piece6Cache) {
    assert!(
        piece6_norm(cache.filled) == piece6_norm(Decimal::from(2)),
        "filled {}",
        cache.filled
    );
    assert!(
        piece6_norm(cache.leaves) == piece6_norm(Decimal::ONE),
        "leaves {}",
        cache.leaves
    );
    assert!(
        piece6_norm(cache.quantity) == piece6_norm(Decimal::from(3)),
        "qty {}",
        cache.quantity
    );
    assert!(
        piece6_norm(cache.position) == piece6_norm(Decimal::from(2)),
        "net {}",
        cache.position
    );
    assert!(
        piece6_norm(cache.fee) == piece6_norm(piece6_money("0.0001").as_decimal()),
        "fee {}",
        cache.fee
    );
    assert_eq!(
        cache
            .trades
            .iter()
            .filter(|id| **id == TradeId::from(TRADE))
            .count(),
        1
    );
}

/// A. The venue size is still 1 in Cache when T is declined. Q copies T for
/// removal. The owner applies `OrderUpdated` and the same T before that copy
/// is installed. `ExecutionEngine::process`, `events.order_filled.*`,
/// The original canonical execution can win while its retry collection is parked.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn piece6_positive_during_rollback_keeps_t_and_opens() {
    for before_planning in [true, false] {
        let held = piece6_overfill_declined().await;
        held.desk.process(&held.update);
        let (mut peer, outcome) = if before_planning {
            held.desk.process(&held.fill);
            let mut peer = held.peer;
            let outcome = recover_socket(&mut peer).await;
            (peer, outcome)
        } else {
            let (prepared, release) = piece6_arm_prepare_gap(&held.peer);
            let worker = piece6_spawn_recover(held.peer);
            prepared.recv_timeout(Duration::from_secs(15)).unwrap();
            held.desk.process(&held.fill);
            release.send(()).unwrap();
            worker.join().unwrap()
        };
        assert!(!is_complete(&outcome));
        let output = piece6_split(piece6_take(&mut peer));
        assert!(output.fills.is_empty());
        assert_eq!(held.desk.manager(peer.trade_id), 1);
        assert_eq!(held.desk.positive_ids(peer.trade_id), [held.e1]);
        assert_eq!(held.desk.decline_count(), 1);
        piece6_assert_example_cache(&piece6_cache(
            &held.desk.cache,
            &peer.client_id,
            peer.trade_id,
            &peer.instrument_id,
        ));
        assert_eq!(piece6_locked(&peer), Decimal::new(18001, 4));
        let reads = peer.http_targets.lock().unwrap().len();
        let finish = piece6_open_cash(
            &mut peer,
            &held.desk.portfolio,
            &output.account.unwrap(),
            reads,
        );
        assert!(is_complete(&finish));
        assert!(piece6_connected(&held.client));
        assert_eq!(piece6_dispatch(&peer).1, usize::from(!before_planning));
        if before_planning {
            let fault = held.registry.lock().unwrap().hard_trade_fault().unwrap();
            assert_eq!(fault.event, held.e1);
            piece6_refuses_submission_after_recovery(&peer, &held.desk, &held.client).await;
        }
        peer.shutdown().await;
    }
}

async fn piece6_refuses_submission_after_recovery(
    peer: &ProofPeer,
    desk: &Piece6Desk,
    client: &Piece6Watches,
) {
    use nautilus_common::{clients::ExecutionClient, messages::execution::SubmitOrder};

    let writes_before = http_len(peer);
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    client.client.borrow_mut().emitter.set_sender(tx);
    let trader = peer.private.emitter.trader_id();
    let execution = ExecutionClient::client_id(&*client.client.borrow());
    let id = ClientOrderId::from("faultgate-after-repair");
    let order = OrderTestBuilder::new(OrderType::Limit)
        .trader_id(trader)
        .strategy_id(StrategyId::from("FAULT-READY"))
        .instrument_id(peer.instrument_id)
        .client_order_id(id)
        .side(OrderSide::Buy)
        .quantity(Quantity::from("1.00"))
        .price(Price::from("0.600000"))
        .time_in_force(nautilus_model::enums::TimeInForce::Gtc)
        .build();
    desk.cache
        .borrow_mut()
        .add_order(order.clone(), None, Some(execution), false)
        .unwrap();
    ExecutionClient::submit_order(
        &*client.client.borrow(),
        SubmitOrder::from_order(
            &order,
            trader,
            Some(execution),
            None,
            UUID4::new(),
            UnixNanos::from(9),
        ),
    )
    .unwrap();
    let reason = tokio::time::timeout(Duration::from_secs(5), async {
        while let Some(event) = rx.recv().await {
            if let nautilus_common::messages::ExecutionEvent::Order(order) = event
                && let Some(reason) = faultgate_reason(&order)
            {
                return reason.to_owned();
            }
        }
        panic!("submission result channel closed");
    })
    .await
    .expect("submission refusal");
    assert!(
        reason.contains("Kalshi submission is blocked by a hard trade fault"),
        "{reason}"
    );
    assert_eq!(piece6_hold_of(peer, id), None);
    assert_eq!(http_len(peer), writes_before);
    assert!(peer.private.ready.load(Ordering::Acquire));
    assert!(piece6_connected(client));
}

/// A canonical publication before retry planning preserves the first decline and the Cash charge.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn piece6_rollback_wins_then_positive_projects_once() {
    let mut peer = ProofPeer::open_book("2.00", "0.00", "2.00").await;
    piece6_clear_fills(&peer);
    settle_socket(&mut peer).await;
    let partial = TradeId::from("fill-s");
    peer.push_fill(partial.as_str(), "1.00", "2026-10-17T03:31:20Z");
    piece6_set_fee(&peer, partial.as_str(), "0.0002");
    piece6_set_book(&peer, "2.00", "1.00", "1.00", "1.00");
    let (desk, client) = piece6_bind(&peer, "2.00");
    piece6_arm(&mut peer);
    let first = recover_socket(&mut peer).await;
    let output = piece6_split(piece6_take(&mut peer));
    assert!(!is_complete(&first));
    assert_eq!(output.fills.len(), 1);
    assert_eq!(piece6_trade(&output.fills[0]), partial);
    desk.process(&output.fills[0]);
    let reads = peer.http_targets.lock().unwrap().len();
    let finish = piece6_open_cash(&mut peer, &desk.portfolio, &output.account.unwrap(), reads);
    assert!(is_complete(&finish));
    assert_eq!(desk.manager(partial), 1);

    let window = peer.private.state.lock().unwrap().start;
    let updated_at = get_atomic_clock_realtime().get_time_ns();
    let trade_at = UnixNanos::from(updated_at.as_u64() - 1);
    assert!(trade_at >= window);
    peer.push_fill(TRADE, "2.00", &piece6_iso(trade_at));
    piece6_set_fee(&peer, TRADE, "0.0001");
    piece6_set_book(&peer, "4.00", "3.00", "1.00", "3.00");
    piece6_set_times(&peer, &piece6_iso(updated_at));
    assert!(!is_complete(&recover_socket(&mut peer).await));
    let output = piece6_split(piece6_take(&mut peer));
    assert_eq!(output.fills.len(), 1);
    assert_eq!(output.updates.len(), 1);
    let held = &output.fills[0];
    let attempt = piece6_fill_id(held);
    let reads = peer.http_targets.lock().unwrap().len();
    let first_cash = output.account.unwrap();
    let finish = piece6_open_cash(&mut peer, &desk.portfolio, &first_cash, reads);
    assert!(!is_complete(&finish));
    desk.process(held);
    assert_eq!(desk.decline_count(), 1);
    assert_eq!(desk.manager(peer.trade_id), 0);
    assert_eq!(
        piece6_private(&peer),
        (Decimal::ONE, Decimal::from(3), Decimal::ONE)
    );
    desk.process(&output.updates[0]);

    let registry = piece6_registry(&peer);
    let _fence = Piece6FenceGuard::enter();
    super::super::context::arm_owner_first(&registry);
    let worker = piece6_spawn_recover(peer);
    piece6_wait_for_fence(&worker).await;
    desk.process(held);
    super::super::context::release_send_fence();
    let (mut peer, outcome) = worker.join().unwrap();
    assert!(!is_complete(&outcome));
    let output = piece6_split(piece6_take(&mut peer));
    assert!(output.fills.is_empty(), "the original receipt won");
    let cash = output.account.unwrap();
    assert_ne!(cash.event_id, first_cash.event_id);
    assert_eq!(cash.ts_event, first_cash.ts_event);
    let reads = peer.http_targets.lock().unwrap().len();
    let finish = piece6_open_cash(&mut peer, &desk.portfolio, &cash, reads);
    assert!(is_complete(&finish));
    assert!(piece6_connected(&client));
    let end = piece6_cache(
        &desk.cache,
        &peer.client_id,
        peer.trade_id,
        &peer.instrument_id,
    );
    assert_eq!(end.trades, [partial, peer.trade_id]);
    assert_eq!(
        (end.filled, end.leaves, end.position),
        (Decimal::from(3), Decimal::ONE, Decimal::from(3))
    );
    assert_eq!(end.fee, Decimal::new(3, 4));
    assert_eq!(desk.manager(partial), 1);
    assert_eq!(desk.manager(peer.trade_id), 1);
    assert_eq!(desk.positive_ids(peer.trade_id), [attempt]);
    assert_eq!(
        registry.lock().unwrap().hard_trade_fault().unwrap().event,
        attempt
    );
    assert_eq!(piece6_client_hold(&peer), Some(Decimal::new(6, 1)));
    assert_eq!(piece6_locked(&peer), Decimal::new(24_003, 4));
    peer.shutdown().await;
}

/// A. One queued retry is the second emission. A later duplicate decline cannot
/// undo Accepted or add a manager fill. `ExecutionEngine::process`.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn piece6_queued_retry_survives_its_duplicate_decline() {
    let mut peer = ProofPeer::open_book("1.00", "0.00", "1.00").await;
    settle_socket(&mut peer).await;
    piece6_example_book(&peer);
    let (desk, client) = piece6_bind(&peer, "1.00");
    piece6_arm(&mut peer);
    let registry = piece6_registry(&peer);

    let closed = recover_socket(&mut peer).await;
    let emitted = piece6_split(piece6_take(&mut peer));
    let pass_p = piece6_pass(&peer, closed);
    assert!(!is_complete(&pass_p.outcome));
    assert_eq!(emitted.fills.len(), 1);
    let held_update = emitted.updates[0].clone();
    let declined_fill = emitted.fills[0].clone();
    let e1 = piece6_fill_id(&declined_fill);
    let pending = piece6_row(&registry, peer.client_id, peer.trade_id);
    assert_eq!(pending.state, Some(ApplicationState::Pending));
    assert_eq!(pending.attempt, Some(e1));

    let balance_p = emitted.account.clone().expect("P's held balance");
    assert_eq!(balance_p.account_id, peer.account_id);
    let session_p = pass_p.session.clone();
    let cash_p = piece6_open_cash(&mut peer, &desk.portfolio, &balance_p, pass_p.targets);
    assert!(
        !is_complete(&cash_p),
        "P stays Closed while E1 is held: {cash_p:?}"
    );
    desk.process(&declined_fill);
    assert_eq!(
        piece6_row(&registry, peer.client_id, peer.trade_id).state,
        Some(ApplicationState::Declined)
    );
    assert_eq!(desk.manager(peer.trade_id), 0);
    assert_eq!(desk.decline_count(), 1);
    let scope = piece6_recovery_targets(&mut peer);
    assert!(
        piece6_split(piece6_take(&mut peer)).fills.is_empty(),
        "the emitter is empty before Q"
    );

    let outcome_q = recover_socket_for(&mut peer, scope).await.expect("due collection");
    let emitted = piece6_split(piece6_take(&mut peer));
    let pass_q = piece6_pass(&peer, outcome_q);
    assert!(
        !is_complete(&pass_q.outcome),
        "Q is closed on the retry: {:?}",
        pass_q.outcome
    );
    assert_eq!(emitted.fills.len(), 1, "one queued retry");
    assert!(
        emitted.updates.is_empty(),
        "the size update is already in the private order"
    );
    let retry = emitted.fills[0].clone();
    let e2 = piece6_fill_id(&retry);
    assert_ne!(e2, e1);
    let row = piece6_row(&registry, peer.client_id, peer.trade_id);
    assert_eq!(row.state, Some(ApplicationState::Pending));
    assert_eq!(row.attempt, Some(e2));
    assert!(!row.verification);

    let (mapped, offers) = piece6_dispatch(&peer);
    assert!(
        mapped.contains(&peer.client_id),
        "Q kept mapped A: {mapped:?}"
    );
    assert_eq!(offers, 1, "one admitted retry");
    assert_eq!(desk.manager(peer.trade_id), 0);
    assert_eq!(
        piece6_private(&peer),
        (Decimal::ZERO, Decimal::from(3), Decimal::ZERO)
    );
    assert_eq!(piece6_client_hold(&peer), Some(Decimal::new(6, 1)));

    let _sized = piece6_service_event(&mut peer, &desk, &held_update);
    desk.process(&retry);
    let won = piece6_row(&registry, peer.client_id, peer.trade_id);
    assert_eq!(won.state, Some(ApplicationState::Accepted));
    assert!(won.attempt.is_none());
    assert_eq!(desk.manager(peer.trade_id), 1);
    assert_eq!(desk.positives(peer.trade_id), 1);
    let applied = piece6_cache(
        &desk.cache,
        &peer.client_id,
        peer.trade_id,
        &peer.instrument_id,
    );
    piece6_assert_example_cache(&applied);
    desk.process(&retry);
    let still = piece6_row(&registry, peer.client_id, peer.trade_id);
    assert_eq!(
        still.state,
        Some(ApplicationState::Accepted),
        "the duplicate decline does not undo Accepted"
    );
    assert!(still.attempt.is_none());
    assert_eq!(
        desk.manager(peer.trade_id),
        1,
        "the duplicate adds no manager fill"
    );
    assert_eq!(desk.positives(peer.trade_id), 1);
    assert_eq!(
        desk.decline_count(),
        2,
        "overfill plus the duplicate decline"
    );
    let decline_ids = desk.decline_ids.lock().expect("declines").clone();
    assert_eq!(
        decline_ids.first().copied(),
        Some(e1),
        "the first decline is E1"
    );
    assert_eq!(
        decline_ids.get(1).copied(),
        Some(e2),
        "the duplicate decline is E2's UUID"
    );
    assert!(
        piece6_split(piece6_take(&mut peer)).fills.is_empty(),
        "the deliberate replay is not another enqueue"
    );
    let after = piece6_cache(
        &desk.cache,
        &peer.client_id,
        peer.trade_id,
        &peer.instrument_id,
    );
    piece6_assert_example_cache(&after);

    let account = emitted.account.expect("Q Cash");
    assert_ne!(
        account.event_id, balance_p.event_id,
        "Q replaced P's balance"
    );
    let book_venue_time = UnixNanos::from(1_792_800_000_000_000_000);
    assert_eq!(
        balance_p.ts_event, book_venue_time,
        "P's balance venue time"
    );
    assert_eq!(
        account.ts_event, book_venue_time,
        "Q's balance uses the same book venue time"
    );
    assert_ne!(pass_q.session, session_p, "Q replaced P's session");
    let opened = piece6_open_cash(&mut peer, &desk.portfolio, &account, pass_q.targets);
    piece6_same_pass(&peer, &pass_q);
    assert!(is_complete(&opened), "Q opens: {opened:?}");
    assert_ne!(
        peer.private.state.lock().expect("private state").start,
        pass_q.window,
        "Q's successful window advanced"
    );
    assert!(
        piece6_split(piece6_take(&mut peer)).fills.is_empty(),
        "the final FIFO has no extra fill"
    );
    assert!(piece6_connected(&client));
    assert_eq!(desk.manager(peer.trade_id), 1);
    assert_eq!(
        piece6_row(&registry, peer.client_id, peer.trade_id).state,
        Some(ApplicationState::Accepted)
    );
    drop(client);
    drop(desk);
    peer.shutdown().await;
}

fn piece6_cancel_event(desk: &Piece6Desk, peer: &ProofPeer) -> OrderEventAny {
    let order = desk
        .cache
        .borrow()
        .order(&peer.client_id)
        .expect("A")
        .clone();
    let venue = order.venue_order_id().expect("venue binding");
    let ts = UnixNanos::from(order.ts_last().as_u64().saturating_add(1_000));
    OrderEventAny::Canceled(OrderCanceled::new(
        order.trader_id(),
        order.strategy_id(),
        order.instrument_id(),
        order.client_order_id(),
        UUID4::new(),
        ts,
        ts,
        false,
        Some(venue),
        Some(peer.account_id),
        None,
    ))
}

fn piece6_purge_closed(desk: &Piece6Desk, peer: &ProofPeer) {
    let order = desk
        .cache
        .borrow()
        .order(&peer.client_id)
        .expect("closed A")
        .clone();
    assert!(order.is_closed());
    let venue = order.venue_order_id().expect("venue binding");
    desk.cache
        .borrow_mut()
        .purge_order(peer.client_id, false)
        .expect("Cache::purge_order");
    assert!(
        desk.cache.borrow().order(&peer.client_id).is_none(),
        "Cache.order(A) is absent"
    );
    assert!(
        desk.cache.borrow().client_order_id(&venue).is_none(),
        "venue lookup is absent"
    );
    let private = peer.private.state.lock().expect("private state");
    let retained = &private
        .orders
        .get(&peer.client_id)
        .expect("adapter binding")
        .order;
    assert!(!retained.is_closed(), "the adapter binding stays");
    assert_eq!(retained.venue_order_id(), Some(venue));
}

fn piece6_cancel_and_purge(desk: &Piece6Desk, peer: &ProofPeer) {
    let event = piece6_cancel_event(desk, peer);
    desk.process(&event);
    piece6_purge_closed(desk, peer);
}

struct Piece6Timer {
    previous: Option<Arc<dyn nautilus_common::runner::TimeEventSender>>,
    rx: std::sync::mpsc::Receiver<nautilus_common::runner::TimeEventMessage>,
}

impl Piece6Timer {
    fn install() -> Self {
        let previous = nautilus_common::runner::try_get_time_event_sender();
        let (tx, rx) = std::sync::mpsc::channel();
        nautilus_common::runner::replace_time_event_sender(Arc::new(Piece6TimeQueue { tx }));
        Self { previous, rx }
    }
}

impl Drop for Piece6Timer {
    fn drop(&mut self) {
        if let Some(previous) = self.previous.clone() {
            nautilus_common::runner::replace_time_event_sender(previous);
        }
    }
}

struct Piece6TimeQueue {
    tx: std::sync::mpsc::Sender<nautilus_common::runner::TimeEventMessage>,
}

impl std::fmt::Debug for Piece6TimeQueue {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("Piece6TimeQueue")
    }
}

impl nautilus_common::runner::TimeEventSender for Piece6TimeQueue {
    fn send(&self, message: nautilus_common::runner::TimeEventMessage) {
        let _ = self.tx.send(message);
    }
}

/// B. A matching rejection survives an unavailable `CacheView::try_borrow`.
/// The purged order is resolved by the settlement timer. The still-present
/// order is resolved by `observe_settlement`. Fresh REST then retries once.
#[rstest]
#[case::purged_timer(true)]
#[case::present_order_command(false)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn piece6_recorded_rejection_resolves_once_and_retries(#[case] purged: bool) {
    let mut peer = ProofPeer::open_book("1.00", "0.00", "1.00").await;
    settle_socket(&mut peer).await;
    piece6_example_book(&peer);
    let (desk, client) = piece6_bind(&peer, "1.00");
    piece6_arm(&mut peer);
    let registry = piece6_registry(&peer);
    if purged {
        piece6_cancel_and_purge(&desk, &peer);
    }

    let closed = recover_socket(&mut peer).await;
    let emitted = piece6_split(piece6_take(&mut peer));
    let pass_p = piece6_pass(&peer, closed);
    let balance_p = emitted.account.clone().expect("P emits an armed balance");
    assert_eq!(balance_p.account_id, peer.account_id);
    assert!(
        !is_complete(&pass_p.outcome),
        "P is closed: {:?}",
        pass_p.outcome
    );
    assert!(!peer.private.ready.load(Ordering::Acquire));
    assert!(!piece6_connected(&client));
    assert_eq!(emitted.fills.len(), 1);
    let held = emitted.fills[0].clone();
    let e1 = piece6_fill_id(&held);
    let before = piece6_row(&registry, peer.client_id, peer.trade_id);
    assert_eq!(before.state, Some(ApplicationState::Pending));
    assert_eq!(before.attempt, Some(e1));
    assert!(!before.verification);
    assert!(before.proof.is_none());
    assert!(before.deferred.is_none());

    assert_eq!(desk.manager(peer.trade_id), 0);
    assert_eq!(desk.positives(peer.trade_id), 0);
    let cache_before = piece6_cache(
        &desk.cache,
        &peer.client_id,
        peer.trade_id,
        &peer.instrument_id,
    );
    assert!(cache_before.trades.is_empty());
    let floor = before.floor;

    client.observe_settlement();
    let bare = piece6_row(&registry, peer.client_id, peer.trade_id);
    assert_eq!(
        bare.state,
        Some(ApplicationState::Pending),
        "a bare Pending key stays Pending"
    );
    assert!(bare.deferred.is_none());
    assert!(!bare.verification);
    assert_eq!(bare.attempt, Some(e1));

    desk.contend.store(true, Ordering::SeqCst);
    let _borrow = Piece6BorrowGuard;
    desk.process(&held);
    desk.contend.store(false, Ordering::SeqCst);
    let unavailable = piece6_row(&registry, peer.client_id, peer.trade_id);
    assert_eq!(unavailable.state, Some(ApplicationState::Pending));
    assert_eq!(unavailable.attempt, Some(e1));
    assert_eq!(
        unavailable.deferred,
        Some(e1),
        "the matching rejection is retained"
    );
    assert!(unavailable.verification, "verification is due");
    assert!(unavailable.proof.is_none());

    assert_eq!(unavailable.floor, floor, "the floor stays pinned");
    assert!(!peer.private.ready.load(Ordering::Acquire));
    assert_eq!(desk.manager(peer.trade_id), 0);
    assert_eq!(desk.positives(peer.trade_id), 0);
    assert_eq!(desk.decline_count(), 1);
    assert_eq!(
        *desk
            .decline_ids
            .lock()
            .expect("declines")
            .last()
            .expect("decline"),
        e1
    );
    drop(_borrow);
    piece6_require_recovery(&peer);

    if purged {
        let timer = Piece6Timer::install();
        client.start_settlement_timer();
        let message = timer
            .rx
            .recv_timeout(std::time::Duration::from_secs(2))
            .expect("settlement timer message");
        assert!(message.dispatch(), "the timer runs on the owner thread");
        client.cancel_settlement_timer();
    } else {
        let hydrated_before = piece6_hydrated(&peer).len();
        client
            .restore_cache()
            .expect("same-client restore resolves the present order");
        let hydrated = piece6_hydrated(&peer);
        assert!(
            hydrated.len() > hydrated_before,
            "restore hydration visited A"
        );
        assert!(hydrated.contains(&peer.client_id));
    }
    let spent = piece6_row(&registry, peer.client_id, peer.trade_id);
    assert_eq!(spent.state, Some(ApplicationState::Declined));
    assert!(!spent.verification, "verification cleared");
    assert!(spent.deferred.is_none(), "the rejection was consumed once");
    assert_eq!(spent.attempt, Some(e1));
    assert!(spent.proof.is_none());
    assert!(spent.retry, "retry debt remains");
    assert_eq!(
        spent.lookback, before.lookback,
        "inclusive lookback remains"
    );
    assert!(
        !peer.private.ready.load(Ordering::Acquire),
        "no owner grant"
    );
    assert_eq!(desk.manager(peer.trade_id), 0);
    assert_eq!(desk.decline_count(), 1, "no second emission");
    let window = peer.private.state.lock().expect("private state").start;
    let scope = piece6_recovery_targets(&mut peer);
    assert!(
        piece6_split(piece6_take(&mut peer)).fills.is_empty(),
        "the emitter holds no offer before Q"
    );
    let targets_before = peer.http_targets.lock().expect("targets").len();

    let outcome_q = recover_socket_for(&mut peer, scope).await.expect("due collection");
    let emitted = piece6_split(piece6_take(&mut peer));
    let pass_q = piece6_pass(&peer, outcome_q);
    assert!(
        !is_complete(&pass_q.outcome),
        "Q is closed: {:?}",
        pass_q.outcome
    );
    assert_eq!(emitted.fills.len(), 1, "one retry enqueue");
    {
        let targets = peer.http_targets.lock().expect("targets");
        let fresh = &targets[targets_before..];
        let created = i64::try_from(piece6_ns("2026-10-17T03:31:30Z").as_u64() / 1_000_000_000)
            .expect("created seconds");
        let min_ts = query_min_ts(fresh, "/portfolio/fills").expect("Q queried fills");
        assert!(
            min_ts <= created,
            "Q's inclusive fills query reaches T: min_ts {min_ts} created {created}"
        );
        piece6_assert_fill_upper_bound(fresh, min_ts, created);
    }
    assert!(pass_q.window <= window);
    let (mapped, offers) = piece6_dispatch(&peer);
    assert!(
        mapped.contains(&peer.client_id),
        "valid Q kept mapped A: {mapped:?}"
    );
    assert_eq!(offers, 1, "the valid control admits one retry");
    let retry = emitted.fills[0].clone();
    let e2 = piece6_fill_id(&retry);
    assert_ne!(e2, e1);
    let row = piece6_row(&registry, peer.client_id, peer.trade_id);
    assert_eq!(row.state, Some(ApplicationState::Pending));
    assert_eq!(row.attempt, Some(e2));
    assert!(!row.verification);
    assert!(row.deferred.is_none());
    assert!(row.proof.is_none());

    assert!(row.floor.is_some(), "floor stays pinned");
    assert_eq!(desk.manager(peer.trade_id), 0);
    assert_eq!(desk.positives(peer.trade_id), 0);
    let absent = piece6_cache(
        &desk.cache,
        &peer.client_id,
        peer.trade_id,
        &peer.instrument_id,
    );
    assert!(
        absent.trades.iter().all(|id| *id != peer.trade_id),
        "Cache T is absent"
    );
    assert_eq!(
        piece6_private(&peer),
        (Decimal::ZERO, Decimal::from(3), Decimal::ZERO)
    );
    assert_eq!(piece6_client_hold(&peer), Some(Decimal::new(6, 1)));
    let account = emitted.account.expect("Q Cash");
    assert_ne!(
        account.event_id, balance_p.event_id,
        "Q's Cash is not P's held balance"
    );
    assert_ne!(pass_q.session, pass_p.session, "Q replaced P's session");
    let still = piece6_open_cash(&mut peer, &desk.portfolio, &account, pass_q.targets);
    piece6_same_pass(&peer, &pass_q);
    assert!(
        !is_complete(&still),
        "Pending E2 keeps Q closed through Cash: {still:?}"
    );
    assert!(
        !peer.private.ready.load(Ordering::Acquire),
        "ready stays false"
    );
    assert!(
        peer.private.state.lock().expect("private state").start <= window,
        "pending retry must not advance the recovery window"
    );
    assert!(!piece6_connected(&client));
    client.observe_settlement();
    let recheck = piece6_row(&registry, peer.client_id, peer.trade_id);
    assert_eq!(recheck.state, Some(ApplicationState::Pending));
    assert_eq!(recheck.attempt, Some(e2), "the recheck does not consume E2");
    assert!(!recheck.verification, "verification stays clear");
    assert_eq!(recheck.floor, floor, "floor stays pinned");
    assert_eq!(desk.manager(peer.trade_id), 0);
    assert_eq!(desk.manager_total(), 0, "no raw delivery");
    assert_eq!(desk.positives(peer.trade_id), 0);
    assert!(
        piece6_split(piece6_take(&mut peer)).fills.is_empty(),
        "no new FIFO fill after the owner check"
    );
    assert_eq!(desk.decline_count(), 1);
    if purged {
        let declines_before = desk.decline_count();
        desk.process(&held);
        assert!(
            desk.decline_count() > declines_before,
            "the obsolete E1 decline is published"
        );
        assert_eq!(
            *desk
                .decline_ids
                .lock()
                .expect("declines")
                .last()
                .expect("replay"),
            e1,
            "the obsolete decline is E1's UUID"
        );
        let after_replay = piece6_row(&registry, peer.client_id, peer.trade_id);
        assert_eq!(after_replay.state, Some(ApplicationState::Pending));
        assert_eq!(after_replay.attempt, Some(e2), "E1 cannot consume E2");
        assert!(!after_replay.verification);
        assert_eq!(
            after_replay.floor, floor,
            "the replay does not move the floor"
        );
        assert!(
            piece6_split(piece6_take(&mut peer)).fills.is_empty(),
            "the obsolete decline authorizes no offer"
        );
        assert_eq!(desk.manager(peer.trade_id), 0);
        assert_eq!(desk.manager_total(), 0);
        assert_eq!(desk.positives(peer.trade_id), 0);
        let _held_retry = retry;
    }
    drop(client);
    drop(desk);
    peer.shutdown().await;
}

fn piece6_assert_fill_upper_bound(targets: &[String], min_ts: i64, created: i64) {
    let min = format!("min_ts={min_ts}");
    let applicable = |url: &&String| {
        url.starts_with("/portfolio/fills?") && url.split(['?', '&']).any(|field| field == min)
    };
    let query = targets.iter().rev().find(applicable).unwrap();
    let max = query
        .split_once("max_ts=")
        .map(|(_, rest)| rest.split('&').next().unwrap());
    assert!(max.is_none_or(|max| max.parse::<i64>().unwrap() >= created));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn limited_contended_decline_retries_on_private_worker() {
    use nautilus_common::messages::{ExecutionEvent, ExecutionReport};

    use super::super::fill_registry::HARD_TRADE_FAULT_CAUSE;

    let mut peer = ProofPeer::open_book("1.00", "0.00", "1.00").await;
    piece6_example_book(&peer);
    let (desk, client) = piece6_bind(&peer, "1.00");
    let (cancel, worker) = run_private_worker(&mut peer);
    let state = Arc::clone(&peer.private.state);
    let registry = piece6_registry(&peer);
    let (id, trade) = (peer.client_id, peer.trade_id);
    let row = || piece6_row(&registry, id, trade);
    let installed = || state.lock().unwrap().epoch.is_some();
    wait_until(installed, "initial recovery");
    let initial = piece6_split(piece6_take(&mut peer));
    assert_eq!((initial.updates.len(), initial.fills.len()), (1, 1));
    let e1 = piece6_fill_id(&initial.fills[0]);
    let floor = row().floor.expect("E1 pins history");
    let trace = http_len(&peer);
    let park = peer.books.lock().unwrap();
    desk.contend.store(true, Ordering::SeqCst);
    let borrow = Piece6BorrowGuard;
    desk.process(&initial.fills[0]);
    drop(borrow);
    desk.contend.store(false, Ordering::SeqCst);
    assert_eq!((row().deferred, row().floor), (Some(e1), Some(floor)));
    assert_eq!(desk.manager_total(), 0);
    piece6_dispatch_timer(&client);
    assert_eq!(row().state, Some(ApplicationState::Declined));
    assert_eq!((row().attempt, row().deferred), (Some(e1), None));
    assert_eq!(desk.decline_count(), 1);
    let fault = registry.lock().unwrap().hard_trade_fault().expect("E1");
    assert_eq!((fault.client, fault.trade, fault.event), (id, trade, e1));
    assert_eq!(fault.cause, HARD_TRADE_FAULT_CAUSE);
    drop(park);
    wait_until(|| row().attempt != Some(e1) && installed(), "scoped E2");
    let fresh = peer.http_targets.lock().unwrap()[trace..].to_vec();
    let created = 1_792_207_890;
    let scope = format!("/portfolio/fills?ticker={}", peer.instrument_id.symbol);
    assert!(fresh.iter().any(|url| url.starts_with(&scope)));
    let min = query_min_ts(&fresh, "/portfolio/fills").expect("worker queried fills");
    assert!(min <= created);
    piece6_assert_fill_upper_bound(&fresh, min, created);
    let mut e2 = None;
    let mut replacement_cash = false;
    wait_until(
        || {
            for event in piece6_take(&mut peer) {
                match event {
                    ExecutionEvent::Order(OrderEventAny::Filled(fill)) => {
                        assert!(e2.replace(fill.event_id).is_none(), "duplicate E2");
                        assert_ne!(fill.event_id, e1);
                        assert_eq!(row().attempt, Some(fill.event_id));
                        assert!(!peer.private.ready.load(Ordering::Acquire));
                        assert_eq!(fill.last_px, Price::from("0.600000"));
                        desk.process(&initial.updates[0]);
                        desk.process(&OrderEventAny::Filled(fill));
                    }
                    ExecutionEvent::Account(cash) => {
                        desk.portfolio.borrow_mut().update_account(&cash);
                        replacement_cash |= e2.is_some();
                    }
                    ExecutionEvent::Report(ExecutionReport::Position(_)) => {}
                    event => panic!("unexpected worker event {event:?}"),
                }
            }
            peer.private.ready.load(Ordering::Acquire) && peer.emitted.is_empty()
        },
        "observed Cash and fill",
    );
    let e2 = e2.expect("worker offered E2");
    assert!(replacement_cash);
    assert!(state.lock().unwrap().cleared_cash_mark().is_some());
    assert!(piece6_connected(&client));
    assert_eq!(row().state, Some(ApplicationState::Accepted));
    assert_eq!(desk.decline_count(), 1);
    assert_eq!((desk.manager_total(), desk.positives(trade)), (1, 1));
    assert_eq!(desk.manager_records(trade), [(id, e2)]);
    assert_eq!(desk.positive_ids(trade), [e2]);
    let canonical = piece6_cache(&desk.cache, &id, trade, &peer.instrument_id);
    piece6_assert_example_cache(&canonical);
    assert_eq!(canonical.trades, [trade]);
    assert_eq!(registry.lock().unwrap().hard_trade_fault(), Some(fault));
    cancel.cancel();
    worker.await.unwrap();
    assert!(peer.emitted.is_empty());
    peer.shutdown().await;
}

fn piece6_cover(
    desk: &Piece6Desk,
    peer: &ProofPeer,
    trade: TradeId,
    qty: &str,
    ts_event: UnixNanos,
    fee: &str,
) {
    let report = FillReport::new(
        peer.account_id,
        peer.instrument_id,
        VENUE_ORDER.into(),
        trade,
        OrderSide::Buy,
        Quantity::from(qty),
        Price::from("0.600000"),
        piece6_money(fee),
        nautilus_model::enums::LiquiditySide::Taker,
        Some(peer.client_id),
        None,
        ts_event,
        desk.clock.borrow().timestamp_ns(),
        None,
    );
    desk.engine.borrow_mut().reconcile_fill_report(&report);
}

fn piece6_position_cover(desk: &Piece6Desk, peer: &ProofPeer, ts_event: UnixNanos) {
    let cover_id = ClientOrderId::from("client-cover");
    let mut order = OrderTestBuilder::new(OrderType::Market)
        .trader_id(peer.private.emitter.trader_id())
        .strategy_id(StrategyId::external())
        .instrument_id(peer.instrument_id)
        .client_order_id(cover_id)
        .side(OrderSide::Buy)
        .quantity(Quantity::from("2.00"))
        .tags(vec![ustr::Ustr::from(
            nautilus_execution::reconciliation::RECONCILIATION_ORDER_TAG,
        )])
        .build();
    desk.cache
        .borrow_mut()
        .add_order(order.clone(), None, None, false)
        .expect("covering order");
    let submitted = OrderEventAny::Submitted(OrderSubmitted::new(
        order.trader_id(),
        order.strategy_id(),
        peer.instrument_id,
        cover_id,
        peer.account_id,
        UUID4::new(),
        ts_event,
        ts_event,
    ));
    desk.process(&submitted);
    order.apply(submitted).expect("cover submitted");
    let fill = OrderFilled::new(
        order.trader_id(),
        StrategyId::external(),
        peer.instrument_id,
        cover_id,
        "order-cover".into(),
        peer.account_id,
        TradeId::from("fill-cover"),
        OrderSide::Buy,
        OrderType::Market,
        Quantity::from("2.00"),
        Price::from("0.600000"),
        Currency::USD(),
        nautilus_model::enums::LiquiditySide::Taker,
        UUID4::new(),
        ts_event,
        ts_event,
        true,
        None,
        Some(piece6_money("0.0001")),
        None,
    );
    desk.process(&OrderEventAny::Filled(fill));
}

/// C. The retained receipt's venue time differs from scoped REST. The duplicate
/// decline is a conflict. Cash on this same pass does not accept T.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn piece6_mismatched_venue_time_stays_unresolved() {
    let mut peer = ProofPeer::open_book("3.00", "0.00", "3.00").await;
    settle_socket(&mut peer).await;
    let retained_ts = piece6_ns("2026-10-17T03:31:30Z");
    let rest_time = "2026-10-17T03:31:30.000000001Z";
    let rest_ts = piece6_ns(rest_time);
    assert_ne!(retained_ts, rest_ts);
    peer.push_fill(TRADE, "2.00", rest_time);
    piece6_set_fee(&peer, TRADE, "0.0001");
    piece6_set_book(&peer, "3.00", "2.00", "1.00", "2.00");
    let (desk, client) = piece6_bind(&peer, "3.00");
    piece6_arm(&mut peer);
    piece6_position_cover(
        &desk,
        &peer,
        UnixNanos::from(retained_ts.as_u64().saturating_add(1_000_000_000)),
    );
    let covered = piece6_cache(
        &desk.cache,
        &peer.client_id,
        peer.trade_id,
        &peer.instrument_id,
    );
    let covered_net = covered.position;
    piece6_cover(&desk, &peer, peer.trade_id, "2.00", retained_ts, "0.0001");
    let historical = piece6_cache(
        &desk.cache,
        &peer.client_id,
        peer.trade_id,
        &peer.instrument_id,
    );
    assert_eq!(
        historical.ts_event,
        Some(retained_ts),
        "the retained OrderFilled.ts_event"
    );
    assert!(
        piece6_norm(historical.position) == piece6_norm(covered_net),
        "covered net stays"
    );
    assert_eq!(
        desk.positives(peer.trade_id),
        0,
        "snapshot coverage emits no instrument positive"
    );
    assert_eq!(
        desk.manager(peer.trade_id),
        1,
        "the strategy still receives the historical fill"
    );
    let history = desk.manager(peer.trade_id);

    let closed = recover_socket(&mut peer).await;
    let emitted = piece6_split(piece6_take(&mut peer));
    let pass_p = piece6_pass(&peer, closed);
    assert!(
        !is_complete(&pass_p.outcome),
        "P is closed: {:?}",
        pass_p.outcome
    );
    assert_eq!(emitted.fills.len(), 1);
    let held = emitted.fills[0].clone();
    let OrderEventAny::Filled(fill) = &held else {
        panic!("fill")
    };
    assert_eq!(
        fill.ts_event, rest_ts,
        "the emitted event uses REST created_time"
    );
    assert_ne!(fill.ts_event, historical.ts_event.unwrap());
    assert_ne!(
        fill.ts_init,
        historical.ts_init.unwrap(),
        "ts_init is not the venue instant"
    );
    let e1 = fill.event_id;
    assert_eq!(
        desk.manager(peer.trade_id),
        history,
        "P adds no manager fill"
    );
    let row = piece6_row(&registry_of(&peer), peer.client_id, peer.trade_id);
    assert_eq!(row.state, Some(ApplicationState::Pending));
    assert_eq!(row.attempt, Some(e1));
    assert_eq!(row.floor, Some(rest_ts), "original floor");
    let registry = registry_of(&peer);

    desk.process(&held);
    let conflict = piece6_row(&registry, peer.client_id, peer.trade_id);
    assert_eq!(
        conflict.state,
        Some(ApplicationState::Pending),
        "conflict does not decline"
    );
    assert!(conflict.verification, "verification is due");
    assert!(conflict.proof.is_none());
    assert_eq!(conflict.attempt, Some(e1));
    assert_eq!(conflict.conflicted, Some(e1), "the conflict belongs to E1");
    assert!(
        conflict.deferred.is_none(),
        "conflict ends deferred absence authority"
    );
    assert_eq!(desk.manager(peer.trade_id), history);
    assert_eq!(desk.positives(peer.trade_id), 0);
    assert_eq!(desk.decline_count(), 1);
    let visits_before = piece6_hydrated(&peer).len();
    client.observe_settlement();
    let visits = piece6_hydrated(&peer);
    assert!(visits.len() > visits_before, "hydration examined A");
    assert!(visits.contains(&peer.client_id));
    let after_visit = piece6_row(&registry, peer.client_id, peer.trade_id);
    assert_ne!(after_visit.state, Some(ApplicationState::Accepted));
    assert!(
        after_visit.proof.is_none(),
        "hydration does not grant CacheReceipt"
    );
    assert_eq!(after_visit.attempt, Some(e1));
    assert!(after_visit.verification);
    {
        let registry = registry.lock().expect("fill registry");
        let economics = registry
            .bound_economics(peer.client_id, peer.trade_id)
            .expect("bound economics stay the scoped terms");
        assert_eq!(
            economics.ts_event, rest_ts,
            "the conflicting event does not replace the expectation"
        );
    }
    piece6_require_recovery(&peer);
    let account = emitted.account.expect("P Cash");
    let still = piece6_open_cash(&mut peer, &desk.portfolio, &account, pass_p.targets);
    piece6_same_pass(&peer, &pass_p);
    piece6_require_recovery(&peer);
    assert!(
        !is_complete(&still),
        "the conflict keeps P closed through Cash: {still:?}"
    );
    let end = piece6_row(&registry, peer.client_id, peer.trade_id);
    assert_eq!(end.state, Some(ApplicationState::Pending));
    assert_eq!(end.attempt, Some(e1), "the same unresolved attempt");
    assert!(end.verification);
    assert!(end.proof.is_none());
    assert_eq!(end.floor, Some(rest_ts), "the final floor is the original");
    assert_eq!(end.floor, row.floor);
    piece6_expect_tuple(
        piece6_installed(&peer),
        (
            Decimal::ZERO,
            Decimal::from(3),
            Decimal::ZERO,
            Decimal::new(18_001, 4),
        ),
        "working and unsettled Cash for the conflicting receipt",
    );
    assert_eq!(end.conflicted, Some(e1));
    assert_eq!(
        desk.manager(peer.trade_id),
        history,
        "no additional raw callback"
    );
    assert_eq!(desk.manager_total(), history, "no other raw delivery");
    assert_eq!(desk.positives(peer.trade_id), 0);
    assert_eq!(desk.decline_count(), 1, "the duplicate decline is E1");
    assert!(
        piece6_split(piece6_take(&mut peer)).fills.is_empty(),
        "no further FIFO T"
    );
    assert!(!peer.private.ready.load(Ordering::Acquire), "no grant");
    let cache = piece6_cache(
        &desk.cache,
        &peer.client_id,
        peer.trade_id,
        &peer.instrument_id,
    );
    assert!(
        piece6_norm(cache.fee) == piece6_norm(piece6_money("0.0001").as_decimal()),
        "the fee is unchanged: {}",
        cache.fee
    );
    assert_eq!(cache.ts_event, Some(retained_ts));
    assert!(piece6_norm(cache.position) == piece6_norm(covered_net));
    assert!(piece6_norm(cache.filled) == piece6_norm(Decimal::from(2)));
    assert!(
        piece6_norm(cache.leaves) == piece6_norm(Decimal::ONE),
        "leaves {}",
        cache.leaves
    );
    assert_eq!(
        peer.private.state.lock().expect("private state").start,
        pass_p.window,
        "no successful window advance"
    );
    assert!(!piece6_connected(&client));
    let cached_account = desk
        .cache
        .borrow()
        .account(&peer.account_id)
        .expect("account")
        .last_event()
        .expect("event")
        .event_id;
    assert_eq!(
        cached_account, account.event_id,
        "this pass's Cash was delivered"
    );
    drop(client);
    drop(desk);
    peer.shutdown().await;
}

fn registry_of(peer: &ProofPeer) -> Arc<Mutex<FillRegistry>> {
    piece6_registry(peer)
}

/// C. The rejection lookup is unavailable, then hydration sees the conflicting
/// receipt. The measured history is T only. T is not credited.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn piece6_unavailable_conflict_does_not_credit_t() {
    let mut peer = ProofPeer::open_book("3.00", "0.00", "3.00").await;
    settle_socket(&mut peer).await;
    let retained_ts = piece6_ns("2026-10-17T03:31:30Z");
    let rest_time = "2026-10-17T03:31:30.000000001Z";
    let rest_ts = piece6_ns(rest_time);
    assert_ne!(retained_ts, rest_ts);
    peer.push_fill(TRADE, "2.00", rest_time);
    piece6_set_fee(&peer, TRADE, "0.0001");
    piece6_set_book(&peer, "3.00", "2.00", "1.00", "2.00");
    let (desk, client) = piece6_bind(&peer, "3.00");
    piece6_arm(&mut peer);
    piece6_position_cover(
        &desk,
        &peer,
        UnixNanos::from(retained_ts.as_u64().saturating_add(1_000_000_000)),
    );
    piece6_cover(&desk, &peer, peer.trade_id, "2.00", retained_ts, "0.0001");
    assert_eq!(desk.manager(peer.trade_id), 1);
    assert_eq!(desk.positives(peer.trade_id), 0);

    let closed = recover_socket(&mut peer).await;
    let emitted = piece6_split(piece6_take(&mut peer));
    let pass_p = piece6_pass(&peer, closed);
    assert!(!is_complete(&pass_p.outcome));
    assert_eq!(emitted.fills.len(), 1);
    assert_eq!(piece6_trade(&emitted.fills[0]), peer.trade_id);
    let held = emitted.fills[0].clone();
    let e1 = piece6_fill_id(&held);
    let registry = piece6_registry(&peer);
    let OrderEventAny::Filled(emitted_fill) = &held else {
        panic!("fill");
    };
    assert_eq!(emitted_fill.ts_event, rest_ts, "REST created_time");
    assert_ne!(
        emitted_fill.ts_event, retained_ts,
        "retained venue time differs"
    );

    desk.contend.store(true, Ordering::SeqCst);
    let _borrow = Piece6BorrowGuard;
    desk.process(&held);
    desk.contend.store(false, Ordering::SeqCst);
    let unavailable = piece6_row(&registry, peer.client_id, peer.trade_id);
    assert_eq!(unavailable.deferred, Some(e1));
    assert!(unavailable.verification);
    assert_eq!(unavailable.state, Some(ApplicationState::Pending));
    let original_floor = unavailable.floor.expect("original floor");
    let original_lookback = unavailable.lookback.expect("original lookback");
    drop(_borrow);

    let visits_before = piece6_hydrated(&peer).len();
    client.observe_settlement();
    let visits = piece6_hydrated(&peer);
    assert!(
        visits.len() > visits_before,
        "the hydration loop visited A without using S as the only evidence"
    );
    assert!(visits.contains(&peer.client_id));
    let resolved = piece6_row(&registry, peer.client_id, peer.trade_id);
    assert_eq!(
        resolved.state,
        Some(ApplicationState::Pending),
        "conflict is not a negative"
    );
    assert!(resolved.verification);
    assert!(resolved.proof.is_none());
    assert_eq!(resolved.attempt, Some(e1));
    assert_eq!(resolved.conflicted, Some(e1));
    assert!(
        resolved.deferred.is_none(),
        "readable Conflict exhausts the negative"
    );
    assert_eq!(desk.manager(peer.trade_id), 1);
    assert_eq!(desk.manager_total(), 1, "one historical raw fill");
    assert_eq!(desk.positives(peer.trade_id), 0);
    let cache = piece6_cache(
        &desk.cache,
        &peer.client_id,
        peer.trade_id,
        &peer.instrument_id,
    );
    assert_eq!(cache.ts_event, Some(retained_ts), "retained venue time");
    assert_ne!(
        cache.ts_event,
        Some(piece6_ns(rest_time)),
        "REST venue time differs"
    );
    piece6_require_recovery(&peer);
    assert!(
        piece6_split(piece6_take(&mut peer)).fills.is_empty(),
        "no further FIFO T before Cash"
    );
    let account = emitted.account.expect("P Cash");
    let still = piece6_open_cash(&mut peer, &desk.portfolio, &account, pass_p.targets);
    piece6_same_pass(&peer, &pass_p);
    piece6_require_recovery(&peer);
    assert!(!is_complete(&still), "T keeps this pass closed: {still:?}");
    assert!(
        piece6_split(piece6_take(&mut peer)).fills.is_empty(),
        "Cash enqueues no T"
    );
    let end = piece6_row(&registry, peer.client_id, peer.trade_id);
    assert_eq!(end.state, Some(ApplicationState::Pending));
    assert_eq!(end.attempt, Some(e1), "the unresolved attempt");
    assert!(end.verification);
    assert!(end.proof.is_none());
    assert_eq!(
        end.floor,
        Some(original_floor),
        "the final floor is the original"
    );
    assert_eq!(
        end.lookback,
        Some(original_lookback),
        "this key's minimum is the original"
    );
    assert_eq!(
        original_floor, rest_ts,
        "the original floor is the REST instant"
    );
    piece6_expect_tuple(
        piece6_installed(&peer),
        (
            Decimal::ZERO,
            Decimal::from(3),
            Decimal::ZERO,
            Decimal::new(18_001, 4),
        ),
        "working and unsettled Cash for the conflicting receipt",
    );
    assert_eq!(end.conflicted, Some(e1));
    assert_eq!(desk.manager(peer.trade_id), 1);
    assert_eq!(desk.manager_total(), 1, "no new raw delivery");
    assert!(!peer.private.ready.load(Ordering::Acquire));
    assert!(!piece6_connected(&client));
    assert_eq!(
        peer.private.state.lock().expect("private state").start,
        pass_p.window,
        "no successful window advance"
    );
    let final_cache = piece6_cache(
        &desk.cache,
        &peer.client_id,
        peer.trade_id,
        &peer.instrument_id,
    );
    assert_eq!(final_cache.ts_event, Some(retained_ts));
    assert!(piece6_norm(final_cache.filled) == piece6_norm(Decimal::from(2)));
    assert!(piece6_norm(final_cache.leaves) == piece6_norm(Decimal::ONE));
    assert!(piece6_norm(final_cache.position) == piece6_norm(Decimal::from(2)));
    assert!(
        piece6_norm(final_cache.fee) == piece6_norm(piece6_money("0.0001").as_decimal()),
        "fee {}",
        final_cache.fee
    );
    {
        let registry = registry.lock().expect("fill registry");
        let economics = registry
            .bound_economics(peer.client_id, peer.trade_id)
            .expect("economics");
        assert_ne!(
            economics.ts_event, retained_ts,
            "bound terms keep the REST instant"
        );
    }
    drop(client);
    drop(desk);
    peer.shutdown().await;
}

/// C, matching-time control. Cash is observed while E1 is held, so P stays
/// closed. The duplicate decline finds the exact retained receipt and that
/// same Application wake opens P. The decline handler holds the registry
/// across `declined_ready.store(false)`.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn piece6_matching_venue_time_opens_on_exact_receipt() {
    let mut peer = ProofPeer::open_book("3.00", "0.00", "3.00").await;
    settle_socket(&mut peer).await;
    let venue_ts = piece6_ns("2026-10-17T03:31:30Z");
    peer.push_fill(TRADE, "2.00", "2026-10-17T03:31:30Z");
    piece6_set_fee(&peer, TRADE, "0.0001");
    piece6_set_book(&peer, "3.00", "2.00", "1.00", "2.00");
    let (desk, client) = piece6_bind(&peer, "3.00");
    piece6_arm(&mut peer);
    piece6_position_cover(
        &desk,
        &peer,
        UnixNanos::from(venue_ts.as_u64().saturating_add(1_000_000_000)),
    );
    piece6_cover(&desk, &peer, peer.trade_id, "2.00", venue_ts, "0.0001");
    let retained = piece6_cache(
        &desk.cache,
        &peer.client_id,
        peer.trade_id,
        &peer.instrument_id,
    );
    assert_eq!(desk.manager(peer.trade_id), 1);
    assert_eq!(desk.positives(peer.trade_id), 0);

    arm_worker(&mut peer, true);
    let pause = Arc::new(AtomicBool::new(false));
    let state = Arc::clone(&peer.private.state);
    let wake = peer.command_sender.clone();
    let pause_flag = Arc::clone(&pause);
    peer.private
        .state
        .lock()
        .expect("private state")
        .registry
        .lock()
        .expect("fill registry")
        .set_wake(Arc::new(move |_| {
            let _ = wake.send(PrivateStreamCommand::Application);
            if !pause_flag.load(Ordering::SeqCst) {
                return;
            }
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
            loop {
                match state.try_lock() {
                    Err(_) => return,
                    Ok(guard) => drop(guard),
                }
                assert!(
                    std::time::Instant::now() < deadline,
                    "the worker did not reach finish while the decline handler held the registry"
                );
                std::thread::yield_now();
            }
        }));

    let closed = recover_socket(&mut peer).await;
    let emitted = piece6_split(piece6_take(&mut peer));
    let pass_p = piece6_pass(&peer, closed);
    assert!(
        !is_complete(&pass_p.outcome),
        "P is closed while E1 is held: {:?}",
        pass_p.outcome
    );
    assert_eq!(emitted.fills.len(), 1);
    let held = emitted.fills[0].clone();
    let OrderEventAny::Filled(fill) = &held else {
        panic!("fill")
    };
    assert_eq!(fill.ts_event, retained.ts_event.expect("retained ts_event"));
    assert_ne!(fill.ts_init, retained.ts_init.expect("retained ts_init"));
    assert_eq!(desk.manager(peer.trade_id), 1);
    let registry = piece6_registry(&peer);
    let e1 = fill.event_id;
    assert_eq!(
        piece6_row(&registry, peer.client_id, peer.trade_id).attempt,
        Some(e1)
    );
    let account = emitted.account.expect("P Cash");
    let (incidental, preserved_refresh) = piece6_drain(&mut peer);
    assert!(
        incidental.iter().all(|finish| !is_complete(&finish)),
        "an incidental wake is not this Cash decision: {incidental:?}"
    );
    let _preserved_refresh = preserved_refresh;

    let requeue = peer.command_sender.clone();
    desk.portfolio.borrow_mut().update_account(&account);
    let cash = drive_wakes(
        &peer.private,
        &mut peer.requests,
        &mut peer.ws_events,
        &requeue,
        1,
    );
    let mid = piece6_row(&registry, peer.client_id, peer.trade_id);
    assert_eq!(
        mid.state,
        Some(ApplicationState::Pending),
        "Cash does not accept the held copy"
    );
    assert!(!peer.private.ready.load(Ordering::Acquire));
    pause.store(true, Ordering::SeqCst);
    let (private, requests, events) = (&peer.private, &mut peer.requests, &mut peer.ws_events);
    let receipt = std::thread::scope(|scope| {
        let worker = scope.spawn(|| drive_wakes(private, requests, events, &requeue, 1));
        desk.process(&held);
        worker.join().expect("exact receipt driver")
    });
    let finished = [&cash[0], &receipt[0]];
    assert!(
        !is_complete(&finished[0]),
        "the Cash wake stays closed: {:?}",
        finished[0]
    );
    assert!(
        is_complete(&finished[1]),
        "the exact receipt opens this P: {:?}",
        finished[1]
    );
    assert_ne!(
        peer.private.state.lock().expect("private state").start,
        pass_p.window,
        "the same P advanced its successful window"
    );
    assert!(
        piece6_split(piece6_take(&mut peer)).fills.is_empty(),
        "the final FIFO has no extra fill"
    );
    piece6_same_pass(&peer, &pass_p);
    assert_eq!(
        peer.private
            .state
            .lock()
            .expect("private state")
            .cleared_cash_mark(),
        Some((account.event_id, account.ts_event, pass_p.session.clone())),
        "this Cash decision cleared the due mark"
    );
    assert_eq!(
        peer.http_targets.lock().expect("targets").len(),
        pass_p.targets,
        "no further collection"
    );
    assert!(peer.private.ready.load(Ordering::Acquire));
    assert!(piece6_connected(&client));
    let end = piece6_row(&registry, peer.client_id, peer.trade_id);
    assert_eq!(end.state, Some(ApplicationState::Accepted));
    assert_eq!(end.proof, Some(ProofSource::CacheReceipt));
    assert!(end.attempt.is_none());
    assert!(!end.verification);
    assert!(end.deferred.is_none());
    assert_eq!(
        desk.manager(peer.trade_id),
        1,
        "no additional manager delivery"
    );
    assert_eq!(
        desk.positives(peer.trade_id),
        0,
        "the duplicate is not an instrument positive"
    );
    assert_eq!(desk.decline_count(), 1);

    let cache = piece6_cache(
        &desk.cache,
        &peer.client_id,
        peer.trade_id,
        &peer.instrument_id,
    );
    assert_eq!(
        cache
            .trades
            .iter()
            .filter(|id| **id == peer.trade_id)
            .count(),
        1
    );
    assert!(piece6_norm(cache.fee) == piece6_norm(piece6_money("0.0001").as_decimal()));
    drop(client);
    drop(desk);
    peer.shutdown().await;
}

struct Piece6Held {
    peer: ProofPeer,
    desk: Piece6Desk,
    client: Piece6Watches,
    registry: Arc<Mutex<FillRegistry>>,
    update: OrderEventAny,
    fill: OrderEventAny,
    e1: UUID4,
}

/// Overfill decline on the example book. E1 is Declined and both effects are installed.
async fn piece6_overfill_declined() -> Piece6Held {
    let mut peer = ProofPeer::open_book("1.00", "0.00", "1.00").await;
    settle_socket(&mut peer).await;
    piece6_example_book(&peer);
    let (desk, client) = piece6_bind(&peer, "1.00");
    piece6_arm(&mut peer);
    let registry = piece6_registry(&peer);
    let closed = recover_socket(&mut peer).await;
    let emitted = piece6_split(piece6_take(&mut peer));
    let pass_p = piece6_pass(&peer, closed);
    assert!(!is_complete(&pass_p.outcome), "{:?}", pass_p.outcome);
    assert_eq!(emitted.fills.len(), 1);
    assert_eq!(emitted.updates.len(), 1);
    let held = emitted.fills[0].clone();
    let update = emitted.updates[0].clone();
    let e1 = piece6_fill_id(&held);
    let pending = piece6_row(&registry, peer.client_id, peer.trade_id);
    assert_eq!(pending.state, Some(ApplicationState::Pending));
    assert_eq!(pending.attempt, Some(e1));

    let balance_p = emitted.account.expect("P's held balance");
    assert_eq!(balance_p.account_id, peer.account_id);
    assert_eq!(
        peer.private.state.lock().expect("private state").session,
        pass_p.session,
        "P's session identifies the held balance"
    );
    let cash_p = piece6_open_cash(&mut peer, &desk.portfolio, &balance_p, pass_p.targets);
    assert!(
        !is_complete(&cash_p),
        "P stays Closed while E1 is held: {cash_p:?}"
    );
    assert_eq!(
        is_complete(&cash_p),
        false,
        "event {} at {}",
        balance_p.event_id,
        balance_p.ts_event
    );
    desk.process(&held);
    let row = piece6_row(&registry, peer.client_id, peer.trade_id);
    assert_eq!(row.state, Some(ApplicationState::Declined));
    assert_eq!(row.attempt, Some(e1));
    assert!(!row.verification);

    Piece6Held {
        peer,
        desk,
        client,
        registry,
        update,
        fill: held,
        e1,
    }
}

fn piece6_outcome_text(outcome: &RecoveryOutcome) -> String {
    match outcome {
        RecoveryOutcome::Incomplete(error) => error.to_string(),
        RecoveryOutcome::Complete => "complete".to_string(),
    }
}

fn piece6_client_hold(peer: &ProofPeer) -> Option<Decimal> {
    peer.private
        .state
        .lock()
        .expect("private state")
        .ledger
        .client_reservation(peer.client_id)
}

fn piece6_account_locked(account: &AccountState) -> Decimal {
    account
        .balances
        .iter()
        .find(|balance| balance.currency == Currency::USD())
        .expect("emitted USD balance")
        .locked
        .as_decimal()
}

fn piece6_no_retry(
    held: &Piece6Held,
    outcome: &RecoveryOutcome,
    fills: usize,
    account: Option<&AccountState>,
    lookback_before: Option<UnixNanos>,
    floor_before: Option<UnixNanos>,
    window_before: UnixNanos,
) {
    assert_eq!(fills, 0, "a refused retry emits no E2");
    let row = piece6_row(&held.registry, held.peer.client_id, held.peer.trade_id);
    assert_eq!(row.state, Some(ApplicationState::Declined));
    assert_eq!(
        row.attempt,
        Some(held.e1),
        "the historical attempt is not a new send"
    );
    assert_eq!(
        row.lookback, lookback_before,
        "unchanged evidence keeps this key's minimum"
    );
    assert_eq!(
        row.floor, floor_before,
        "the effective minimum stays with the remaining set"
    );

    assert!(row.proof.is_none());
    assert!(row.floor.is_some(), "unresolved debt and floor stay");
    let window_after = held.peer.private.state.lock().expect("private state").start;
    assert!(
        window_after <= window_before,
        "refusal may rewind and must not advance the window"
    );
    assert!(!held.peer.private.ready.load(Ordering::Acquire), "no grant");
    assert!(!piece6_connected(&held.client));
    assert!(
        !is_complete(outcome),
        "the invalid pass stays closed: {}",
        piece6_outcome_text(outcome)
    );
    let locked = piece6_locked(&held.peer);
    assert_eq!(
        piece6_client_hold(&held.peer),
        Some(Decimal::new(18, 1)),
        "the client reservation covers the restored working order"
    );
    if let Some(account) = account {
        assert!(
            piece6_norm(piece6_account_locked(account)) == piece6_norm(locked),
            "emitted locked USD matches the ledger before repair"
        );
    }

    piece6_expect_tuple(
        piece6_installed(&held.peer),
        piece6_size3_removed(),
        "after refusal",
    );
}

/// Finding 3. The valid mapped control is
/// `piece6_recorded_rejection_resolves_once_and_retries`, which offers one E2.
/// An unmapped source offers nothing.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn piece6_unmapped_source_offers_no_retry() {
    let mut held = piece6_overfill_declined().await;
    {
        let mut books = held.peer.books.lock().expect("books");
        books.orders["orders"][0]["status"] = "new_status".into();
    }
    let scope = piece6_recovery_targets(&mut held.peer);
    assert!(piece6_split(piece6_take(&mut held.peer)).fills.is_empty());
    let before = piece6_row(&held.registry, held.peer.client_id, held.peer.trade_id);
    let window_before = held.peer.private.state.lock().expect("private state").start;
    let outcome = recover_socket_for(&mut held.peer, scope).await.expect("due collection");
    let emitted = piece6_split(piece6_take(&mut held.peer));
    piece6_no_retry(
        &held,
        &outcome,
        emitted.fills.len(),
        emitted.account.as_ref(),
        before.lookback,
        before.floor,
        window_before,
    );
    assert!(
        held.peer.private.state.lock().expect("private state").start <= window_before,
        "refusal does not advance the window"
    );
    let (mapped, offers) = piece6_dispatch(&held.peer);
    assert!(
        !mapped.contains(&held.peer.client_id),
        "unmapped A is not a retry source: {mapped:?}"
    );
    assert_eq!(offers, 0, "an unmapped source admits no retry");
    drop(held.client);
    drop(held.desk);
    held.peer.shutdown().await;
}

/// Finding 3. Conflict is known after rollback and before reservation.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn piece6_conflict_before_reservation_offers_no_retry() {
    let mut held = piece6_overfill_declined().await;
    let _sized = piece6_service_event(&mut held.peer, &held.desk, &held.update);
    let rest_ts = piece6_ns("2026-10-17T03:31:30Z");
    piece6_position_cover(
        &held.desk,
        &held.peer,
        UnixNanos::from(rest_ts.as_u64().saturating_add(1_000_000_000)),
    );
    piece6_cover(
        &held.desk,
        &held.peer,
        held.peer.trade_id,
        "2.00",
        UnixNanos::from(rest_ts.as_u64().saturating_add(1)),
        "0.0001",
    );
    assert_eq!(
        held.desk.manager(held.peer.trade_id),
        1,
        "one historical fill"
    );
    let (started_tx, started_rx) = std::sync::mpsc::channel::<()>();
    let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
    let gate = Arc::new((Mutex::new(Some(started_tx)), Mutex::new(Some(release_rx))));
    {
        let gate = Arc::clone(&gate);
        held.peer
            .private
            .state
            .lock()
            .expect("private state")
            .set_prepare_gap(Some(Arc::new(move || {
                let tx = gate.0.lock().expect("gate").take().expect("one gap");
                tx.send(()).expect("gap");
                let rx = gate.1.lock().expect("gate").take().expect("one release");
                rx.recv_timeout(std::time::Duration::from_secs(15))
                    .expect("release");
            })));
    }
    let state = Arc::clone(&held.peer.private.state);
    let worker = piece6_spawn_recover(held.peer);
    started_rx
        .recv_timeout(std::time::Duration::from_secs(15))
        .expect("prepare gap");
    held.client.observe_settlement();
    let window_before = state.lock().expect("private state").start;
    let gated = piece6_row(
        &held.registry,
        ClientOrderId::from(CLIENT),
        TradeId::from(TRADE),
    );
    assert!(gated.verification, "verification is due before reservation");
    assert_eq!(gated.state, Some(ApplicationState::Declined));
    release_tx.send(()).expect("release");
    let (mut peer, outcome) = worker.join().expect("conflict worker");
    let emitted = piece6_split(piece6_take(&mut peer));
    held.peer = peer;
    piece6_no_retry(
        &held,
        &outcome,
        emitted.fills.len(),
        emitted.account.as_ref(),
        gated.lookback,
        gated.floor,
        window_before,
    );
    assert_eq!(
        held.desk.manager(held.peer.trade_id),
        1,
        "the refused retry adds no fill"
    );
    let row = piece6_row(&held.registry, held.peer.client_id, held.peer.trade_id);
    assert!(row.verification, "verification stays due");
    drop(held.client);
    drop(held.desk);
    held.peer.shutdown().await;
}

/// Finding 1. A validated report one nanosecond away is already in scope
/// before hydration and before the first offer. Empty economics cannot credit it.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn piece6_report_before_hydration_keeps_the_contrary_instant() {
    use nautilus_common::{clients::ExecutionClient, messages::execution::GenerateFillReports};

    let mut peer = ProofPeer::open_book("3.00", "0.00", "3.00").await;
    settle_socket(&mut peer).await;
    piece6_clear_fills(&peer);
    let retained_ts = piece6_ns("2026-10-17T03:31:30Z");
    let rest_ts = UnixNanos::from(retained_ts.as_u64().saturating_add(1));
    peer.private.state.lock().unwrap().ledger.rebase();
    let (desk, client) = piece6_route(&peer, "3.00");
    piece6_position_cover(
        &desk,
        &peer,
        UnixNanos::from(retained_ts.as_u64().saturating_add(1_000_000_000)),
    );
    client
        .restore_cache()
        .expect("restore the unfilled order against the covering position");
    assert!(
        piece6_ledger_unknown(&peer),
        "the first restore still has no ledger total"
    );
    piece6_cover(&desk, &peer, peer.trade_id, "2.00", retained_ts, "0.0001");
    let covered = piece6_cache(
        &desk.cache,
        &peer.client_id,
        peer.trade_id,
        &peer.instrument_id,
    );
    piece6_assert_example_cache(&covered);
    assert_eq!(covered.ts_event, Some(retained_ts));
    assert_eq!(desk.manager(peer.trade_id), 1);
    assert_eq!(desk.positives(peer.trade_id), 0);
    let history = desk.manager(peer.trade_id);
    peer.push_fill(TRADE, "2.00", &piece6_iso(rest_ts));
    piece6_set_fee(&peer, TRADE, "0.0001");
    piece6_set_book(&peer, "3.00", "2.00", "1.00", "2.00");
    let command = GenerateFillReports::new(
        UUID4::new(),
        UnixNanos::from(10_000),
        Some(peer.instrument_id),
        Some(VENUE_ORDER.into()),
        None,
        None,
        None,
        None,
    );
    let reports = client
        .client
        .borrow()
        .generate_fill_reports(command)
        .await
        .expect("validated fill reports");
    assert_eq!(reports.len(), 1);
    assert_eq!(
        reports[0].ts_event, rest_ts,
        "the report is one nanosecond later"
    );
    let registry = piece6_registry(&peer);
    {
        let registry = registry.lock().expect("fill registry");
        assert!(
            registry
                .bound_economics(peer.client_id, peer.trade_id)
                .is_none(),
            "A/T has no bound economics before hydration"
        );
        let intake = registry
            .rest_rows()
            .get(&peer.trade_id)
            .and_then(|row| row.terms)
            .expect("the report is retained before the first offer");
        assert_eq!(intake.ts_event, rest_ts);
    }
    let visits_before = piece6_hydrated(&peer).len();
    client.observe_settlement();
    let visits = piece6_hydrated(&peer);
    assert!(visits.len() > visits_before, "hydration visited A");
    assert!(visits.contains(&peer.client_id));
    let row = piece6_row(&registry, peer.client_id, peer.trade_id);
    assert_ne!(row.state, Some(ApplicationState::Accepted));
    assert!(row.proof.is_none(), "CacheReceipt was not granted");
    assert!(row.verification, "contrary evidence stays due");
    piece6_expect_obligation(&peer, rest_ts);
    assert_eq!(
        desk.manager(peer.trade_id),
        history,
        "no additional manager delivery"
    );
    assert_eq!(desk.positives(peer.trade_id), 0);

    assert!(
        piece6_ledger_unknown(&peer),
        "hydration does not discover the ledger total"
    );
    client
        .restore_cache()
        .expect("same-client restore before the first offer");
    let handed = piece6_row(&registry, peer.client_id, peer.trade_id);
    assert_eq!(handed.state, Some(ApplicationState::Noticed));
    assert!(handed.attempt.is_none(), "restore does not enqueue");
    assert!(handed.verification, "the mismatch stays due");
    assert!(handed.proof.is_none());

    piece6_expect_instant(&peer, rest_ts);
    let (filled, leaves, net) = piece6_private(&peer);
    assert!(
        piece6_norm(filled) == piece6_norm(Decimal::from(2)),
        "filled {filled}"
    );
    assert!(
        piece6_norm(leaves) == piece6_norm(Decimal::ONE),
        "leaves {leaves}"
    );
    assert!(
        piece6_norm(net) == piece6_norm(Decimal::from(2)),
        "net {net}"
    );

    // The account refresh has its own entry point. Recovery only publishes an installed total.
    crate::execution::account::fixtures::seed_total(
        &mut peer.private.state.lock().unwrap().ledger,
        Decimal::from(100),
        UnixNanos::from(BALANCE_VENUE_NANOS),
    )
    .unwrap();
    piece6_arm(&mut peer);
    let closed = recover_socket(&mut peer).await;
    let emitted = piece6_split(piece6_take(&mut peer));
    let pass = piece6_pass(&peer, closed);
    assert!(
        !is_complete(&pass.outcome),
        "skipping T does not grant: {:?}",
        pass.outcome
    );
    assert!(
        emitted.fills.is_empty(),
        "included T is not enqueued: {}",
        emitted.fills.len()
    );
    piece6_expect_obligation(&peer, rest_ts);
    let (mapped, offers) = piece6_dispatch(&peer);
    assert!(
        mapped.contains(&peer.client_id),
        "A survived mapping: {mapped:?}"
    );
    assert_eq!(offers, 0, "T was skipped without enqueue");
    let skipped = piece6_row(&registry, peer.client_id, peer.trade_id);
    assert_eq!(skipped.state, Some(ApplicationState::Noticed));
    assert!(skipped.attempt.is_none());
    assert!(skipped.verification);
    assert!(skipped.proof.is_none());
    assert_eq!(
        skipped.floor,
        Some(rest_ts),
        "the inclusive floor is the report"
    );

    let timer = Piece6Timer::install();
    client.start_settlement_timer();
    let message = timer
        .rx
        .recv_timeout(std::time::Duration::from_secs(2))
        .expect("settlement timer message");
    assert!(message.dispatch(), "the timer runs on the owner thread");
    client.cancel_settlement_timer();
    let noticed = piece6_row(&registry, peer.client_id, peer.trade_id);
    assert_eq!(noticed.state, Some(ApplicationState::Noticed));
    assert!(noticed.attempt.is_none(), "no attempt");
    assert!(noticed.verification, "verification stays due");
    assert!(noticed.proof.is_none(), "no Accepted proof");
    assert_eq!(
        noticed.floor,
        Some(rest_ts),
        "the timer does not raise the floor"
    );
    piece6_expect_obligation(&peer, rest_ts);
    assert_eq!(
        desk.manager(peer.trade_id),
        history,
        "one historical delivery"
    );
    assert_eq!(desk.positives(peer.trade_id), 0);
    let account = emitted.account.expect("this collection's Cash");
    let still = piece6_open_cash(&mut peer, &desk.portfolio, &account, pass.targets);
    piece6_same_pass(&peer, &pass);
    assert!(
        !is_complete(&still),
        "Cash stays closed on the mismatch: {still:?}"
    );
    assert!(!peer.private.ready.load(Ordering::Acquire));
    assert!(!piece6_connected(&client));
    assert_eq!(
        peer.private.state.lock().expect("private state").start,
        pass.window,
        "no successful window advance"
    );
    assert_eq!(desk.manager(peer.trade_id), history);
    piece6_expect_instant(&peer, rest_ts);
    drop(client);
    drop(desk);
    peer.shutdown().await;
}

fn piece6_ledger_unknown(peer: &ProofPeer) -> bool {
    peer.private
        .state
        .lock()
        .expect("private state")
        .ledger
        .total_is_unknown()
}

fn piece6_full_terms(
    peer: &ProofPeer,
    instant: UnixNanos,
) -> super::super::fill_registry::FillTerms {
    super::super::fill_registry::FillTerms {
        side: OrderSide::Buy,
        quantity: Quantity::from("2"),
        price: Price::from("0.600000"),
        commission: piece6_money("0.0001"),
        liquidity_side: nautilus_model::enums::LiquiditySide::Taker,
        venue_order_id: VenueOrderId::from(VENUE_ORDER),
        instrument_id: peer.instrument_id,
        ts_event: instant,
    }
}

fn piece6_terms_agree(
    terms: &super::super::fill_registry::FillTerms,
    expect: &super::super::fill_registry::FillTerms,
    label: &str,
) {
    assert_eq!(terms.side, expect.side, "{label} side");
    assert!(
        piece6_norm(terms.quantity.as_decimal()) == piece6_norm(expect.quantity.as_decimal()),
        "{label} quantity {} != {}",
        terms.quantity,
        expect.quantity
    );
    assert!(
        piece6_norm(terms.price.as_decimal()) == piece6_norm(expect.price.as_decimal()),
        "{label} price {} != {}",
        terms.price,
        expect.price
    );
    assert_eq!(
        terms.commission.currency, expect.commission.currency,
        "{label} currency"
    );
    assert!(
        piece6_norm(terms.commission.as_decimal()) == piece6_norm(expect.commission.as_decimal()),
        "{label} commission {} != {}",
        terms.commission,
        expect.commission
    );
    assert_eq!(
        terms.venue_order_id, expect.venue_order_id,
        "{label} venue order"
    );
    assert_eq!(
        terms.instrument_id, expect.instrument_id,
        "{label} instrument"
    );
    assert_eq!(terms.ts_event, expect.ts_event, "{label} venue instant");
}

/// The validated terms may sit on the bound row or in intake. Either location counts.
///
/// A matching instant with a different quantity, side, price, commission, or binding fails.
/// The reader-facing expectation cannot differ from the retained copy.
fn piece6_expect_instant(peer: &ProofPeer, instant: UnixNanos) {
    let expect = piece6_full_terms(peer, instant);
    let registry = piece6_registry(peer);
    let registry = registry.lock().expect("fill registry");
    let bound = registry.bound_economics(peer.client_id, peer.trade_id);
    let intake = registry
        .rest_rows()
        .get(&peer.trade_id)
        .and_then(|row| row.terms);
    match (bound, intake) {
        (Some(bound_terms), Some(intake_terms)) => {
            piece6_terms_agree(&bound_terms, &expect, "bound");
            piece6_terms_agree(&intake_terms, &expect, "intake");
        }
        (Some(bound_terms), None) => piece6_terms_agree(&bound_terms, &expect, "bound"),
        (None, Some(intake_terms)) => piece6_terms_agree(&intake_terms, &expect, "intake"),
        (None, None) => panic!("validated expectation {instant:?} is missing"),
    }
    if let Some(reader) = registry.expectation(peer.client_id, peer.trade_id) {
        piece6_terms_agree(&reader, &expect, "reader");
    }
}

/// One logical obligation at `instant`, in intake or on the bound row, and that floor.
fn piece6_expect_obligation(peer: &ProofPeer, instant: UnixNanos) {
    piece6_expect_instant(peer, instant);
    let registry = piece6_registry(peer);
    let registry = registry.lock().expect("fill registry");
    let bound = registry.bound_economics(peer.client_id, peer.trade_id);
    let intake = registry
        .rest_rows()
        .get(&peer.trade_id)
        .and_then(|row| row.terms);
    if bound.is_some() && intake.is_none() {
        assert_eq!(
            registry.lookback_of(peer.client_id, peer.trade_id),
            Some(instant),
            "the bound lookback keeps the minimum after transfer"
        );
    }
    assert_eq!(
        registry.obligation_floor(),
        Some(instant),
        "effective floor {instant}"
    );
}

/// The production loop still handles an opening error after guarded revocation.
fn piece6_revoke_opening(
    peer: &ProofPeer,
    client: &Piece6Watches,
    error: &anyhow::Error,
    window_before: UnixNanos,
) {
    let closed = peer.private.note_recovery_error(error);
    assert!(
        !closed,
        "this opening error is not a closed command channel"
    );
    assert!(
        !peer.private.ready.load(Ordering::Acquire),
        "the handler revokes readiness"
    );
    assert!(!piece6_connected(client), "admission stays closed");
    assert!(
        peer.private.state.lock().expect("private state").start <= window_before,
        "the error does not advance the window"
    );
}

fn piece6_wait_target(targets: &Arc<Mutex<Vec<String>>>, before: usize, path: &str) {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(15);
    loop {
        let hit = targets
            .lock()
            .expect("targets")
            .iter()
            .skip(before)
            .any(|target| target.split('?').next() == Some(path));
        if hit {
            return;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the parked read did not reach {path}"
        );
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
}

async fn piece6_recover_result(peer: &mut ProofPeer) -> anyhow::Result<RecoveryOutcome> {
    recover_socket_for(peer, None).await
}

/// Finding 1, separate from the coherent case. Intake runs, then the opening
/// check fails before dispatch. That error is not the collection above.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn piece6_opening_error_keeps_the_contrary_instant() {
    use nautilus_common::{clients::ExecutionClient, messages::execution::GenerateFillReports};

    let mut peer = ProofPeer::open_book("3.00", "0.00", "3.00").await;
    settle_socket(&mut peer).await;
    piece6_clear_fills(&peer);
    let retained_ts = piece6_ns("2026-10-17T03:31:30Z");
    let rest_ts = UnixNanos::from(retained_ts.as_u64().saturating_add(1));
    peer.private.state.lock().unwrap().ledger.rebase();
    let (desk, client) = piece6_route(&peer, "3.00");
    client
        .restore_cache()
        .expect("flat unfilled restore, no second restore");
    assert!(
        piece6_ledger_unknown(&peer),
        "the flat restore has no ledger total"
    );
    // The historical fill is reconciled under a covering position. Seed stays
    // flat because restore already ran. There is no second restore.
    piece6_position_cover(
        &desk,
        &peer,
        UnixNanos::from(retained_ts.as_u64().saturating_add(1_000_000_000)),
    );
    piece6_cover(&desk, &peer, peer.trade_id, "2.00", retained_ts, "0.0001");
    assert_eq!(desk.manager(peer.trade_id), 1);
    assert_eq!(
        desk.positives(peer.trade_id),
        0,
        "the covering fill is historical"
    );
    let history = desk.manager(peer.trade_id);
    peer.push_fill(TRADE, "2.00", &piece6_iso(rest_ts));
    piece6_set_fee(&peer, TRADE, "0.0001");
    piece6_set_book(&peer, "3.00", "2.00", "1.00", "1.00");
    let command = GenerateFillReports::new(
        UUID4::new(),
        UnixNanos::from(10_000),
        Some(peer.instrument_id),
        Some(VENUE_ORDER.into()),
        None,
        None,
        None,
        None,
    );
    let reports = client
        .client
        .borrow()
        .generate_fill_reports(command)
        .await
        .expect("validated fill reports");
    assert_eq!(reports[0].ts_event, rest_ts);
    {
        let registry = piece6_registry(&peer);
        let registry = registry.lock().expect("fill registry");
        assert!(
            registry
                .bound_economics(peer.client_id, peer.trade_id)
                .is_none(),
            "the report is not bound before the owner read"
        );
    }
    piece6_expect_instant(&peer, rest_ts);
    client.observe_settlement();
    let registry = piece6_registry(&peer);
    let before = piece6_row(&registry, peer.client_id, peer.trade_id);
    assert_ne!(before.state, Some(ApplicationState::Accepted));
    assert!(before.proof.is_none());
    assert_eq!(
        before.floor,
        Some(rest_ts),
        "floor before the opening error"
    );
    piece6_expect_obligation(&peer, rest_ts);
    piece6_arm(&mut peer);
    assert!(
        peer.private.ready.load(Ordering::Acquire),
        "initial readiness"
    );
    let window_before = peer.private.state.lock().expect("private state").start;
    let error = piece6_recover_result(&mut peer)
        .await
        .expect_err("the opening check fails before dispatch");
    let text = format!("{error:#}");
    assert!(
        text.contains("position cycle") || text.contains("opening"),
        "the opening error is reported separately: {text}"
    );
    piece6_revoke_opening(&peer, &client, &error, window_before);
    assert!(
        piece6_split(piece6_take(&mut peer)).fills.is_empty(),
        "the opening error offers nothing"
    );
    client.observe_settlement();
    let after = piece6_row(&registry, peer.client_id, peer.trade_id);
    assert_ne!(after.state, Some(ApplicationState::Accepted));
    assert!(after.proof.is_none(), "the next owner read does not grant");
    assert!(after.verification, "the mismatch stays due");
    assert_eq!(
        after.floor,
        Some(rest_ts),
        "the error does not raise the floor"
    );
    piece6_expect_obligation(&peer, rest_ts);
    assert_eq!(desk.manager(peer.trade_id), history);
    assert_eq!(desk.positives(peer.trade_id), 0);
    drop(client);
    drop(desk);
    peer.shutdown().await;
}

/// Finding 2. After Conflict, replaying E1 with a missing order or a busy Cache
/// does not renew the rejection, roll back, or enqueue E2.
#[rstest]
#[case::missing_order(true)]
#[case::cache_unavailable(false)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn piece6_conflict_replay_does_not_renew_the_rejection(#[case] missing: bool) {
    let mut peer = ProofPeer::open_book("3.00", "0.00", "3.00").await;
    settle_socket(&mut peer).await;
    let retained_ts = piece6_ns("2026-10-17T03:31:30Z");
    let rest_time = "2026-10-17T03:31:30.000000001Z";
    peer.push_fill(TRADE, "2.00", rest_time);
    piece6_set_fee(&peer, TRADE, "0.0001");
    piece6_set_book(&peer, "3.00", "2.00", "1.00", "2.00");
    let (desk, client) = piece6_bind(&peer, "3.00");
    piece6_arm(&mut peer);
    piece6_position_cover(
        &desk,
        &peer,
        UnixNanos::from(retained_ts.as_u64().saturating_add(1_000_000_000)),
    );
    piece6_cover(&desk, &peer, peer.trade_id, "2.00", retained_ts, "0.0001");
    let history = desk.manager(peer.trade_id);
    let _closed = recover_socket(&mut peer).await;
    let emitted = piece6_split(piece6_take(&mut peer));
    let held = emitted.fills[0].clone();
    let e1 = piece6_fill_id(&held);
    let registry = piece6_registry(&peer);
    desk.process(&held);
    let conflict = piece6_row(&registry, peer.client_id, peer.trade_id);
    assert_eq!(conflict.state, Some(ApplicationState::Pending));
    assert_eq!(conflict.conflicted, Some(e1));
    assert!(conflict.verification);

    if missing {
        // OrderCanceled republishes Cash. Service that Application before the
        // decline replay so it is not mistaken for a new rejection wake.
        let event = piece6_cancel_event(&desk, &peer);
        let incidental = piece6_service_event(&mut peer, &desk, &event);
        assert!(
            incidental.iter().all(|finish| !is_complete(&finish)),
            "the cancel's Cash is not a grant: {incidental:?}"
        );
        piece6_purge_closed(&desk, &peer);
        desk.process(&held);
    } else {
        desk.contend.store(true, Ordering::SeqCst);
        let _borrow = Piece6BorrowGuard;
        desk.process(&held);
        desk.contend.store(false, Ordering::SeqCst);
    }
    let replayed = piece6_row(&registry, peer.client_id, peer.trade_id);
    assert_eq!(
        replayed.state,
        Some(ApplicationState::Pending),
        "no renewed rejection"
    );
    assert_eq!(replayed.attempt, Some(e1));
    assert_eq!(replayed.conflicted, Some(e1));
    assert!(replayed.verification);
    assert!(
        replayed.deferred.is_none(),
        "unavailable replay does not re-arm E1"
    );

    assert_eq!(desk.manager(peer.trade_id), history);
    let scope = piece6_recovery_targets(&mut peer);
    assert!(piece6_split(piece6_take(&mut peer)).fills.is_empty());
    let outcome = recover_socket_for(&mut peer, scope).await.expect("due collection");
    let queued = piece6_split(piece6_take(&mut peer));
    assert!(
        queued.fills.is_empty(),
        "Conflict does not authorize E2: {}",
        queued.fills.len()
    );
    assert!(!is_complete(&outcome), "{}", piece6_outcome_text(&outcome));
    let end = piece6_row(&registry, peer.client_id, peer.trade_id);
    assert_eq!(end.state, Some(ApplicationState::Pending));
    assert_eq!(end.attempt, Some(e1));
    assert_eq!(end.conflicted, Some(e1));
    assert!(end.floor.is_some());

    let (_mapped, offers) = piece6_dispatch(&peer);
    assert_eq!(offers, 0);
    drop(client);
    drop(desk);
    peer.shutdown().await;
}

async fn piece6_wait_for_fence(worker: &std::thread::JoinHandle<(ProofPeer, RecoveryOutcome)>) {
    let started = tokio::time::Instant::now();
    while !crate::execution::context::send_fence_entered() {
        assert!(
            started.elapsed() < std::time::Duration::from_secs(5),
            "the worker did not reach the transport fence"
        );
        assert!(
            !worker.is_finished(),
            "the worker left the fence before the final sample"
        );
        tokio::time::sleep(std::time::Duration::from_millis(1)).await;
    }
}

/// Finding 3a. Both losses are before the last active-epoch sample, so neither
/// offer is sent. The FIFO, not the admission counter, is the enqueue proof.
#[rstest]
#[case::before_registry(true)]
#[case::after_reservation(false)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn piece6_transport_loss_before_the_final_sample_offers_no_retry(#[case] owner_first: bool) {
    let _fence = Piece6FenceGuard::enter();
    let mut held = piece6_overfill_declined().await;
    let scope = piece6_recovery_targets(&mut held.peer);
    let _already = piece6_take(&mut held.peer);
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    held.peer.private.emitter.set_sender(tx);
    let underlying = held
        .peer
        .ws
        .capture_underlying_client()
        .expect("the live network client");
    assert!(
        underlying.is_active(),
        "the underlying transport starts active"
    );
    let registry = Arc::clone(&held.registry);
    if owner_first {
        crate::execution::context::arm_owner_first(&registry);
    } else {
        crate::execution::context::arm_send_contention(&registry);
    }
    let before = piece6_row(&held.registry, held.peer.client_id, held.peer.trade_id);
    let window_before = held.peer.private.state.lock().expect("private state").start;
    let server = std::mem::replace(&mut held.peer.ws_task, tokio::spawn(async {}));
    let worker = piece6_spawn_collection(held.peer, scope);
    piece6_wait_for_fence(&worker).await;
    assert!(
        !worker.is_finished(),
        "the installed worker is still inside the fence"
    );
    server.abort();
    let inactive_at = tokio::time::Instant::now();
    while underlying.is_active() {
        assert!(
            inactive_at.elapsed() < std::time::Duration::from_secs(4),
            "the underlying client stayed active"
        );
        assert!(
            !worker.is_finished(),
            "the worker finished before the final sample"
        );
        tokio::time::sleep(std::time::Duration::from_millis(1)).await;
    }
    let mut queued = Vec::new();
    while let Ok(event) = rx.try_recv() {
        queued.push(event);
    }
    assert_eq!(
        piece6_filled_count(&queued),
        0,
        "no retry fill is queued while transport is already inactive"
    );
    crate::execution::context::release_send_fence();
    let (peer, outcome) = worker.join().expect("loss worker");
    while let Ok(event) = rx.try_recv() {
        queued.push(event);
    }
    let text = piece6_outcome_text(&outcome);
    assert!(
        text.contains("retry refused"),
        "a running collector refuses the lost transport: {text}"
    );

    let window_after = peer.private.state.lock().expect("private state").start;
    assert!(
        window_after <= window_before,
        "refusal does not advance the window"
    );
    let fills = piece6_filled_count(&queued);
    let split = piece6_split(queued);
    held.peer = peer;
    piece6_no_retry(
        &held,
        &outcome,
        fills,
        split.account.as_ref(),
        before.lookback,
        before.floor,
        window_before,
    );
    assert_eq!(split.fills.len(), 0, "the real FIFO has no retry fill");
    let (_mapped, offers) = piece6_dispatch(&held.peer);
    assert_eq!(
        fills, 0,
        "FIFO stays empty; the admission counter was {offers}"
    );
    drop(held.client);
    drop(held.desk);
    held.peer.shutdown().await;
}

/// Finding 3b. Closing the sender at the reserved-send fence is a channel
/// error. The live Declined predecessor and its cash reservation stay.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn piece6_channel_error_keeps_the_predecessor_reservation() {
    let _fence = Piece6FenceGuard::enter();
    let mut held = piece6_overfill_declined().await;
    let scope = piece6_recovery_targets(&mut held.peer);
    let _already = piece6_take(&mut held.peer);
    let window_before = held.peer.private.state.lock().expect("private state").start;
    let predecessor = piece6_row(&held.registry, held.peer.client_id, held.peer.trade_id);
    let floor_before = predecessor.floor;
    let lookback_before = predecessor.lookback;
    arm_closed_sender(&held.peer);
    let error = recover_socket_for(&mut held.peer, scope)
        .await
        .expect_err("the closed sender is a real channel error");
    let diagnostic = format!("{error:#}");
    assert!(
        error
            .downcast_ref::<crate::execution::context::RetryRefused>()
            .is_none(),
        "a channel error is not a refusal: {diagnostic}"
    );
    assert!(
        diagnostic.contains("order event") && diagnostic.contains("channel closed"),
        "the closed order-event channel: {diagnostic}"
    );
    let emitted = piece6_split(piece6_take(&mut held.peer));
    assert!(
        emitted.fills.is_empty(),
        "the failed offer emits no E2: {}",
        emitted.fills.len()
    );
    let row = piece6_row(&held.registry, held.peer.client_id, held.peer.trade_id);
    assert_eq!(row.state, Some(ApplicationState::Declined));
    assert_eq!(row.attempt, Some(held.e1), "the predecessor UUID stays E1");
    assert_eq!(
        row.lookback, lookback_before,
        "this key's minimum is unchanged"
    );
    assert_eq!(
        row.floor, floor_before,
        "the effective minimum is unchanged"
    );

    assert!(!row.verification);
    assert_eq!(
        piece6_client_hold(&held.peer),
        Some(Decimal::new(18, 1)),
        "the client reservation covers the restored working order"
    );

    piece6_expect_tuple(
        piece6_installed(&held.peer),
        piece6_size3_removed(),
        "after the channel error",
    );
    assert!(!held.peer.private.ready.load(Ordering::Acquire));
    assert!(!piece6_connected(&held.client));
    let window_after = held.peer.private.state.lock().expect("private state").start;
    assert!(
        window_after <= window_before,
        "the channel error does not advance the window"
    );
    drop(held.client);
    drop(held.desk);
    held.peer.shutdown().await;
}

/// Finding 3c. `query_order` during preparation changes the session and refuses
/// this invocation. The next collection parks on its balance read, services the
/// positive and Q's unarmed balance, then grants only when that read contains T.
#[rstest]
#[case::older_filtered("2026-10-17T03:31:20Z", false)]
#[case::mapped_omission("2026-10-17T03:32:00Z", false)]
#[case::coherent_projection("2026-10-17T03:32:00Z", true)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn piece6_refused_retry_cannot_grant_on_the_positive(
    #[case] updated: &str,
    #[case] with_fill: bool,
) {
    let mut peer = ProofPeer::open_book("1.00", "0.00", "1.00").await;
    settle_socket(&mut peer).await;
    piece6_example_book(&peer);
    let (desk, client) = piece6_bind(&peer, "1.00");
    piece6_arm(&mut peer);
    let registry = piece6_registry(&peer);
    let ready = piece6_ready(&peer);
    let closed = recover_socket(&mut peer).await;
    let emitted = piece6_split(piece6_take(&mut peer));
    let pass_p = piece6_pass(&peer, closed);
    let balance_p = emitted.account.expect("P emits an armed balance");
    assert_eq!(emitted.fills.len(), 1, "P holds one E1");
    assert_eq!(emitted.updates.len(), 1, "P holds the size update");
    let held = emitted.fills[0].clone();
    let update = emitted.updates[0].clone();
    let e1 = piece6_fill_id(&held);
    let pending = piece6_row(&registry, peer.client_id, peer.trade_id);
    assert_eq!(pending.state, Some(ApplicationState::Pending));
    assert_eq!(pending.attempt, Some(e1));
    let cash_p = piece6_open_cash(&mut peer, &desk.portfolio, &balance_p, pass_p.targets);
    assert!(
        !is_complete(&cash_p),
        "P's Cash while E1 is Pending stays Closed: {cash_p:?}"
    );
    assert!(!ready.load(Ordering::Acquire));
    desk.process(&held);
    let declined = piece6_row(&registry, peer.client_id, peer.trade_id);
    assert_eq!(declined.state, Some(ApplicationState::Declined));
    assert_eq!(declined.attempt, Some(e1));

    let _sized = piece6_service_event(&mut peer, &desk, &update);
    let sized = piece6_cache(
        &desk.cache,
        &peer.client_id,
        peer.trade_id,
        &peer.instrument_id,
    );
    assert!(
        piece6_norm(sized.quantity) == piece6_norm(Decimal::from(3)),
        "the engine confirmed size 3"
    );
    let scope = piece6_recovery_targets(&mut peer);
    assert!(
        !piece6_ledger_unknown(&peer),
        "P already discovered the ledger total"
    );

    let client_id = peer.client_id;
    let trade_id = peer.trade_id;
    let instrument_id = peer.instrument_id;
    let private_state = Arc::clone(&peer.private.state);
    let (started_tx, started_rx) = std::sync::mpsc::channel::<()>();
    let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
    let gate = Arc::new((Mutex::new(Some(started_tx)), Mutex::new(Some(release_rx))));
    {
        let gate = Arc::clone(&gate);
        peer.private
            .state
            .lock()
            .expect("private state")
            .set_prepare_gap(Some(Arc::new(move || {
                let tx = gate.0.lock().expect("gate").take().expect("one gap");
                tx.send(()).expect("gap");
                let rx = gate.1.lock().expect("gate").take().expect("one release");
                rx.recv_timeout(std::time::Duration::from_secs(15))
                    .expect("release");
            })));
    }
    let window_q = peer.private.state.lock().expect("private state").start;
    let worker = piece6_spawn_collection(peer, scope);
    started_rx
        .recv_timeout(std::time::Duration::from_secs(15))
        .expect("Q reached preparation");
    {
        let state = private_state.lock().expect("private state");
        assert_eq!(
            state.orders[&client_id].order.filled_qty().as_decimal(),
            Decimal::ZERO
        );
        assert_eq!(
            state.ledger.unsettled_amount().unwrap(),
            Decimal::new(12001, 4)
        );
        let session_before_query = state.session.clone();
        drop(state);
        client
            .query_order(client_id)
            .expect("query_order with no pending mutation");
        let state = private_state.lock().expect("private state");
        assert_ne!(
            state.session, session_before_query,
            "query_order changes the session"
        );
        let private_event = state
            .orders
            .get(&client_id)
            .expect("private A")
            .order
            .last_event()
            .clone();
        drop(state);
        let cached = desk
            .cache
            .borrow()
            .order(&client_id)
            .expect("cache A")
            .last_event()
            .clone();
        assert_eq!(
            private_event, cached,
            "the order version still matches after the session change"
        );
    }
    release_tx.send(()).expect("release Q");
    let (mut peer, outcome) = worker.join().expect("refused worker");
    let text = piece6_outcome_text(&outcome);
    assert!(
        text.contains("retry refused"),
        "Q refuses the skipped projection: {text}"
    );
    let emitted_q = piece6_split(piece6_take(&mut peer));
    assert!(
        emitted_q.fills.is_empty(),
        "refusal emits no E2: {}",
        emitted_q.fills.len()
    );
    let refused = piece6_row(&registry, client_id, trade_id);
    assert_eq!(refused.state, Some(ApplicationState::Declined));
    assert_eq!(refused.attempt, Some(e1));

    assert!(refused.floor.is_some());

    piece6_expect_tuple(
        piece6_installed(&peer),
        piece6_size3_removed(),
        "after refusal",
    );
    assert!(!ready.load(Ordering::Acquire), "Q does not grant");
    assert!(!piece6_connected(&client));
    let window_refused = peer.private.state.lock().expect("private state").start;
    assert!(
        window_refused <= window_q,
        "refusal does not advance the window"
    );
    piece6_consume_refresh(&mut peer).await;
    let unarmed = emitted_q
        .account
        .expect("refusal publishes the unarmed balance");
    assert!(
        piece6_account_locked(&unarmed) == Decimal::new(30_001, 4),
        "unarmed Cash includes the restored working hold and the execution"
    );
    let floor_before = refused.floor.expect("projection floor");
    if with_fill {
        peer.push_fill(TRADE, "2.00", "2026-10-17T03:31:30Z");
        piece6_set_fee(&peer, TRADE, "0.0001");
        piece6_set_book(&peer, "3.00", "2.00", "1.00", "2.00");
    } else {
        piece6_clear_fills(&peer);
        piece6_set_book(&peer, "3.00", "0.00", "3.00", "0.00");
        zero_position_economics(&peer);
    }
    piece6_set_times(&peer, updated);
    let targets = Arc::clone(&peer.http_targets);
    let books = Arc::clone(&peer.books);
    let targets_before = targets.lock().expect("targets").len();
    let (mut peer, outcome) = {
        let park = books
            .lock()
            .expect("park the collection at the cutoff read");
        let worker = piece6_spawn_recover(peer);
        piece6_wait_target(&targets, targets_before, "/historical/cutoff");
        assert!(
            !worker.is_finished(),
            "R has no return while the read is parked"
        );
        desk.process(&held);
        {
            let won = piece6_row(&registry, client_id, trade_id);
            assert_eq!(won.state, Some(ApplicationState::Accepted));
            assert_eq!(won.proof, Some(ProofSource::Publication));
            assert!(won.attempt.is_none());

            let applied = piece6_cache(&desk.cache, &client_id, trade_id, &instrument_id);
            piece6_assert_example_cache(&applied);
            assert!(
                piece6_norm(applied.fee) == piece6_norm(piece6_money("0.0001").as_decimal()),
                "Cache fee {}",
                applied.fee
            );
            assert_eq!(desk.manager(trade_id), 1, "one raw T");
            assert_eq!(desk.manager_total(), 1);
            assert_eq!(desk.positives(trade_id), 1);
            assert_eq!(desk.positive_ids(trade_id), vec![e1]);
            let state = private_state.lock().expect("private state");
            let order = &state.orders.get(&client_id).expect("private A").order;
            assert!(piece6_norm(order.filled_qty().as_decimal()) == piece6_norm(Decimal::ZERO));
            assert!(piece6_norm(order.leaves_qty().as_decimal()) == piece6_norm(Decimal::from(3)));
            assert!(
                state.start <= window_refused,
                "no window advance while parked"
            );

            let locked = state.ledger.balance().expect("ledger").locked.as_decimal();
            assert!(
                locked == Decimal::new(30_001, 4),
                "locked includes the declined execution, got {locked}"
            );
        }
        assert!(!ready.load(Ordering::Acquire), "no grant while parked");
        assert!(!piece6_connected(&client));
        desk.portfolio.borrow_mut().update_account(&unarmed);
        assert!(!ready.load(Ordering::Acquire));
        drop(park);
        worker.join().expect("fresh collection")
    };
    assert!(
        !peer.refresh_again.load(Ordering::Acquire),
        "the trigger for R was consumed before the read"
    );
    assert!(
        peer.requests.is_empty(),
        "no command from the consumed burst is left queued"
    );
    let fresh = piece6_outcome_text(&outcome);
    assert!(!is_complete(&outcome), "pre-Cash stays Incomplete: {fresh}");
    assert!(
        !fresh.contains("retry refused"),
        "R is not Q's refusal: {fresh}"
    );
    let emitted_r = piece6_split(piece6_take(&mut peer));
    assert!(emitted_r.fills.is_empty(), "no E2");
    let (mapped, offers) = piece6_dispatch(&peer);
    assert_eq!(offers, 0, "acceptance is not resent");
    if with_fill {
        assert!(mapped.contains(&client_id), "mapped A: {mapped:?}");
    } else if updated.contains("03:31:20") {
        assert!(
            !mapped.contains(&client_id),
            "the older row is filtered: {mapped:?}"
        );
    } else {
        assert!(
            mapped.contains(&client_id),
            "the equal-time row maps: {mapped:?}"
        );
    }
    {
        let recorded = peer.http_targets.lock().expect("targets");
        let fresh_targets = &recorded[targets_before..];
        let min_ts = query_min_ts(fresh_targets, "/portfolio/fills").expect("R queried fills");
        let floor_seconds = i64::try_from(floor_before.as_u64() / 1_000_000_000).expect("seconds");
        assert!(
            min_ts <= floor_seconds,
            "the scoped read includes the projection floor: min_ts {min_ts} floor {floor_seconds}"
        );
    }
    let account = emitted_r.account.expect("R's Cash");
    let expected = if with_fill {
        piece6_size3_installed()
    } else {
        piece6_size3_removed()
    };
    assert_eq!(piece6_account_locked(&account), expected.3);
    let targets_after = peer.http_targets.lock().expect("targets").len();
    let decision = piece6_open_cash(&mut peer, &desk.portfolio, &account, targets_after);
    if with_fill {
        assert!(is_complete(&decision), "coherent Cash opens: {decision:?}");
        assert!(ready.load(Ordering::Acquire));
        assert!(piece6_connected(&client));
        assert_ne!(
            peer.private.state.lock().expect("private state").start,
            window_refused,
            "this collection advanced its window"
        );
        piece6_expect_tuple(
            piece6_installed(&peer),
            piece6_size3_installed(),
            "installed once",
        );
    } else {
        assert!(
            !is_complete(&decision),
            "omission stays closed: {decision:?}"
        );
        assert!(!ready.load(Ordering::Acquire));
        assert!(!piece6_connected(&client));
        assert_eq!(
            peer.private.state.lock().expect("private state").start,
            window_refused,
            "NeedsVenue preserves the recovery window"
        );
        piece6_expect_tuple(
            piece6_installed(&peer),
            piece6_size3_removed(),
            "missing effects stay clear",
        );
        assert_eq!(
            piece6_row(&registry, client_id, trade_id).floor,
            Some(floor_before),
            "the projection floor is preserved"
        );
    }
    assert!(
        piece6_split(piece6_take(&mut peer)).fills.is_empty(),
        "the endpoint FIFO has no extra fill"
    );
    assert_eq!(desk.manager(trade_id), 1, "one raw delivery");
    assert_eq!(desk.manager_total(), 1);
    assert_eq!(desk.positives(trade_id), 1, "one economic application");
    drop(client);
    drop(desk);
    peer.shutdown().await;
}

/// Finding 4. A's live 03:32 summary stays. B's zero-fill cancellation at 03:33
/// or 06:00 supplies no source time, so 5.00 against 2.00 fails and stays Closed.
#[rstest]
#[case::cancel_0333("2026-10-17T03:33:00Z")]
#[case::cancel_0600("2026-10-17T06:00:00Z")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn piece6_zero_fill_cancel_cannot_open_traded_volume(#[case] updated: &str) {
    let mut peer = ProofPeer::open_book("3.00", "2.00", "1.00").await;
    zero_position_economics(&peer);
    settle_socket(&mut peer).await;
    {
        let mut books = peer.books.lock().expect("books");
        let mut order_b = books.orders["orders"][0].clone();
        order_b["client_order_id"] = "client-b".into();
        order_b["order_id"] = "order-b".into();
        order_b["fill_count_fp"] = "0.00".into();
        order_b["remaining_count_fp"] = "0.00".into();
        order_b["initial_count_fp"] = "1.00".into();
        order_b["status"] = "canceled".into();
        order_b["last_update_time"] = updated.into();
        books.orders["orders"].as_array_mut().unwrap().push(order_b);
    }
    let (desk, client) = piece6_route(&peer, "3.00");
    piece6_accept_sibling(&desk, &client, &peer, "client-b", "order-b", "1.00");
    client
        .restore_cache()
        .expect("restore A and B while both cache orders are unfilled");
    piece6_arm(&mut peer);
    peer.notice_trade(TRADE, 1_792_207_890);
    let history = desk.manager(peer.trade_id);
    assert_eq!(history, 0, "no fill is delivered before the collection");
    let opened = recover_socket(&mut peer).await;
    let emitted = piece6_split(piece6_take(&mut peer));
    let pass = piece6_pass(&peer, opened);
    assert!(
        !is_complete(&pass.outcome),
        "the setup collection waits for its events and Cash: {:?}",
        pass.outcome
    );
    assert_eq!(emitted.fills.len(), 1, "one raw A fill is emitted");
    assert_eq!(emitted.cancels.len(), 1, "B's cancellation is emitted");
    let OrderEventAny::Canceled(cancel) = &emitted.cancels[0] else {
        panic!("expected OrderCanceled");
    };
    assert_eq!(
        cancel.client_order_id,
        ClientOrderId::from("client-b"),
        "the cancellation is B's"
    );
    for update in &emitted.updates {
        let wakes = piece6_service_event(&mut peer, &desk, update);
        assert!(
            wakes.iter().all(|finish| !is_complete(&finish)),
            "a size update is not the setup grant: {wakes:?}"
        );
    }
    desk.process(&emitted.fills[0]);
    let cancel_wakes = piece6_service_event(&mut peer, &desk, &emitted.cancels[0]);
    assert!(
        cancel_wakes.iter().all(|finish| !is_complete(&finish)),
        "B's cancellation is not the setup grant: {cancel_wakes:?}"
    );
    assert_eq!(desk.manager(peer.trade_id), 1, "one raw A fill");
    assert_eq!(desk.manager_total(), 1, "B has zero raw deliveries");
    let cached_b = desk
        .cache
        .borrow()
        .order(&ClientOrderId::from("client-b"))
        .expect("B")
        .clone();
    assert!(cached_b.is_closed(), "B's cancellation reached Cache");
    let account = emitted.account.expect("the setup collection's Cash");
    let setup = piece6_open_cash(&mut peer, &desk.portfolio, &account, pass.targets);
    piece6_same_pass(&peer, &pass);
    assert!(
        is_complete(&setup),
        "matching economics open the setup collection: {setup:?}"
    );
    {
        let state = peer.private.state.lock().expect("private state");
        let registry = state.registry.lock().expect("fill registry");
        assert_eq!(
            registry.coverage_time(peer.instrument_id),
            Some(UnixNanos::from(SOURCE_0332)),
            "A's live summary is 03:32"
        );
    }
    let (filled, _leaves, net) = piece6_private(&peer);
    assert!(
        piece6_norm(filled) == piece6_norm(Decimal::from(2)),
        "filled {filled}"
    );
    assert!(
        piece6_norm(net) == piece6_norm(Decimal::from(2)),
        "net {net}"
    );
    assert!(
        peer.private
            .test_notice(position_frame(&peer, "5.00", "2.00"))
            .expect("position notice")
    );
    peer.books.lock().expect("books").positions["market_positions"][0]["last_updated_ts"] =
        "2026-10-17T04:00:00Z".into();
    let window_before = peer.private.state.lock().expect("private state").start;
    let next = recover_socket(&mut peer).await;
    let text = piece6_outcome_text(&next);
    assert!(
        text.contains("traded volume"),
        "B canceled at {updated} must fail 5.00 against 2.00: {text}"
    );
    let failed = piece6_split(piece6_take(&mut peer));
    assert!(
        failed.fills.is_empty(),
        "the volume failure emits no fill: {}",
        failed.fills.len()
    );
    let sibling = desk.cache.borrow().order(&ClientOrderId::from("client-b")).unwrap().clone();
    assert!(sibling.is_canceled());
    assert!(sibling.filled_qty().is_zero());
    assert!(!peer.private.ready.load(Ordering::Acquire));
    assert!(!piece6_connected(&client), "public admission stays closed");
    let window_closed = peer.private.state.lock().expect("private state").start;
    assert!(
        window_closed <= window_before,
        "Closed may rewind and must not advance the window"
    );
    let unarmed = failed
        .account
        .expect("coverage failure publishes the unarmed balance");
    let decision = piece6_absent_wake(&mut peer, &desk.portfolio, &unarmed);
    assert!(!is_complete(&decision));
    assert!(
        !is_complete(&decision),
        "the unarmed callback stays Closed: {decision:?}"
    );
    assert!(!peer.private.ready.load(Ordering::Acquire));
    assert!(!piece6_connected(&client));
    assert_eq!(
        peer.private.state.lock().expect("private state").start,
        window_closed,
        "the unarmed callback does not advance the window"
    );
    let after_wake = piece6_split(piece6_take(&mut peer));
    assert!(
        after_wake.fills.is_empty(),
        "the unarmed wake enqueues no fill"
    );
    assert_eq!(
        desk.manager(peer.trade_id),
        1,
        "the raw A count is unchanged"
    );
    assert_eq!(desk.manager_total(), 1, "no extra fill");
    let (_filled, _leaves, net) = piece6_private(&peer);
    assert!(
        piece6_norm(net) == piece6_norm(Decimal::from(2)),
        "net stays +2, got {net}"
    );
    drop(client);
    drop(desk);
    peer.shutdown().await;
}

/// Finding 1. A later page at ...002 cannot raise an intake floor of ...001.
/// The private opening is already +2, so planning fails before dispatch.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn piece6_later_page_cannot_raise_the_intake_floor() {
    use nautilus_common::{clients::ExecutionClient, messages::execution::GenerateFillReports};

    let mut peer = ProofPeer::open_book("3.00", "0.00", "3.00").await;
    settle_socket(&mut peer).await;
    piece6_clear_fills(&peer);
    let retained_ts = piece6_ns("2026-10-17T03:31:30Z");
    let rest_ts = UnixNanos::from(retained_ts.as_u64().saturating_add(1));
    let later = UnixNanos::from(retained_ts.as_u64().saturating_add(2));
    let (desk, client) = piece6_route(&peer, "3.00");
    piece6_position_cover(
        &desk,
        &peer,
        UnixNanos::from(retained_ts.as_u64().saturating_add(1_000_000_000)),
    );
    client
        .restore_cache()
        .expect("restore the covering position before the contradictory page");
    piece6_cover(&desk, &peer, peer.trade_id, "2.00", retained_ts, "0.0001");
    let history = desk.manager(peer.trade_id);
    assert_eq!(history, 1, "one historical raw fill");
    let (_filled, _leaves, net) = piece6_private(&peer);
    assert!(
        piece6_norm(net) == piece6_norm(Decimal::from(2)),
        "private opening is +2, got {net}"
    );
    peer.push_fill(TRADE, "2.00", &piece6_iso(rest_ts));
    piece6_set_fee(&peer, TRADE, "0.0001");
    piece6_set_book(&peer, "3.00", "2.00", "1.00", "2.00");
    let command = GenerateFillReports::new(
        UUID4::new(),
        UnixNanos::from(10_000),
        Some(peer.instrument_id),
        Some(VENUE_ORDER.into()),
        None,
        None,
        None,
        None,
    );
    let reports = client
        .client
        .borrow()
        .generate_fill_reports(command)
        .await
        .expect("validated fill reports");
    assert_eq!(reports[0].ts_event, rest_ts);
    piece6_assert_report_cash(&mut peer, Decimal::ZERO, Decimal::new(12_001, 4));
    piece6_expect_obligation(&peer, rest_ts);

    peer.push_fill(TRADE, "2.00", &piece6_iso(later));
    piece6_set_fee(&peer, TRADE, "0.0001");
    piece6_arm(&mut peer);
    assert!(
        peer.private.ready.load(Ordering::Acquire),
        "initial readiness"
    );
    let window_before = peer.private.state.lock().expect("private state").start;
    let error = piece6_recover_result(&mut peer)
        .await
        .expect_err("the contradictory page fails the opening check");
    let text = format!("{error:#}");
    assert!(
        text.contains("position cycle") || text.contains("opening"),
        "opening error: {text}"
    );
    piece6_revoke_opening(&peer, &client, &error, window_before);
    assert!(
        piece6_split(piece6_take(&mut peer)).fills.is_empty(),
        "the error sends nothing"
    );
    piece6_expect_obligation(&peer, rest_ts);
    let failed = piece6_row(&piece6_registry(&peer), peer.client_id, peer.trade_id);
    assert_ne!(failed.state, Some(ApplicationState::Accepted));
    assert!(failed.proof.is_none(), "no receipt");
    assert!(!peer.private.ready.load(Ordering::Acquire), "no grant");
    assert_eq!(desk.manager(peer.trade_id), history, "no extra raw fill");
    assert_eq!(desk.positives(peer.trade_id), 0);

    client.observe_settlement();
    let after = piece6_row(&piece6_registry(&peer), peer.client_id, peer.trade_id);
    assert!(after.verification, "verification stays due");
    assert!(
        after.proof.is_none(),
        "the next owner read grants no receipt"
    );
    assert_ne!(after.state, Some(ApplicationState::Accepted));
    piece6_expect_obligation(&peer, rest_ts);
    assert_eq!(desk.manager(peer.trade_id), history);
    assert!(!piece6_connected(&client));
    drop(client);
    drop(desk);
    peer.shutdown().await;
}

fn piece6_arm_prepare_gap(
    peer: &ProofPeer,
) -> (std::sync::mpsc::Receiver<()>, std::sync::mpsc::Sender<()>) {
    let (started_tx, started_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let gate = Arc::new((Mutex::new(Some(started_tx)), Mutex::new(Some(release_rx))));
    let installed = Arc::clone(&gate);
    peer.private
        .state
        .lock()
        .expect("private state")
        .set_prepare_gap(Some(Arc::new(move || {
            let tx = installed.0.lock().expect("gate").take().expect("one gap");
            tx.send(()).expect("gap");
            let rx = installed
                .1
                .lock()
                .expect("gate")
                .take()
                .expect("one release");
            rx.recv_timeout(std::time::Duration::from_secs(15))
                .expect("release");
        })));
    (started_rx, release_tx)
}

/// Finding 3b. T installs and U is refused. Three remaining contracts reserve USD 1.80.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn piece6_partial_install_reserves_the_remaining_leaves() {
    let mut peer = ProofPeer::open_book("1.00", "0.00", "1.00").await;
    settle_socket(&mut peer).await;
    piece6_clear_fills(&peer);
    peer.push_fill(TRADE, "2.00", "2026-10-17T03:31:30Z");
    piece6_set_fee(&peer, TRADE, "0.0001");
    peer.push_fill("fill-u", "2.00", "2026-10-17T03:31:31Z");
    piece6_set_fee(&peer, "fill-u", "0.0001");
    piece6_set_book(&peer, "5.00", "4.00", "1.00", "4.00");
    let (desk, client) = piece6_bind(&peer, "1.00");
    piece6_arm(&mut peer);
    let registry = piece6_registry(&peer);
    let trade_u = TradeId::from("fill-u");
    let closed = recover_socket(&mut peer).await;
    let emitted = piece6_split(piece6_take(&mut peer));
    let pass_p = piece6_pass(&peer, closed);
    assert!(!is_complete(&pass_p.outcome), "{:?}", pass_p.outcome);
    assert_eq!(emitted.fills.len(), 2, "T and U");
    assert_eq!(emitted.updates.len(), 1);
    let row_t = piece6_row(&registry, peer.client_id, peer.trade_id);
    let row_u = piece6_row(&registry, peer.client_id, trade_u);
    assert_eq!(row_t.state, Some(ApplicationState::Pending));
    assert_eq!(row_u.state, Some(ApplicationState::Pending));

    let balance_p = emitted.account.expect("P Cash");
    let cash_p = piece6_open_cash(&mut peer, &desk.portfolio, &balance_p, pass_p.targets);
    assert!(!is_complete(&cash_p), "{cash_p:?}");
    let mut e_t = None;
    let mut e_u = None;
    for fill in &emitted.fills {
        if piece6_trade(fill) == peer.trade_id {
            e_t = Some(piece6_fill_id(fill));
        } else if piece6_trade(fill) == trade_u {
            e_u = Some(piece6_fill_id(fill));
        }
        desk.process(fill);
    }
    let e_t = e_t.expect("T");
    let e_u = e_u.expect("U");
    assert_eq!(desk.decline_count(), 2, "both genuine declines");
    let sized = piece6_service_event(&mut peer, &desk, &emitted.updates[0]);
    assert!(sized.iter().all(|finish| !is_complete(&finish)));
    let cache = piece6_cache(
        &desk.cache,
        &peer.client_id,
        peer.trade_id,
        &peer.instrument_id,
    );
    assert!(
        piece6_norm(cache.quantity) == piece6_norm(Decimal::from(5)),
        "confirmed size {}",
        cache.quantity
    );
    let scope = piece6_recovery_targets(&mut peer);

    let state = Arc::clone(&peer.private.state);
    let client_id = peer.client_id;
    let instrument_id = peer.instrument_id;
    let trade_t = TradeId::from(TRADE);
    let (commit_tx, commit_rx) = std::sync::mpsc::channel();
    state
        .lock()
        .expect("private state")
        .set_fill_commit_gap(Some(Arc::new(move |snapshot| {
            let _ = commit_tx.send(snapshot);
        })));
    let window_before = state.lock().expect("private state").start;
    let (started_rx, release_tx) = piece6_arm_prepare_gap(&peer);
    let worker = piece6_spawn_collection(peer, scope);
    started_rx
        .recv_timeout(std::time::Duration::from_secs(15))
        .expect("Q reached preparation");
    {
        let guard = state.lock().expect("private state");
        assert_eq!(
            guard.orders[&client_id].order.filled_qty().as_decimal(),
            Decimal::ZERO
        );
        assert_eq!(
            guard.orders[&client_id].order.leaves_qty().as_decimal(),
            Decimal::from(5)
        );
        assert_eq!(
            guard.ledger.unsettled_amount().unwrap(),
            Decimal::new(24002, 4)
        );
        assert_eq!(
            guard.ledger.balance().unwrap().locked.as_decimal(),
            Decimal::new(54002, 4)
        );
    }
    assert_eq!(
        piece6_row(&registry, client_id, trade_t).state,
        Some(ApplicationState::Declined)
    );
    let removed_u = piece6_row(&registry, client_id, trade_u);

    let u_lookback = removed_u.lookback;
    let u_floor = removed_u.floor;
    assert!(u_lookback.is_some(), "U keeps a floor at removal");
    let cached = desk.cache.borrow().order(&client_id).expect("A").clone();
    let u_ts = piece6_ns("2026-10-17T03:31:31Z");
    let account_id = cached.account_id().expect("account");
    piece6_position_cover_ids(
        &desk,
        cached.trader_id(),
        instrument_id,
        account_id,
        UnixNanos::from(u_ts.as_u64().saturating_add(1_000_000_000)),
    );
    piece6_cover_ids(
        &desk,
        account_id,
        instrument_id,
        client_id,
        trade_u,
        "2.00",
        UnixNanos::from(u_ts.as_u64().saturating_add(1)),
        "0.0001",
    );
    desk_observe(&client);
    release_tx.send(()).expect("release Q");
    let (mut peer, outcome) = worker.join().expect("partial worker");
    let text = piece6_outcome_text(&outcome);
    assert!(text.contains("retry refused"), "U refuses the pass: {text}");
    let emitted_q = piece6_split(piece6_take(&mut peer));
    assert_eq!(emitted_q.fills.len(), 1, "only T's retry is queued");
    assert_eq!(piece6_trade(&emitted_q.fills[0]), peer.trade_id);
    let retry_id = piece6_fill_id(&emitted_q.fills[0]);
    assert_ne!(retry_id, e_t);
    assert_ne!(retry_id, e_u);
    let installed_t = piece6_row(&registry, client_id, peer.trade_id);
    assert_eq!(installed_t.state, Some(ApplicationState::Pending));
    assert_eq!(installed_t.attempt, Some(retry_id));

    let refused_u = piece6_row(&registry, client_id, trade_u);
    assert_eq!(refused_u.state, Some(ApplicationState::Declined));
    assert_eq!(refused_u.attempt, Some(e_u), "U keeps its old UUID");
    assert!(refused_u.verification, "U stays due");

    assert_eq!(refused_u.lookback, u_lookback, "U keeps its lookback");
    assert_eq!(refused_u.floor, u_floor, "U keeps its floor");
    assert_eq!(refused_u.attempt, Some(e_u), "U is not retried");
    let commit = commit_rx.try_recv().expect("T's guarded commit");
    assert!(
        commit_rx.try_recv().is_err(),
        "U is refused before its own commit"
    );
    assert_eq!(commit.client, client_id);
    assert_eq!(commit.trade, peer.trade_id);
    assert!(
        commit.filled == Decimal::ZERO,
        "commit filled {}",
        commit.filled
    );
    assert!(
        commit.leaves == Decimal::from(5),
        "commit leaves {}",
        commit.leaves
    );
    assert!(commit.net == Decimal::ZERO, "commit net {}", commit.net);
    assert!(
        commit.locked == Decimal::new(42_002, 4),
        "commit locked {}",
        commit.locked
    );

    assert_eq!(
        commit.attempt,
        Some(retry_id),
        "Pending UUID is the FIFO retry"
    );
    assert_eq!(
        commit.reserved.map(piece6_norm),
        Some(piece6_norm(Decimal::new(18, 1))),
        "the client reservation is on the commit"
    );
    assert!(
        peer.private.state.lock().expect("private state").start <= window_before,
        "the partial refusal does not advance the window"
    );

    piece6_expect_tuple(
        piece6_installed(&peer),
        (
            Decimal::ZERO,
            Decimal::from(5),
            Decimal::ZERO,
            Decimal::new(42_002, 4),
        ),
        "T after U is refused",
    );
    let locked = piece6_locked(&peer);
    assert_eq!(locked, Decimal::new(42_002, 4));
    assert_eq!(piece6_client_hold(&peer), Some(Decimal::new(18, 1)));
    let account = emitted_q.account.expect("Q balance before repair");
    assert!(
        piece6_norm(piece6_account_locked(&account)) == piece6_norm(locked),
        "emitted locked USD matches the ledger"
    );
    assert_eq!(desk.manager(peer.trade_id), 0, "raw T stays zero");
    assert_eq!(desk.manager(trade_u), 1, "one historical U");
    assert_eq!(desk.manager_total(), 1, "total one");
    assert!(!peer.private.ready.load(Ordering::Acquire));
    assert!(!piece6_connected(&client));
    drop(client);
    drop(desk);
    peer.shutdown().await;
}

fn piece6_position_cover_ids(
    desk: &Piece6Desk,
    trader: nautilus_model::identifiers::TraderId,
    instrument: InstrumentId,
    account: AccountId,
    ts_event: UnixNanos,
) {
    let cover_id = ClientOrderId::from("client-cover");
    let mut order = OrderTestBuilder::new(OrderType::Market)
        .trader_id(trader)
        .strategy_id(StrategyId::external())
        .instrument_id(instrument)
        .client_order_id(cover_id)
        .side(OrderSide::Buy)
        .quantity(Quantity::from("2.00"))
        .tags(vec![ustr::Ustr::from(
            nautilus_execution::reconciliation::RECONCILIATION_ORDER_TAG,
        )])
        .build();
    desk.cache
        .borrow_mut()
        .add_order(order.clone(), None, None, false)
        .expect("covering order");
    let submitted = OrderEventAny::Submitted(OrderSubmitted::new(
        order.trader_id(),
        order.strategy_id(),
        instrument,
        cover_id,
        account,
        UUID4::new(),
        ts_event,
        ts_event,
    ));
    desk.process(&submitted);
    order.apply(submitted).expect("cover submitted");
    let fill = OrderFilled::new(
        order.trader_id(),
        StrategyId::external(),
        instrument,
        cover_id,
        "order-cover".into(),
        account,
        TradeId::from("fill-cover"),
        OrderSide::Buy,
        OrderType::Market,
        Quantity::from("2.00"),
        Price::from("0.600000"),
        Currency::USD(),
        nautilus_model::enums::LiquiditySide::Taker,
        UUID4::new(),
        ts_event,
        ts_event,
        true,
        None,
        Some(piece6_money("0.0001")),
        None,
    );
    desk.process(&OrderEventAny::Filled(fill));
}

fn piece6_cover_ids(
    desk: &Piece6Desk,
    account: AccountId,
    instrument: InstrumentId,
    client: ClientOrderId,
    trade: TradeId,
    qty: &str,
    ts_event: UnixNanos,
    fee: &str,
) {
    let report = FillReport::new(
        account,
        instrument,
        VENUE_ORDER.into(),
        trade,
        OrderSide::Buy,
        Quantity::from(qty),
        Price::from("0.600000"),
        piece6_money(fee),
        nautilus_model::enums::LiquiditySide::Taker,
        Some(client),
        None,
        ts_event,
        desk.clock.borrow().timestamp_ns(),
        None,
    );
    desk.engine.borrow_mut().reconcile_fill_report(&report);
}

fn desk_observe(client: &Piece6Watches) {
    client.observe_settlement();
}

/// Finding 3b. An installed size increase to 5 reserves USD 3.00 after T is refused.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn piece6_installed_amendment_reserves_the_new_size() {
    let mut held = piece6_overfill_declined().await;
    let _sized = piece6_service_event(&mut held.peer, &held.desk, &held.update);
    piece6_set_book(&held.peer, "5.00", "2.00", "3.00", "2.00");
    piece6_set_times(&held.peer, "2026-10-17T03:33:00Z");
    let scope = piece6_recovery_targets(&mut held.peer);
    let state = Arc::clone(&held.peer.private.state);
    let client_id = held.peer.client_id;
    let window_before = state.lock().expect("private state").start;
    let (started_rx, release_tx) = piece6_arm_prepare_gap(&held.peer);
    let worker = piece6_spawn_collection(held.peer, scope);
    started_rx
        .recv_timeout(std::time::Duration::from_secs(15))
        .expect("Q reached preparation");
    {
        let guard = state.lock().expect("private state");
        assert_eq!(
            guard.orders[&client_id].order.leaves_qty().as_decimal(),
            Decimal::from(3)
        );
        assert_eq!(
            guard.ledger.unsettled_amount().unwrap(),
            Decimal::new(12001, 4)
        );
        assert_eq!(
            guard.ledger.balance().unwrap().locked.as_decimal(),
            Decimal::new(30001, 4)
        );
        let session_before = guard.session.clone();
        let private_event = guard
            .orders
            .get(&client_id)
            .expect("private A")
            .order
            .last_event()
            .clone();
        drop(guard);
        held.client
            .query_order(client_id)
            .expect("query_order with no pending mutation");
        let guard = state.lock().expect("private state");
        assert_ne!(guard.session, session_before, "the session changed");
        assert_eq!(
            guard
                .orders
                .get(&client_id)
                .expect("private A")
                .order
                .last_event(),
            &private_event,
            "the order version is unchanged"
        );
    }
    release_tx.send(()).expect("release");
    let (peer, outcome) = worker.join().expect("amendment worker");
    held.peer = peer;
    let text = piece6_outcome_text(&outcome);
    assert!(text.contains("retry refused"), "T is refused: {text}");
    let emitted = piece6_split(piece6_take(&mut held.peer));
    assert!(emitted.fills.is_empty(), "no E2");
    assert_eq!(emitted.updates.len(), 1, "the size increase is emitted");
    let wakes = piece6_service_event(&mut held.peer, &held.desk, &emitted.updates[0]);
    assert!(wakes.iter().all(|finish| !is_complete(&finish)));
    let cached = piece6_cache(
        &held.desk.cache,
        &held.peer.client_id,
        held.peer.trade_id,
        &held.peer.instrument_id,
    );
    assert!(
        piece6_norm(cached.quantity) == piece6_norm(Decimal::from(5)),
        "the engine kept the installed update, qty {}",
        cached.quantity
    );
    piece6_expect_tuple(
        piece6_installed(&held.peer),
        (
            Decimal::ZERO,
            Decimal::from(5),
            Decimal::ZERO,
            Decimal::new(42_001, 4),
        ),
        "amended hold",
    );
    let locked = piece6_locked(&held.peer);
    assert_eq!(locked, Decimal::new(42_001, 4));
    assert_eq!(piece6_client_hold(&held.peer), Some(Decimal::from(3)));
    let account = emitted.account.expect("balance before repair");
    assert!(piece6_norm(piece6_account_locked(&account)) == piece6_norm(locked));
    let row = piece6_row(&held.registry, held.peer.client_id, held.peer.trade_id);
    assert_eq!(row.state, Some(ApplicationState::Declined));
    assert_eq!(row.attempt, Some(held.e1));

    assert!(!held.peer.private.ready.load(Ordering::Acquire));
    assert!(!piece6_connected(&held.client));
    assert!(
        held.peer.private.state.lock().expect("private state").start <= window_before,
        "the amendment refusal does not advance the window"
    );
    drop(held.client);
    drop(held.desk);
    held.peer.shutdown().await;
}

/// Finding 4. B stays resting through setup, then Q cancels it at 06:00 with both mapped.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn piece6_resting_b_canceled_at_0600_cannot_mask_volume() {
    let mut peer = ProofPeer::open_book("3.00", "2.00", "1.00").await;
    zero_position_economics(&peer);
    settle_socket(&mut peer).await;
    {
        let mut books = peer.books.lock().expect("books");
        let mut order_b = books.orders["orders"][0].clone();
        order_b["client_order_id"] = "client-b".into();
        order_b["order_id"] = "order-b".into();
        order_b["fill_count_fp"] = "0.00".into();
        order_b["remaining_count_fp"] = "1.00".into();
        order_b["initial_count_fp"] = "1.00".into();
        order_b["status"] = "resting".into();
        order_b["last_update_time"] = "2026-10-17T03:32:00Z".into();
        books.orders["orders"].as_array_mut().unwrap().push(order_b);
    }
    let (desk, client) = piece6_route(&peer, "3.00");
    piece6_accept_sibling(&desk, &client, &peer, "client-b", "order-b", "1.00");
    client.restore_cache().expect("restore A and resting B");
    piece6_arm(&mut peer);
    peer.notice_trade(TRADE, 1_792_207_890);
    let opened = recover_socket(&mut peer).await;
    let emitted = piece6_split(piece6_take(&mut peer));
    let pass = piece6_pass(&peer, opened);
    assert!(!is_complete(&pass.outcome), "{:?}", pass.outcome);
    assert_eq!(emitted.fills.len(), 1, "setup emits A's fill");
    assert!(
        emitted.cancels.is_empty(),
        "resting B is not canceled during setup"
    );
    for update in &emitted.updates {
        let wakes = piece6_service_event(&mut peer, &desk, update);
        assert!(wakes.iter().all(|finish| !is_complete(&finish)));
    }
    desk.process(&emitted.fills[0]);
    assert_eq!(desk.manager(peer.trade_id), 1);
    assert_eq!(desk.manager_total(), 1);
    let account = emitted.account.expect("setup Cash");
    let setup = piece6_open_cash(&mut peer, &desk.portfolio, &account, pass.targets);
    assert!(is_complete(&setup), "setup opens: {setup:?}");
    {
        let state = peer.private.state.lock().expect("private state");
        let registry = state.registry.lock().expect("fill registry");
        assert_eq!(
            registry.coverage_time(peer.instrument_id),
            Some(UnixNanos::from(SOURCE_0332)),
            "A's live summary is 03:32"
        );
    }
    {
        let mut books = peer.books.lock().expect("books");
        books.orders["orders"][1]["status"] = "canceled".into();
        books.orders["orders"][1]["remaining_count_fp"] = "0.00".into();
        books.orders["orders"][1]["last_update_time"] = "2026-10-17T06:00:00Z".into();
    }
    assert!(
        peer.private
            .test_notice(position_frame(&peer, "5.00", "2.00"))
            .expect("position notice")
    );
    peer.books.lock().expect("books").positions["market_positions"][0]["last_updated_ts"] =
        "2026-10-17T04:00:00Z".into();
    let window_before = peer.private.state.lock().expect("private state").start;
    let next = recover_socket(&mut peer).await;
    let text = piece6_outcome_text(&next);
    assert!(
        text.contains("traded volume"),
        "06:00 cancel must fail 5.00 against 2.00: {text}"
    );
    let failed = piece6_split(piece6_take(&mut peer));
    assert!(failed.fills.is_empty(), "no extra fill");
    let (mapped, _) = piece6_dispatch(&peer);
    assert!(mapped.contains(&peer.client_id), "A is mapped: {mapped:?}");
    assert!(
        mapped.contains(&ClientOrderId::from("client-b")),
        "B is mapped on the current plan: {mapped:?}"
    );
    assert_eq!(failed.cancels.len(), 1, "Q emits B's cancellation");
    let wakes = piece6_service_event(&mut peer, &desk, &failed.cancels[0]);
    assert!(wakes.iter().all(|finish| !is_complete(&finish)));
    let cached_b = desk
        .cache
        .borrow()
        .order(&ClientOrderId::from("client-b"))
        .expect("B")
        .clone();
    assert!(cached_b.is_closed(), "B's cancellation reached the engine");
    assert!(
        cached_b
            .events()
            .iter()
            .all(|event| !matches!(event, OrderEventAny::Filled(_))),
        "B has zero fills"
    );
    assert!(!peer.private.ready.load(Ordering::Acquire));
    assert!(!piece6_connected(&client));
    assert!(
        peer.private.state.lock().expect("private state").start <= window_before,
        "Closed does not advance the window"
    );
    let unarmed = failed.account.expect("unarmed balance");
    let decision = piece6_absent_wake(&mut peer, &desk.portfolio, &unarmed);
    assert!(!is_complete(&decision));
    assert!(!is_complete(&decision), "{decision:?}");
    assert!(!peer.private.ready.load(Ordering::Acquire));
    assert!(!piece6_connected(&client));
    assert!(
        peer.private.state.lock().expect("private state").start <= window_before,
        "the unarmed wake does not advance the window"
    );
    assert!(
        piece6_split(piece6_take(&mut peer)).fills.is_empty(),
        "the extra-fill FIFO stays empty"
    );
    assert_eq!(desk.manager(peer.trade_id), 1, "raw A stays one");
    assert_eq!(desk.manager_total(), 1, "total stays one");
    let (_filled, _leaves, net) = piece6_private(&peer);
    assert!(
        piece6_norm(net) == piece6_norm(Decimal::from(2)),
        "net {net}"
    );
    {
        let state = peer.private.state.lock().expect("private state");
        let registry = state.registry.lock().expect("fill registry");
        assert_eq!(
            registry.coverage_time(peer.instrument_id),
            Some(UnixNanos::from(SOURCE_0332)),
            "the 06:00 cancel does not replace A's summary"
        );
    }
    drop(client);
    drop(desk);
    peer.shutdown().await;
}

fn piece6_spawn_result(
    mut peer: ProofPeer,
) -> std::thread::JoinHandle<(ProofPeer, anyhow::Result<RecoveryOutcome>)> {
    let handle = tokio::runtime::Handle::current();
    std::thread::spawn(move || {
        let outcome = handle.block_on(piece6_recover_result(&mut peer));
        (peer, outcome)
    })
}

fn piece6_hold_of(peer: &ProofPeer, id: ClientOrderId) -> Option<Decimal> {
    peer.private
        .state
        .lock()
        .expect("private state")
        .ledger
        .client_reservation(id)
}

fn piece6_tuple_locked(
    state: &Arc<Mutex<PrivateState>>,
    client: ClientOrderId,
    instrument: InstrumentId,
) -> Piece6Tuple {
    let guard = state.lock().expect("private state");
    let order = &guard.orders.get(&client).expect("private order").order;
    let filled = order.filled_qty().as_decimal();
    let leaves = order.leaves_qty().as_decimal();
    let net = guard
        .positions
        .get(&instrument)
        .copied()
        .unwrap_or(Decimal::ZERO);
    let locked = guard.ledger.balance().expect("ledger").locked.as_decimal();
    (filled, leaves, net, locked)
}

struct Piece6Refused {
    peer: ProofPeer,
    desk: Piece6Desk,
    client: Piece6Watches,
    registry: Arc<Mutex<FillRegistry>>,
    held: OrderEventAny,
    ready: Arc<AtomicBool>,
    private_state: Arc<Mutex<PrivateState>>,
    floor: UnixNanos,
    unarmed: AccountState,
    client_id: ClientOrderId,
    trade_id: TradeId,
    instrument_id: InstrumentId,
}

/// Q has refused the retry. R has not started. T is Declined with both effects removed.
async fn piece6_refused_q() -> Piece6Refused {
    let mut peer = ProofPeer::open_book("1.00", "0.00", "1.00").await;
    settle_socket(&mut peer).await;
    piece6_example_book(&peer);
    let (desk, client) = piece6_bind(&peer, "1.00");
    piece6_arm(&mut peer);
    let registry = piece6_registry(&peer);
    let ready = piece6_ready(&peer);
    let closed = recover_socket(&mut peer).await;
    let emitted = piece6_split(piece6_take(&mut peer));
    let pass_p = piece6_pass(&peer, closed);
    let balance_p = emitted.account.expect("P emits an armed balance");
    assert_eq!(emitted.fills.len(), 1, "P holds one E1");
    let held = emitted.fills[0].clone();
    let update = emitted.updates[0].clone();
    let e1 = piece6_fill_id(&held);
    let cash_p = piece6_open_cash(&mut peer, &desk.portfolio, &balance_p, pass_p.targets);
    assert!(!is_complete(&cash_p));
    desk.process(&held);
    let _sized = piece6_service_event(&mut peer, &desk, &update);
    let scope = piece6_recovery_targets(&mut peer);

    let client_id = peer.client_id;
    let trade_id = peer.trade_id;
    let instrument_id = peer.instrument_id;
    let private_state = Arc::clone(&peer.private.state);
    let (started_rx, release_tx) = piece6_arm_prepare_gap(&peer);
    let worker = piece6_spawn_collection(peer, scope);
    started_rx
        .recv_timeout(std::time::Duration::from_secs(15))
        .expect("Q reached preparation");
    {
        let session_before = private_state.lock().expect("private state").session.clone();
        client
            .query_order(client_id)
            .expect("query_order with no pending mutation");
        assert_ne!(
            private_state.lock().expect("private state").session,
            session_before,
            "query_order changes the session"
        );
    }
    release_tx.send(()).expect("release Q");
    let (mut peer, outcome) = worker.join().expect("refused worker");
    assert!(
        piece6_outcome_text(&outcome).contains("retry refused"),
        "Q refuses the skipped projection"
    );
    let emitted_q = piece6_split(piece6_take(&mut peer));
    assert!(emitted_q.fills.is_empty(), "refusal emits no E2");
    piece6_expect_tuple(
        piece6_installed(&peer),
        piece6_size3_removed(),
        "after refusal",
    );
    let row = piece6_row(&registry, client_id, trade_id);
    assert_eq!(row.attempt, Some(e1));
    let floor = row.floor.expect("projection floor");
    piece6_consume_refresh(&mut peer).await;
    let unarmed = emitted_q
        .account
        .expect("refusal publishes the unarmed balance");
    Piece6Refused {
        peer,
        desk,
        client,
        registry,
        held,
        ready,
        private_state,
        floor,
        unarmed,
        client_id,
        trade_id,
        instrument_id,
    }
}

fn piece6_arm_adverse_page(peer: &ProofPeer, kind: &str) {
    let instant = "2026-10-17T03:31:30Z";
    match kind {
        "time" => {
            let shifted = UnixNanos::from(piece6_ns(instant).as_u64().saturating_add(1));
            peer.push_fill(TRADE, "2.00", &piece6_iso(shifted));
            piece6_set_fee(peer, TRADE, "0.0001");
            piece6_set_book(peer, "3.00", "2.00", "1.00", "2.00");
        }
        "qty1" => {
            peer.push_fill(TRADE, "1.00", instant);
            piece6_set_fee(peer, TRADE, "0.0001");
            piece6_set_book(peer, "3.00", "1.00", "2.00", "1.00");
        }
        "qty3" => {
            peer.push_fill(TRADE, "3.00", instant);
            piece6_set_fee(peer, TRADE, "0.0001");
            piece6_set_book(peer, "3.00", "3.00", "0.00", "3.00");
            peer.books.lock().expect("books").orders["orders"][0]["status"] = "executed".into();
        }
        "unmapped" => {
            piece6_example_book(peer);
            peer.books.lock().expect("books").orders["orders"][0]["status"] = "new_status".into();
        }
        "omission" => {
            piece6_clear_fills(peer);
            piece6_set_book(peer, "3.00", "2.00", "1.00", "2.00");
            peer.books.lock().expect("books").orders["orders"][0]["status"] = "resting".into();
        }
        "exact" => {
            piece6_example_book(peer);
            peer.books.lock().expect("books").orders["orders"][0]["status"] = "resting".into();
        }
        other => panic!("unknown adverse page {other}"),
    }
    piece6_set_times(peer, "2026-10-17T03:32:00Z");
}

/// Park R until T is Accepted, then let the already armed page fail preparation.
async fn piece6_error_after_accepted(mut refused: Piece6Refused) -> (Piece6Refused, anyhow::Error) {
    let books = Arc::clone(&refused.peer.books);
    let targets = Arc::clone(&refused.peer.http_targets);
    let targets_before = targets.lock().expect("targets").len();
    let park = books.lock().expect("park the order read");
    let worker = piece6_spawn_result(refused.peer);
    piece6_wait_target(&targets, targets_before, "/historical/cutoff");
    refused.desk.process(&refused.held);
    let won = piece6_row(&refused.registry, refused.client_id, refused.trade_id);
    assert_eq!(won.state, Some(ApplicationState::Accepted));
    assert_eq!(won.proof, Some(ProofSource::Publication));

    piece6_expect_tuple(
        piece6_tuple_locked(
            &refused.private_state,
            refused.client_id,
            refused.instrument_id,
        ),
        piece6_size3_removed(),
        "accepted T is not installed before the page",
    );
    refused
        .desk
        .portfolio
        .borrow_mut()
        .update_account(&refused.unarmed);
    assert!(!refused.ready.load(Ordering::Acquire));
    drop(park);
    let (peer, outcome) = worker.join().expect("adverse worker");
    let error = outcome.expect_err("a contrary Accepted page fails preparation");
    assert!(
        error
            .to_string()
            .contains("private order fill coverage is incomplete"),
        "the skipped fill leaves the cumulative check: {error:#}"
    );
    refused.peer = peer;
    (refused, error)
}

fn piece6_preserved_missing(refused: &mut Piece6Refused, label: &str) {
    piece6_expect_tuple(
        piece6_installed(&refused.peer),
        piece6_size3_removed(),
        label,
    );
    piece6_expect_instant(&refused.peer, piece6_ns("2026-10-17T03:31:30Z"));
    assert_eq!(
        piece6_row(&refused.registry, refused.client_id, refused.trade_id).floor,
        Some(refused.floor),
        "{label} keeps the floor"
    );
    assert_eq!(refused.desk.manager(refused.trade_id), 1, "{label} raw");
    assert_eq!(refused.desk.manager_total(), 1, "{label} total");
    assert_eq!(
        refused.desk.positives(refused.trade_id),
        1,
        "{label} positive"
    );
    let events = piece6_take(&mut refused.peer);
    assert!(
        events
            .iter()
            .all(|event| !matches!(event, nautilus_common::messages::ExecutionEvent::Account(_))),
        "{label} invents no balance"
    );
    assert!(piece6_split(events).fills.is_empty(), "{label} emits no E2");
    assert!(!refused.ready.load(Ordering::Acquire));
    assert!(!piece6_connected(&refused.client));
}

fn piece6_dispatch_timer(client: &Piece6Watches) {
    let timer = Piece6Timer::install();
    client.start_settlement_timer();
    let message = timer
        .rx
        .recv_timeout(std::time::Duration::from_secs(2))
        .expect("settlement timer");
    assert!(message.dispatch(), "the timer runs on the owner thread");
    client.cancel_settlement_timer();
}

async fn piece6_exact_open(refused: &mut Piece6Refused) {
    piece6_arm_adverse_page(&refused.peer, "exact");
    let _drained = piece6_drain(&mut refused.peer);
    let outcome = recover_socket(&mut refused.peer).await;
    let emitted = piece6_split(piece6_take(&mut refused.peer));
    assert!(emitted.fills.is_empty(), "exact acceptance is not resent");
    let pass = piece6_pass(&refused.peer, outcome);
    assert!(!is_complete(&pass.outcome), "pre-Cash stays Incomplete");
    let account = emitted.account.expect("the exact collection's Cash");
    let decision = piece6_open_cash(
        &mut refused.peer,
        &refused.desk.portfolio,
        &account,
        pass.targets,
    );
    assert!(
        is_complete(&decision),
        "the exact collection opens on its own Cash: {decision:?}"
    );
    piece6_expect_tuple(
        piece6_installed(&refused.peer),
        piece6_size3_installed(),
        "exact open",
    );
    let cache = piece6_cache(
        &refused.desk.cache,
        &refused.client_id,
        refused.trade_id,
        &refused.instrument_id,
    );
    assert!(
        piece6_norm(cache.fee) == piece6_norm(piece6_money("0.0001").as_decimal()),
        "one USD 0.0001 fee, got {}",
        cache.fee
    );
    assert_eq!(refused.desk.manager(refused.trade_id), 1);
    assert_eq!(refused.desk.manager_total(), 1);
    assert!(
        piece6_split(piece6_take(&mut refused.peer))
            .fills
            .is_empty(),
        "the endpoint FIFO has no extra fill"
    );
}

/// A mapped page that contradicts the accepted fill cannot supply either effect.
/// The installed timer runs after the real error and does not invent a balance.
#[rstest]
#[case::time_only("time")]
#[case::quantity_one("qty1")]
#[case::quantity_three("qty3")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn piece6_contrary_page_cannot_supply_accepted_t(#[case] kind: &str) {
    let refused = piece6_refused_q().await;
    piece6_arm_adverse_page(&refused.peer, kind);
    let (mut refused, error) = piece6_error_after_accepted(refused).await;
    piece6_expect_tuple(
        piece6_installed(&refused.peer),
        piece6_size3_removed(),
        "before the timer",
    );
    let closed = refused.peer.private.note_recovery_error(&error);
    assert!(
        !closed,
        "this coverage error is not a closed command channel"
    );
    piece6_dispatch_timer(&refused.client);
    piece6_preserved_missing(&mut refused, "after the timer");
    piece6_exact_open(&mut refused).await;
    drop(refused.client);
    drop(refused.desk);
    refused.peer.shutdown().await;
}

/// Exact T on an unmapped order, then a mapped omission, then one exact collection.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn piece6_unmapped_then_omission_cannot_supply_accepted_t() {
    let refused = piece6_refused_q().await;
    piece6_arm_adverse_page(&refused.peer, "unmapped");
    let (mut refused, error) = piece6_error_after_accepted(refused).await;
    let closed = refused.peer.private.note_recovery_error(&error);
    assert!(!closed);
    piece6_preserved_missing(&mut refused, "unmapped exact");
    piece6_arm_adverse_page(&refused.peer, "omission");
    let omitted = piece6_recover_result(&mut refused.peer)
        .await
        .expect_err("the mapped omission leaves the cumulative check");
    assert!(
        omitted
            .to_string()
            .contains("private order fill coverage is incomplete"),
        "{omitted:#}"
    );
    let closed = refused.peer.private.note_recovery_error(&omitted);
    assert!(!closed);
    piece6_preserved_missing(&mut refused, "mapped omission");
    piece6_exact_open(&mut refused).await;
    drop(refused.client);
    drop(refused.desk);
    refused.peer.shutdown().await;
}

/// Reverse A. The positive wins after preparation and before reservation.
/// A contrary quantity, or an unmapped source, installs nothing and sends nothing.
#[rstest]
#[case::contrary_quantity(true)]
#[case::unmapped_exact(false)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn piece6_reverse_positive_with_bad_source_installs_nothing(#[case] contrary: bool) {
    let mut peer = ProofPeer::open_book("2.00", "0.00", "2.00").await;
    piece6_clear_fills(&peer);
    settle_socket(&mut peer).await;
    peer.push_fill("fill-s", "1.00", "2026-10-17T03:31:20Z");
    piece6_set_fee(&peer, "fill-s", "0.0002");
    piece6_set_book(&peer, "2.00", "1.00", "1.00", "1.00");
    let (desk, client) = piece6_bind(&peer, "2.00");
    piece6_arm(&mut peer);
    let registry = piece6_registry(&peer);
    let partial = TradeId::from("fill-s");
    let first = recover_socket(&mut peer).await;
    let emitted = piece6_split(piece6_take(&mut peer));
    let first_pass = piece6_pass(&peer, first);
    assert_eq!(emitted.fills.len(), 1, "S is the only setup fill");
    desk.process(&emitted.fills[0]);
    let account = emitted.account.expect("S Cash");
    let opened = piece6_open_cash(&mut peer, &desk.portfolio, &account, first_pass.targets);
    assert!(is_complete(&opened), "S opens: {opened:?}");
    assert_eq!(
        piece6_row(&registry, peer.client_id, partial).state,
        Some(ApplicationState::Accepted)
    );

    let window = peer.private.state.lock().expect("private state").start;
    let updated_at = get_atomic_clock_realtime().get_time_ns();
    let trade_at = UnixNanos::from(updated_at.as_u64() - 1);
    assert!(trade_at >= window);
    peer.push_fill(TRADE, "2.00", &piece6_iso(trade_at));
    piece6_set_fee(&peer, TRADE, "0.0001");
    piece6_set_book(&peer, "4.00", "3.00", "1.00", "3.00");
    piece6_set_times(&peer, &piece6_iso(updated_at));
    let second = recover_socket(&mut peer).await;
    let emitted = piece6_split(piece6_take(&mut peer));
    let pass_p = piece6_pass(&peer, second);
    assert!(!is_complete(&pass_p.outcome), "{:?}", pass_p.outcome);
    assert_eq!(emitted.fills.len(), 1, "P holds T");
    let held = emitted.fills[0].clone();
    let update = emitted.updates[0].clone();
    let balance_p = emitted.account.expect("P balance");
    let cash_p = piece6_open_cash(&mut peer, &desk.portfolio, &balance_p, pass_p.targets);
    assert!(!is_complete(&cash_p));
    desk.process(&held);
    let _sized = piece6_service_event(&mut peer, &desk, &update);
    if contrary {
        peer.push_fill(TRADE, "1.00", &piece6_iso(trade_at));
        piece6_set_fee(&peer, TRADE, "0.0001");
        piece6_set_book(&peer, "4.00", "2.00", "2.00", "2.00");
        piece6_set_times(&peer, &piece6_iso(updated_at));
    } else {
        peer.books.lock().expect("books").orders["orders"][0]["status"] = "new_status".into();
    }

    let _fence = Piece6FenceGuard::enter();
    super::super::context::arm_owner_first(&registry);
    let registry_for_fill = Arc::clone(&registry);
    desk.strategy.borrow_mut().release_on_fill = Some(Box::new(move |_event| {
        let won = piece6_row(
            &registry_for_fill,
            ClientOrderId::from(CLIENT),
            TradeId::from(TRADE),
        );
        assert_eq!(won.state, Some(ApplicationState::Accepted));
        super::super::context::release_send_fence();
    }));
    let worker = piece6_spawn_recover(peer);
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while !super::super::context::send_fence_entered() {
        assert!(
            std::time::Instant::now() < deadline,
            "worker did not reach the owner-first send fence"
        );
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    desk.process(&held);
    let (mut peer, outcome_q) = worker.join().expect("reverse worker");
    let text = piece6_outcome_text(&outcome_q);
    assert!(
        !text.contains("retry refused"),
        "the positive suppresses the retry: {text}"
    );
    let queued = piece6_split(piece6_take(&mut peer));
    assert!(queued.fills.is_empty(), "no retry and no second T");
    let pass_q = piece6_pass(&peer, outcome_q);
    assert!(!is_complete(&pass_q.outcome), "{:?}", pass_q.outcome);
    let account_q = queued.account.expect("Q Cash");
    let decision = piece6_open_cash(&mut peer, &desk.portfolio, &account_q, pass_q.targets);
    assert!(
        !is_complete(&decision),
        "a bad source does not open: {decision:?}"
    );
    assert_eq!(
        peer.private
            .state
            .lock()
            .unwrap()
            .ledger
            .working_amount()
            .unwrap(),
        Decimal::new(18, 1)
    );
    piece6_expect_tuple(
        piece6_installed(&peer),
        (
            Decimal::ONE,
            Decimal::from(3),
            Decimal::ONE,
            Decimal::new(36_003, 4),
        ),
        "only S remains installed",
    );
    assert_eq!(
        piece6_row(&registry, peer.client_id, partial).state,
        Some(ApplicationState::Accepted)
    );

    assert_eq!(
        desk.manager(peer.trade_id),
        1,
        "one raw T from the positive"
    );
    assert_eq!(desk.positives(peer.trade_id), 1);
    assert!(
        piece6_split(piece6_take(&mut peer)).fills.is_empty(),
        "the endpoint FIFO has no extra fill"
    );
    drop(client);
    drop(desk);
    peer.shutdown().await;
}

async fn piece6_bind_unfilled() -> (ProofPeer, Piece6Desk, Piece6Watches, UnixNanos) {
    let mut peer = ProofPeer::open_book("3.00", "0.00", "3.00").await;
    settle_socket(&mut peer).await;
    piece6_clear_fills(&peer);
    let instant = piece6_ns("2026-10-17T03:31:30Z");
    let (desk, client) = piece6_bind(&peer, "3.00");
    (peer, desk, client, instant)
}

fn piece6_assert_publication(
    desk: &Piece6Desk,
    peer: &ProofPeer,
    registry: &Arc<Mutex<FillRegistry>>,
    instant: UnixNanos,
) {
    let row = piece6_row(registry, peer.client_id, peer.trade_id);
    assert_eq!(row.state, Some(ApplicationState::Accepted));
    assert_eq!(row.proof, Some(ProofSource::Publication));

    assert_eq!(desk.manager(peer.trade_id), 1, "one raw delivery");
    assert_eq!(desk.manager_total(), 1);
    assert_eq!(desk.positives(peer.trade_id), 1, "one positive");
    let cache = piece6_cache(
        &desk.cache,
        &peer.client_id,
        peer.trade_id,
        &peer.instrument_id,
    );
    assert_eq!(
        cache
            .trades
            .iter()
            .filter(|id| **id == peer.trade_id)
            .count(),
        1
    );
    assert_eq!(cache.ts_event, Some(instant));
    assert_eq!(cache.fee, Decimal::new(1, 4));
}

/// Publication is first. The scoped report is retained before any worker adoption.
/// A one-nanosecond page does not install or grant. The exact page recovers once.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn piece6_publication_keeps_the_first_validated_expectation() {
    use nautilus_common::{clients::ExecutionClient, messages::execution::GenerateFillReports};

    let (mut peer, desk, client, instant) = piece6_bind_unfilled().await;
    piece6_cover(&desk, &peer, peer.trade_id, "2.00", instant, "0.0001");
    let registry = piece6_registry(&peer);
    piece6_assert_publication(&desk, &peer, &registry, instant);
    assert_eq!(piece6_private(&peer), (Decimal::ZERO, Decimal::from(3), Decimal::ZERO));
    // The publication is the cache event. The scoped read is the HTTP page.
    peer.push_fill(TRADE, "2.00", &piece6_iso(instant));
    piece6_set_fee(&peer, TRADE, "0.0001");
    piece6_set_book(&peer, "3.00", "2.00", "1.00", "2.00");
    let command = GenerateFillReports::new(
        UUID4::new(),
        UnixNanos::from(10_000),
        Some(peer.instrument_id),
        Some(VENUE_ORDER.into()),
        None,
        None,
        None,
        None,
    );
    let reports = client
        .client
        .borrow()
        .generate_fill_reports(command)
        .await
        .expect("scoped fill reports");
    assert_eq!(reports.len(), 1);
    assert_eq!(reports[0].ts_event, instant);
    piece6_assert_report_cash(&mut peer, Decimal::ZERO, Decimal::new(12_001, 4));
    piece6_expect_instant(&peer, instant);
    let validated = piece6_row(&registry, peer.client_id, peer.trade_id);
    assert_eq!(validated.lookback, Some(instant));
    assert_eq!(validated.floor, None);

    piece6_arm(&mut peer);
    assert!(!is_complete(&finish_socket(&mut peer)));
    let applied = (Decimal::TWO, Decimal::ONE, Decimal::TWO);
    assert_eq!(piece6_private(&peer), applied);
    assert!(piece6_take(&mut peer).is_empty());
    let shifted = UnixNanos::from(instant.as_u64().saturating_add(1));
    peer.push_fill(TRADE, "2.00", &piece6_iso(shifted));
    piece6_set_fee(&peer, TRADE, "0.0001");
    piece6_set_book(&peer, "3.00", "2.00", "1.00", "2.00");
    piece6_set_times(&peer, "2026-10-17T03:32:00Z");
    let window_before = peer.private.state.lock().expect("private state").start;
    let outcome = recover_socket(&mut peer).await;
    assert!(!is_complete(&outcome));
    assert!(!piece6_connected(&client));
    assert!(peer.private.state.lock().expect("private state").start <= window_before);
    piece6_expect_instant(&peer, instant);
    assert_eq!(
        piece6_row(&registry, peer.client_id, peer.trade_id).floor,
        Some(instant)
    );
    let events = piece6_split(piece6_take(&mut peer));
    assert!(events.fills.is_empty(), "zero adapter T enqueues");
    let cash = events.account.expect("Cash for the canonical receipt");
    let targets = http_len(&peer);
    assert!(!is_complete(&piece6_open_cash(&mut peer, &desk.portfolio, &cash, targets)));
    assert_eq!(piece6_private(&peer), applied);
    piece6_assert_publication(&desk, &peer, &registry, instant);

    piece6_example_book(&peer);
    peer.books.lock().expect("books").orders["orders"][0]["status"] = "resting".into();
    piece6_set_times(&peer, "2026-10-17T03:32:00Z");
    let outcome = recover_socket(&mut peer).await;
    let emitted = piece6_split(piece6_take(&mut peer));
    assert!(
        emitted.fills.is_empty(),
        "exact recovery does not enqueue T"
    );
    let pass = piece6_pass(&peer, outcome);
    let account = emitted.account.expect("exact Cash");
    let decision = piece6_open_cash(&mut peer, &desk.portfolio, &account, pass.targets);
    assert!(is_complete(&decision), "exact recovery opens: {decision:?}");
    piece6_expect_tuple(
        piece6_installed(&peer),
        piece6_size3_installed(),
        "recovered once",
    );
    let cache = piece6_cache(
        &desk.cache,
        &peer.client_id,
        peer.trade_id,
        &peer.instrument_id,
    );
    piece6_assert_example_cache(&cache);
    assert_eq!(cache.ts_event, Some(instant));
    assert_eq!(desk.manager(peer.trade_id), 1);
    assert_eq!(desk.positives(peer.trade_id), 1);
    drop(client);
    drop(desk);
    peer.shutdown().await;
}

/// No scoped report yet. A different quantity cannot seed the expectation.
/// An exact first candidate can, once, with no adapter enqueue.
#[rstest]
#[case::conflicting_quantity(false)]
#[case::exact_quantity(true)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn piece6_publication_first_candidate_cannot_certify_itself(#[case] exact: bool) {
    let (mut peer, desk, client, instant) = piece6_bind_unfilled().await;
    piece6_cover(&desk, &peer, peer.trade_id, "2.00", instant, "0.0001");
    let registry = piece6_registry(&peer);
    piece6_assert_publication(&desk, &peer, &registry, instant);
    let unapplied = (Decimal::ZERO, Decimal::from(3), Decimal::ZERO);
    assert_eq!(piece6_private(&peer), unapplied);
    {
        let registry = registry.lock().expect("fill registry");
        assert!(
            registry
                .bound_economics(peer.client_id, peer.trade_id)
                .is_none(),
            "publication alone does not store the scoped expectation"
        );
    }
    piece6_arm(&mut peer);
    if exact {
        peer.push_fill(TRADE, "2.00", &piece6_iso(instant));
        piece6_set_book(&peer, "3.00", "2.00", "1.00", "2.00");
    } else {
        peer.push_fill(TRADE, "1.00", &piece6_iso(instant));
        piece6_set_book(&peer, "3.00", "1.00", "2.00", "1.00");
    }
    piece6_set_fee(&peer, TRADE, "0.0001");
    piece6_set_times(&peer, "2026-10-17T03:32:00Z");
    if exact {
        let outcome = recover_socket(&mut peer).await;
        let emitted = piece6_split(piece6_take(&mut peer));
        assert!(emitted.fills.is_empty(), "zero adapter T enqueues");
        let pass = piece6_pass(&peer, outcome);
        let account = emitted.account.expect("exact Cash");
        let decision = piece6_open_cash(&mut peer, &desk.portfolio, &account, pass.targets);
        assert!(is_complete(&decision), "{decision:?}");
        piece6_expect_tuple(
            piece6_installed(&peer),
            piece6_size3_installed(),
            "exact candidate",
        );
    } else {
        let error = piece6_recover_result(&mut peer)
            .await
            .expect_err("the conflicting candidate cannot seed itself");
        assert!(
            error
                .to_string()
                .contains("private order fill coverage is incomplete"),
            "{error:#}"
        );
        let closed = peer.private.note_recovery_error(&error);
        assert!(!closed);
        {
            let registry = registry.lock().expect("fill registry");
            assert!(
                registry
                    .bound_economics(peer.client_id, peer.trade_id)
                    .is_none(),
                "the conflicting candidate did not seed economics"
            );
        }
        piece6_assert_publication(&desk, &peer, &registry, instant);
        assert_eq!(piece6_private(&peer), unapplied);
        let row = piece6_row(&registry, peer.client_id, peer.trade_id);
        assert!(
            row.floor.is_some(),
            "the floor stays while the effects are missing"
        );
        let events = piece6_take(&mut peer);
        assert!(piece6_split(events).fills.is_empty());
        assert!(!piece6_connected(&client));
    }
    assert_eq!(desk.manager(peer.trade_id), 1);
    assert_eq!(desk.positives(peer.trade_id), 1);
    drop(client);
    drop(desk);
    peer.shutdown().await;
}

fn piece6_watch_originals(
    peer: &ProofPeer,
) -> Arc<Mutex<Vec<super::super::context::OriginalReservation>>> {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let slot = Arc::clone(&seen);
    peer.private
        .state
        .lock()
        .expect("private state")
        .set_original_reserved_gap(Some(Arc::new(move |snapshot| {
            slot.lock().expect("original reservations").push(snapshot);
        })));
    seen
}

async fn piece6_resting_a_then_unseen_b(closed_report: bool) {
    let mut peer = ProofPeer::open_book("3.00", "0.00", "3.00").await;
    settle_socket(&mut peer).await;
    piece6_clear_fills(&peer);
    let (desk, client) = piece6_bind(&peer, "3.00");
    piece6_arm(&mut peer);
    let _first = recover_socket(&mut peer).await;
    let _ = piece6_take(&mut peer);
    assert_eq!(
        piece6_client_hold(&peer).map(piece6_norm),
        Some(piece6_norm(Decimal::new(18, 1))),
        "A reserves USD 1.80"
    );
    push_sibling_order(&peer);
    let seen = piece6_watch_originals(&peer);
    let window_before = peer.private.state.lock().expect("private state").start;
    let client_b = ClientOrderId::from("client-b");
    let venue_b = VenueOrderId::from("order-b");
    if closed_report {
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        peer.private.emitter.set_sender(tx);
        drop(rx);
        let error = piece6_recover_result(&mut peer)
            .await
            .expect_err("the preliminary report fails closed");
        let text = error.to_string();
        assert!(
            text.contains("Failed to send execution report") && text.contains("channel closed"),
            "{text}"
        );
        let closed = peer.private.note_recovery_error(&error);
        assert!(!closed, "a report channel is not the command channel");
        assert!(!peer.private.ready.load(Ordering::Acquire));
        assert!(!piece6_connected(&client));
        assert!(peer.private.state.lock().expect("private state").start <= window_before);
        let events = piece6_take(&mut peer);
        assert!(
            events.iter().all(|event| !matches!(
                event,
                nautilus_common::messages::ExecutionEvent::Account(_)
                    | nautilus_common::messages::ExecutionEvent::Report(_)
            )),
            "a failed channel owes no balance and enqueued no report"
        );
    } else {
        let outcome = recover_socket(&mut peer).await;
        let events = piece6_take(&mut peer);
        assert!(
            events
                .iter()
                .any(|event| matches!(event, nautilus_common::messages::ExecutionEvent::Report(_))),
            "the open emitter delivers B's preliminary report"
        );
        let _ = outcome;
    }
    let snapshots = seen.lock().expect("original reservations").clone();
    assert!(
        snapshots.iter().any(|row| {
            row.client == peer.client_id
                && piece6_norm(row.amount.expect("A amount")) == piece6_norm(Decimal::new(18, 1))
        }),
        "A was reserved before the offer: {snapshots:?}"
    );
    assert!(
        snapshots.iter().any(|row| {
            row.client == client_b
                && row.venue == venue_b
                && row.status == nautilus_model::enums::OrderStatus::Initialized
                && piece6_norm(row.amount.expect("B amount")) == piece6_norm(Decimal::new(6, 1))
        }),
        "B's original and reservation precede the report: {snapshots:?}"
    );
    assert_eq!(
        piece6_hold_of(&peer, peer.client_id).map(piece6_norm),
        Some(piece6_norm(Decimal::new(18, 1)))
    );
    assert_eq!(
        piece6_hold_of(&peer, client_b).map(piece6_norm),
        Some(piece6_norm(Decimal::new(6, 1)))
    );
    assert!(
        piece6_norm(piece6_locked(&peer)) == piece6_norm(Decimal::new(24, 1)),
        "the ledger locks USD 2.40, got {}",
        piece6_locked(&peer)
    );
    assert!(
        !peer
            .private
            .state
            .lock()
            .expect("private state")
            .ledger
            .has_external(venue_b),
        "B has no duplicate venue hold"
    );
    assert!(
        peer.private
            .state
            .lock()
            .expect("private state")
            .orders
            .contains_key(&client_b),
        "B stays installed"
    );
    drop(client);
    drop(desk);
    peer.shutdown().await;
}

/// A resting original and a newly recovered sibling share one ledger.
/// The sibling's reservation exists before its preliminary report, including when that send fails.
#[rstest]
#[case::report_delivered(false)]
#[case::report_channel_closed(true)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn piece6_installed_original_keeps_its_reservation(#[case] closed_report: bool) {
    piece6_resting_a_then_unseen_b(closed_report).await;
}

/// Register the offsetting sell on the same instrument before restore.
fn piece6_accept_sell(
    desk: &Piece6Desk,
    route: &Piece6Watches,
    peer: &ProofPeer,
    client: &str,
    venue: &str,
    qty: &str,
) {
    let client_id = ClientOrderId::from(client);
    let mut order = OrderTestBuilder::new(OrderType::Limit)
        .trader_id(peer.private.emitter.trader_id())
        .strategy_id(peer.strategy_id)
        .instrument_id(peer.instrument_id)
        .client_order_id(client_id)
        .side(OrderSide::Sell)
        .quantity(Quantity::from(qty))
        .price(Price::from("0.600000"))
        .build();
    desk.cache
        .borrow_mut()
        .add_order(order.clone(), None, Some(route.client_id()), false)
        .expect("register sell");
    let submitted = OrderEventAny::Submitted(OrderSubmitted::new(
        order.trader_id(),
        order.strategy_id(),
        peer.instrument_id,
        client_id,
        peer.account_id,
        UUID4::new(),
        UnixNanos::from(1),
        UnixNanos::from(1),
    ));
    desk.process(&submitted);
    order.apply(submitted).expect("sell submitted");
    let accepted = OrderEventAny::Accepted(OrderAccepted::new(
        order.trader_id(),
        order.strategy_id(),
        peer.instrument_id,
        client_id,
        venue.into(),
        peer.account_id,
        UUID4::new(),
        UnixNanos::from(2),
        UnixNanos::from(2),
        false,
    ));
    desk.process(&accepted);
}

fn piece6_flat_quantities(desk: &Piece6Desk, client: &str) -> (Decimal, Decimal) {
    let cache = desk.cache.borrow();
    let order = cache.order(&ClientOrderId::from(client)).expect(client);
    (
        order.filled_qty().as_decimal(),
        order.leaves_qty().as_decimal(),
    )
}

#[derive(Debug)]
struct Piece6FlatCash {
    finish: RecoveryOutcome,
    due: bool,
    floor: Option<UnixNanos>,
    window_before: UnixNanos,
    window_after: UnixNanos,
    fills: usize,
}

/// One prepared collection and the Cash decision that belongs to it.
async fn piece6_flat_cash(
    peer: &mut ProofPeer,
    desk: &Piece6Desk,
    label: &str,
) -> Result<Piece6FlatCash, String> {
    piece6_flat_cash_for(peer, desk, label, None).await
}

async fn piece6_flat_cash_for(
    peer: &mut ProofPeer,
    desk: &Piece6Desk,
    label: &str,
    scope: Option<Vec<InstrumentId>>,
) -> Result<Piece6FlatCash, String> {
    let result = recover_socket_for(peer, scope).await;
    let emitted = piece6_split(piece6_take(peer));
    let Err(error) = result else {
        let outcome = result.expect("outcome");
        let pass = piece6_pass(peer, outcome);

        for event in emitted
            .updates
            .iter()
            .chain(emitted.fills.iter())
            .chain(emitted.cancels.iter())
        {
            desk.process(event);
        }
        let account = emitted.account.unwrap_or_else(|| panic!("{label} cash"));
        let window_before = peer.private.state.lock().expect("private state").start;
        let finish = piece6_open_cash(peer, &desk.portfolio, &account, pass.targets);
        piece6_same_pass(peer, &pass);
        let row = piece6_row(&piece6_registry(peer), peer.client_id, peer.trade_id);
        let window_after = peer.private.state.lock().expect("private state").start;
        return Ok(Piece6FlatCash {
            finish,
            due: row.verification,
            floor: row.floor,
            window_before,
            window_after,
            fills: emitted.fills.len(),
        });
    };
    let text = format!("{error:#}");
    peer.private.note_recovery_error(&error);
    assert!(
        emitted.account.is_none(),
        "{label} must not invent a Cash decision"
    );
    Err(text)
}

fn piece6_assert_flat_book(peer: &ProofPeer, desk: &Piece6Desk, raw_each: usize, raw_total: usize) {
    let (buy_filled, buy_leaves) = piece6_flat_quantities(desk, CLIENT);
    let (sell_filled, sell_leaves) = piece6_flat_quantities(desk, "client-b");
    assert!(
        piece6_norm(buy_filled) == piece6_norm(Decimal::from(2)),
        "buy filled {buy_filled}"
    );
    assert!(
        piece6_norm(buy_leaves) == piece6_norm(Decimal::ONE),
        "buy leaves {buy_leaves}"
    );
    assert!(
        piece6_norm(sell_filled) == piece6_norm(Decimal::from(2)),
        "sell filled {sell_filled}"
    );
    assert!(
        piece6_norm(sell_leaves) == piece6_norm(Decimal::ONE),
        "sell leaves {sell_leaves}"
    );
    let net: Decimal = desk
        .cache
        .borrow()
        .positions_open(
            None,
            Some(&peer.instrument_id),
            None,
            Some(&peer.account_id),
            None,
        )
        .iter()
        .map(|position| position.signed_decimal_qty())
        .sum();
    assert!(piece6_norm(net) == piece6_norm(Decimal::ZERO), "net {net}");
    assert!(
        piece6_locked(peer) == Decimal::new(30_002, 4),
        "locked {}",
        piece6_locked(peer)
    );
    assert_eq!(
        desk.manager(TradeId::from(TRADE)),
        raw_each,
        "buy raw fills"
    );
    assert_eq!(
        desk.manager(TradeId::from("trade-b")),
        raw_each,
        "sell raw fills"
    );
    assert_eq!(desk.manager_total(), raw_total, "no extra raw fill");
}

async fn piece6_flat_fixture() -> (ProofPeer, Piece6Desk, Piece6Watches) {
    piece6_bind_flat(ProofPeer::open_book("3.00", "2.00", "1.00").await, "3.00").await
}

async fn piece6_bind_flat(
    mut peer: ProofPeer,
    qty: &str,
) -> (ProofPeer, Piece6Desk, Piece6Watches) {
    settle_socket(&mut peer).await;
    zero_position_economics(&peer);
    let (desk, client) = piece6_route(&peer, qty);
    piece6_accept_sell(&desk, &client, &peer, "client-b", "order-b", qty);
    {
        let mut books = peer.books.lock().expect("books");
        let mut sell_order = books.orders["orders"][0].clone();
        sell_order["client_order_id"] = "client-b".into();
        sell_order["order_id"] = "order-b".into();
        sell_order["outcome_side"] = "no".into();
        sell_order["book_side"] = "ask".into();
        books.orders["orders"]
            .as_array_mut()
            .expect("orders")
            .push(sell_order);
        let mut sell_fill = books.fills["fills"][0].clone();
        sell_fill["order_id"] = "order-b".into();
        sell_fill["fill_id"] = "trade-b".into();
        sell_fill["trade_id"] = "trade-b".into();
        sell_fill["outcome_side"] = "no".into();
        sell_fill["book_side"] = "ask".into();
        sell_fill["created_time"] = "2026-10-17T03:31:31Z".into();
        books.fills["fills"]
            .as_array_mut()
            .expect("fills")
            .push(sell_fill);
        books.positions["market_positions"][0]["position_fp"] = "0.00".into();
    }
    client.restore_cache().expect("same client restore");
    piece6_arm(&mut peer);
    (peer, desk, client)
}

/// Flat omission stays closed. An explicit zero on that collection's Cash opens.
///
/// Two accepted size-three orders, opposite fills of two. The disputed buy time
/// keeps verification and the original floor. A later exact collection with no
/// position row cannot clear it. The same collection with a reported zero can.
/// A wrong net errors before Cash. An undisputed flat history needs no new row.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn piece6_flat_omission_does_not_clear_without_an_explicit_zero() {
    let (mut peer, desk, client) = piece6_flat_fixture().await;
    let floor = piece6_ns("2026-10-17T03:31:30Z");
    assert_eq!(floor.as_u64(), 1_792_207_890_000_000_000);

    let opened = piece6_flat_cash(&mut peer, &desk, "P-flat")
        .await
        .expect("P cash");
    assert!(
        is_complete(&opened.finish),
        "explicit zero grants on P Cash: {:?}",
        opened.finish
    );
    assert!(!opened.due, "P clears verification");
    assert!(opened.floor.is_none(), "P clears the floor");
    assert_ne!(
        opened.window_before, opened.window_after,
        "P moves the window"
    );
    assert!(piece6_ready(&peer).load(Ordering::Acquire), "P ready");
    assert!(piece6_connected(&client), "P passive admission");
    assert_eq!(opened.fills, 2, "one raw fill for each order");
    piece6_assert_flat_book(&peer, &desk, 1, 2);
    let economics = piece6_installed(&peer);

    client.restore_cache().expect("same client restore");
    peer.books.lock().expect("books").fills["fills"][0]["created_time"] =
        "2026-10-17T03:31:30.000000001Z".into();
    let contrary = piece6_flat_cash(&mut peer, &desk, "Q-contrary")
        .await
        .expect("Q cash");
    assert!(
        !is_complete(&contrary.finish),
        "Q stays closed: {:?}",
        contrary.finish
    );
    assert!(contrary.due, "Q leaves verification due");
    assert_eq!(contrary.floor, Some(floor), "Q keeps the original floor");
    assert_eq!(
        contrary.window_before, contrary.window_after,
        "Q does not advance the window"
    );
    assert!(
        !piece6_ready(&peer).load(Ordering::Acquire),
        "Q ready stays closed"
    );
    assert!(!piece6_connected(&client), "Q admission stays closed");
    assert_eq!(contrary.fills, 0, "Q adds no fill");
    piece6_assert_flat_book(&peer, &desk, 1, 2);

    peer.books.lock().expect("books").positions["market_positions"][0]["position_fp"] =
        "1.00".into();
    let wrong = piece6_flat_cash(&mut peer, &desk, "wrong-opening")
        .await
        .expect_err("wrong opening");
    assert!(
        wrong.contains("position cycle lacks cached opening authority"),
        "wrong opening: {wrong}"
    );
    let wrong_row = piece6_row(&piece6_registry(&peer), peer.client_id, peer.trade_id);
    assert!(
        wrong_row.verification,
        "wrong opening leaves verification due"
    );
    assert_eq!(
        wrong_row.floor,
        Some(floor),
        "wrong opening keeps the floor"
    );
    assert!(!piece6_ready(&peer).load(Ordering::Acquire));
    piece6_assert_flat_book(&peer, &desk, 1, 2);

    let saved_position = {
        let mut books = peer.books.lock().expect("books");
        books.fills["fills"][0]["created_time"] = "2026-10-17T03:31:30Z".into();
        let saved = books.positions["market_positions"][0].clone();
        books.positions["market_positions"] = serde_json::json!([]);
        saved
    };
    let omitted = piece6_flat_cash(&mut peer, &desk, "R-no-opening")
        .await
        .expect("R cash");
    assert!(
        !is_complete(&omitted.finish),
        "omitted opening stays Incomplete: {:?}",
        omitted.finish
    );
    assert!(omitted.due, "omission leaves verification due");
    assert_eq!(omitted.floor, Some(floor), "omission keeps the floor");
    assert_eq!(
        omitted.window_before, omitted.window_after,
        "omission does not advance the window"
    );
    assert!(!piece6_ready(&peer).load(Ordering::Acquire));
    assert!(
        !piece6_connected(&client),
        "omission keeps admission closed"
    );
    assert_eq!(omitted.fills, 0, "omission adds no FIFO fill");
    piece6_assert_flat_book(&peer, &desk, 1, 2);
    assert_eq!(
        piece6_installed(&peer),
        economics,
        "omission preserves the installed economics"
    );

    let current = {
        let mut books = peer.books.lock().expect("books");
        let mut row = saved_position;
        row["position_fp"] = "0.00".into();
        let current = row["last_updated_ts"].clone();
        row["last_updated_ts"] = "2026-10-17T03:31:29Z".into();
        books.positions["market_positions"] = serde_json::json!([row]);
        current
    };
    let stale = piece6_flat_cash(&mut peer, &desk, "S-stale-zero").await.unwrap();
    assert!(!is_complete(&stale.finish) && stale.due);
    assert_eq!(stale.floor, Some(floor));
    assert_eq!(stale.fills, 0);
    assert_eq!(piece6_installed(&peer), economics);
    peer.books.lock().unwrap().positions["market_positions"][0]["last_updated_ts"] = current;
    let explicit = piece6_flat_cash(&mut peer, &desk, "S-explicit-zero")
        .await
        .expect("S cash");
    assert!(
        is_complete(&explicit.finish),
        "explicit zero opens on its own Cash: {:?}",
        explicit.finish
    );
    assert!(!explicit.due, "explicit zero clears verification");
    assert!(explicit.floor.is_none(), "explicit zero clears the floor");
    assert_ne!(
        explicit.window_before, explicit.window_after,
        "explicit zero moves the window"
    );
    assert!(
        piece6_ready(&peer).load(Ordering::Acquire),
        "explicit zero ready"
    );
    assert!(piece6_connected(&client), "explicit zero passive admission");
    assert_eq!(explicit.fills, 0, "explicit zero adds no fill");
    piece6_assert_flat_book(&peer, &desk, 1, 2);

    peer.books.lock().expect("books").positions["market_positions"] = serde_json::json!([]);
    let clean = piece6_flat_cash(&mut peer, &desk, "clean-history")
        .await
        .expect("clean cash");
    assert!(
        is_complete(&clean.finish),
        "undisputed flat history stays eligible without a position row: {:?}",
        clean.finish
    );
    assert!(!clean.due);
    assert!(piece6_ready(&peer).load(Ordering::Acquire));
    assert!(piece6_connected(&client));
    assert_eq!(clean.fills, 0);
    piece6_assert_flat_book(&peer, &desk, 1, 2);
    drop(client);
    drop(desk);
    peer.shutdown().await;
}

/// These test-only reads run together while the driver owns the populated pass.
struct Piece6Decision<'a> {
    outcome: &'a RecoveryOutcome,
    rows: [Piece6Row; 2],
    raw_fills: usize,
    ready: bool,
    window: UnixNanos,
    first_terms: Option<UnixNanos>,
    open_market: bool,
    venue_debt: bool,
    application_debt: bool,
    hard_fault: bool,
    holds: [Option<Decimal>; 2],
    retry_offers: usize,
}

fn piece6_decision<'a>(
    peer: &ProofPeer,
    desk: &Piece6Desk,
    outcome: &'a RecoveryOutcome,
) -> Piece6Decision<'a> {
    let state = peer.private.state.lock().unwrap();
    let registry = state.registry.lock().unwrap();
    let rows = [
        (peer.client_id, peer.trade_id),
        ("client-b".into(), "trade-b".into()),
    ]
    .map(|(order, trade)| read_piece6_row(&registry, order, trade));
    let (venue_debt, application_debt) = registry.recovery_debt();
    Piece6Decision {
        outcome,
        rows,
        raw_fills: desk.manager_total(),
        ready: peer.private.ready.load(Ordering::Acquire),
        window: state.start,
        first_terms: registry
            .expectation(peer.client_id, peer.trade_id)
            .map(|terms| terms.ts_event),
        open_market: registry
            .open_fill_instruments()
            .contains(&peer.instrument_id),
        venue_debt,
        application_debt,
        hard_fault: registry.hard_trade_fault().is_some(),
        holds: [peer.client_id, "client-b".into()].map(|id| state.ledger.client_reservation(id)),
        retry_offers: state.last_retry_offers(),
    }
}

fn piece6_assert_unsent_row(row: &Piece6Row, t: UnixNanos) {
    assert_eq!(row.state, Some(ApplicationState::Noticed));
    assert_eq!(row.lookback, Some(t));
    assert!(row.attempt.is_none() && row.proof.is_none());

    assert!(row.deferred.is_none() && row.conflicted.is_none());
    assert!(!row.verification && !row.retry);
}

fn piece6_assert_unsent_decision(decision: &Piece6Decision<'_>, t: UnixNanos) {
    assert!(matches!(decision.outcome, RecoveryOutcome::Incomplete(_)));
    piece6_assert_unsent_row(&decision.rows[0], t);
    assert_eq!(decision.first_terms, Some(t));
    assert_eq!(decision.rows[0].floor, Some(t));
    assert!(decision.open_market && decision.venue_debt && decision.application_debt);
    assert!(!decision.ready && !decision.hard_fault);
    assert_eq!(decision.holds[0], Some(Decimal::new(180, 2)));
    assert_eq!(decision.window, t);
    assert_eq!(decision.raw_fills, 0);
    assert_eq!(decision.retry_offers, 0);
}

/// Acceptance 8A–F and F65. The same owned fill survives an opening error and a REST omission.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn piece6_unsent_owned_fill_recollects_on_released_tick() {
    use nautilus_common::{clients::ExecutionClient, messages::ExecutionReport};

    let mut peer = ProofPeer::open_book("3.00", "0.00", "3.00").await;
    piece6_clear_fills(&peer);
    zero_position_economics(&peer);
    let desk = Piece6Desk::new(&peer);
    let client = Piece6Watches::new(&peer, Rc::clone(&desk.cache));
    client.register_on(&desk.engine);
    piece6_accept_through_engine(&desk, client.client_id(), &peer, "3.00", true);
    client.install_fill_watch();
    client.install_account_watch();
    client
        .restore_cache()
        .expect("restore the resting post-only order");
    let registry = piece6_registry(&peer);
    client.attach_ready(&registry);
    piece6_arm(&mut peer);
    assert!(desk.strategy_running());
    let ready = piece6_ready(&peer);
    assert!(Arc::ptr_eq(&ready, &client.client.borrow().ready));
    assert_eq!(
        piece6_private(&peer),
        (Decimal::ZERO, Decimal::from(3), Decimal::ZERO)
    );
    assert!(
        peer.private.state.lock().unwrap().orders[&peer.client_id]
            .order
            .is_post_only()
    );

    let clean = recover_socket(&mut peer).await;
    let clean = piece6_pass(&peer, clean);
    assert!(matches!(clean.outcome, RecoveryOutcome::Incomplete(_)));
    let initial = piece6_split(piece6_take(&mut peer));
    assert!(initial.fills.is_empty() && initial.updates.is_empty() && initial.cancels.is_empty());
    let cash = initial.account.expect("initial Cash");
    let opened = piece6_open_cash(&mut peer, &desk.portfolio, &cash, clean.targets);
    let grant = piece6_decision(&peer, &desk, &opened);
    assert!(is_complete(grant.outcome));
    assert!(is_complete(&opened));
    assert!(grant.ready && piece6_connected(&client));
    assert_eq!(grant.rows[0].state, None);
    assert_eq!(grant.raw_fills, 0);
    assert!(grant.window > clean.window);
    assert!(peer.requests.try_recv().is_err());

    // Put T exactly on the successful window boundary so the refreshed read must be inclusive
    let t = grant.window;
    let wire_time = piece6_iso(t);
    let resting = peer.books.lock().unwrap().orders.clone();
    let (id, trade) = (peer.client_id, peer.trade_id);
    piece6_set_book(&peer, "3.00", "1.00", "2.00", "0.00");
    peer.push_fill(TRADE, "1.00", &wire_time);
    let exact_fills = {
        let mut books = peer.books.lock().unwrap();
        books.orders["orders"][0]["last_update_time"] = wire_time.clone().into();
        books.fills["fills"][0]["is_taker"] = false.into();
        books.fills.clone()
    };
    let prepared = peer
        .private
        .prepare_pass(&mut peer.ws_events, &mut peer.requests, &peer.refresh_again)
        .await
        .expect("the partial row is valid during preparation");
    assert!(
        !ready.load(Ordering::Acquire),
        "first ownership revokes before apply_collected"
    );
    assert!(!piece6_connected(&client));
    assert_eq!(desk.manager_total(), 0);
    assert!(piece6_take(&mut peer).is_empty());
    let terms = super::super::fill_registry::FillTerms {
        quantity: Quantity::from("1.00"),
        liquidity_side: nautilus_model::enums::LiquiditySide::Maker,
        ..piece6_full_terms(&peer, t)
    };
    assert_eq!(
        prepared.plans[0].fill_sources().collect::<Vec<_>>(),
        [((id, trade), terms)]
    );

    let error = peer
        .private
        .apply_collected(&mut peer.ws_events, prepared, &peer.refresh_again)
        .await
        .expect_err("lagged zero contradicts the installed opening before dispatch");
    assert!(opening_cycle_conflict(&error), "{error:#}");
    piece6_revoke_opening(&peer, &client, &error, t);
    {
        let registry = registry.lock().unwrap();
        piece6_assert_unsent_row(&read_piece6_row(&registry, id, trade), t);
        assert_eq!(
            registry.owned_report_client(Some(id), trade, terms),
            Some(id)
        );
        assert_eq!(registry.expectation(id, trade), Some(terms));
        assert!(registry.rest_rows().is_empty());
        assert!(registry.notices().is_empty());
        assert_eq!(registry.obligation_floor(), Some(t));
        assert!(
            registry
                .open_fill_instruments()
                .contains(&peer.instrument_id)
        );
        assert!(registry.hard_trade_fault().is_none());
    }
    assert_eq!(piece6_dispatch(&peer).1, 0);
    assert_eq!(desk.manager_total(), 0);
    assert!(piece6_take(&mut peer).is_empty());
    assert!(
        peer.requests.try_recv().is_err(),
        "first ownership revokes readiness without queuing a wake"
    );

    peer.books.lock().unwrap().orders = resting;
    piece6_clear_fills(&peer);
    let omitted = piece6_recover_result(&mut peer)
        .await
        .expect("current fill-free pass");
    let omitted = piece6_pass(&peer, omitted);
    piece6_assert_unsent_decision(&piece6_decision(&peer, &desk, &omitted.outcome), t);
    assert_eq!(piece6_dispatch(&peer), (vec![id], 0));
    assert_eq!(
        piece6_private(&peer),
        (Decimal::ZERO, Decimal::from(3), Decimal::ZERO)
    );
    assert!(!piece6_connected(&client));
    let retained = finish_socket(&mut peer);
    assert!(!is_complete(&retained));
    piece6_assert_unsent_decision(&piece6_decision(&peer, &desk, &retained), t);
    piece6_same_pass(&peer, &omitted);
    let empty = piece6_split(piece6_take(&mut peer));
    assert!(empty.fills.is_empty() && empty.updates.is_empty() && empty.cancels.is_empty());
    let cash = empty.account.expect("fill-free pass Cash");
    let due = piece6_open_cash(&mut peer, &desk.portfolio, &cash, omitted.targets);
    assert!(!is_complete(&due));
    piece6_assert_unsent_decision(&piece6_decision(&peer, &desk, &due), t);
    piece6_same_pass(&peer, &omitted);
    assert!(!piece6_connected(&client));
    {
        let state = peer.private.state.lock().unwrap();
        assert!(state.owner_account_ready());
        assert!(state.capture_guards().is_empty() && state.mutations.is_empty());
        assert!(!state.barrier.lock().unwrap().is_blocked());
        assert_eq!(state.epoch, peer.ws.connection_epoch());
    }

    // Use the run loop's Tick decision after consuming the real matching Cash wake
    assert!(
        peer.requests.try_recv().is_err(),
        "no independent Refresh drives this read"
    );
    assert!(!peer.refresh_again.load(Ordering::Acquire));
    piece6_set_book(&peer, "3.00", "1.00", "2.00", "1.00");
    piece6_set_times(&peer, &wire_time);
    peer.books.lock().unwrap().fills = exact_fills;
    assert!(peer.ws.is_active() && peer.private.reevaluate());
    let sufficient = recover_socket(&mut peer).await;
    let sufficient = piece6_pass(&peer, sufficient);
    assert_eq!(piece6_dispatch(&peer), (vec![id], 0));
    {
        let targets = peer.http_targets.lock().unwrap();
        let min = query_min_ts(&targets[omitted.targets..], "/portfolio/fills").unwrap();
        assert!(min <= i64::try_from(t.as_u64() / 1_000_000_000).unwrap());
    }
    let pending = piece6_decision(&peer, &desk, &sufficient.outcome);
    assert!(matches!(pending.outcome, RecoveryOutcome::Incomplete(_)));
    assert_eq!(pending.rows[0].state, Some(ApplicationState::Pending));
    assert!(!pending.venue_debt && pending.application_debt && !pending.hard_fault);

    assert_eq!(pending.rows[0].floor, Some(t));
    assert!(!pending.ready && !piece6_connected(&client));
    assert_eq!(pending.raw_fills, 0);
    assert_eq!(pending.window, t);
    let waiting = finish_socket(&mut peer);
    assert!(!is_complete(&waiting));
    piece6_same_pass(&peer, &sufficient);

    let mut original = piece6_split(piece6_take(&mut peer));
    assert!(original.updates.is_empty() && original.cancels.is_empty());
    assert_eq!(original.fills.len(), 1);
    let fill = original.fills.pop().unwrap();
    let OrderEventAny::Filled(event) = &fill else {
        unreachable!()
    };
    assert_eq!(
        (event.client_order_id, event.trade_id, event.account_id),
        (id, trade, peer.account_id)
    );
    assert_eq!(event.venue_order_id, terms.venue_order_id);
    assert_eq!(event.ts_event, t);
    assert_eq!(pending.rows[0].attempt, Some(event.event_id));
    desk.process(&fill);
    assert_eq!(desk.manager_records(trade), [(id, event.event_id)]);
    let applied = piece6_decision(&peer, &desk, &sufficient.outcome);
    assert_eq!(applied.raw_fills, 1);
    assert_eq!(applied.rows[0].state, Some(ApplicationState::Accepted));

    assert!(!applied.ready && !applied.hard_fault && !applied.rows[0].retry);
    assert!(!piece6_connected(&client));

    let cash = original.account.expect("sufficient pass Cash");
    assert_eq!(cash.account_id, peer.account_id);
    let settled = piece6_open_cash(&mut peer, &desk.portfolio, &cash, sufficient.targets);
    let complete = piece6_decision(&peer, &desk, &settled);
    assert!(is_complete(complete.outcome));
    assert!(is_complete(&settled));
    piece6_same_pass(&peer, &sufficient);
    assert_eq!(complete.raw_fills, 1);
    assert_eq!(complete.rows[0].state, Some(ApplicationState::Accepted));

    assert!(complete.rows[0].floor.is_none() && complete.window > t);
    assert!(!complete.open_market && !complete.venue_debt && !complete.application_debt);
    assert!(!complete.hard_fault && !complete.rows[0].retry);
    assert_eq!(complete.retry_offers, 0);
    assert!(complete.ready && piece6_connected(&client));
    assert!(piece6_take(&mut peer).is_empty());
    let settled_book = piece6_cache(&desk.cache, &id, trade, &peer.instrument_id);

    // Acceptance 8F–G. The report route actually returns the replay after the window advances
    assert!(peer.requests.try_recv().is_err());
    let mut reports = client
        .client
        .borrow()
        .generate_fill_reports(fill_reports_command(&peer))
        .await
        .expect("exact report replay");
    assert_eq!(reports.len(), 1);
    let report = reports.pop().unwrap();
    assert_eq!(report.trade_id, trade);
    assert_eq!(super::super::context::terms_of(&report), terms);
    desk.engine
        .borrow_mut()
        .reconcile_execution_report(&ExecutionReport::Fill(Box::new(report)));
    assert!(peer.requests.try_recv().is_err());
    assert!(piece6_take(&mut peer).is_empty());
    let replayed = piece6_decision(&peer, &desk, &settled);
    assert_eq!(replayed.rows[0].state, Some(ApplicationState::Accepted));
    assert_eq!(replayed.raw_fills, 1);
    assert_eq!(replayed.rows[0].floor, None);
    assert!(!replayed.venue_debt && !replayed.application_debt && !replayed.hard_fault);
    assert_eq!(replayed.retry_offers, 0);
    assert!(replayed.ready && piece6_connected(&client));
    let replayed_book = piece6_cache(&desk.cache, &id, trade, &peer.instrument_id);
    for book in [settled_book, replayed_book] {
        assert_eq!(book.trades, [trade]);
        assert_eq!(book.fee, Decimal::new(1, 4));
        assert_eq!(
            (book.filled, book.leaves, book.position),
            (Decimal::ONE, Decimal::TWO, Decimal::ONE)
        );
        assert_eq!(book.ts_event, Some(t));
    }
    drop(client);
    drop(desk);
    peer.shutdown().await;
}

/// Acceptance 8G. The engine claims the same external order before its unsent row is attributed.
#[rstest]
#[case::claimed(true)]
#[case::unclaimed(false)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn piece6_unsent_external_fill_debt_follows_claim(#[case] claim: bool) {
    let mut peer = ProofPeer::open_book("3.00", "0.00", "3.00").await;
    peer.private.state = Arc::new(Mutex::new(PrivateState::new()));
    peer.private.instruments.insert(peer.instrument_id);
    crate::execution::account::fixtures::seed_total(
        &mut peer.private.state.lock().unwrap().ledger,
        Decimal::from(100),
        UnixNanos::from(BALANCE_VENUE_NANOS),
    )
    .unwrap();
    piece6_clear_fills(&peer);
    zero_position_economics(&peer);
    let desk = Piece6Desk::new(&peer);
    let client = Piece6Watches::new(&peer, Rc::clone(&desk.cache));
    client.register_on(&desk.engine);
    if claim {
        desk.engine
            .borrow_mut()
            .register_external_order_claims(peer.strategy_id, &HashSet::from([peer.instrument_id]))
            .unwrap();
    }
    let registry = piece6_registry(&peer);
    client.attach_ready(&registry);
    client.install_fill_watch();
    client.install_account_watch();
    piece6_arm(&mut peer);

    let resting = recover_socket(&mut peer).await;
    assert!(matches!(resting, RecoveryOutcome::Incomplete(_)));
    let resting_events = piece6_take(&mut peer);
    assert!(!desk.cache.borrow().order_exists(&peer.client_id));
    let t = get_atomic_clock_realtime().get_time_ns();
    piece6_set_times(&peer, &piece6_iso(t));
    let (id, trade) = (peer.client_id, peer.trade_id);
    piece6_set_book(&peer, "3.00", "1.00", "2.00", "1.00");
    peer.push_fill(TRADE, "1.00", &piece6_iso(t));
    peer.private
        .prepare_pass(&mut peer.ws_events, &mut peer.requests, &peer.refresh_again)
        .await
        .expect("prepare the external row without offering it");
    let terms = super::super::fill_registry::FillTerms {
        quantity: Quantity::from("1.00"),
        ..piece6_full_terms(&peer, t)
    };
    {
        let registry = registry.lock().unwrap();
        piece6_assert_unsent_row(&read_piece6_row(&registry, id, trade), t);
        assert_eq!(registry.owned_report_client(Some(id), trade, terms), None);
        assert_eq!(registry.recovery_debt(), (false, false));
        assert_eq!(registry.obligation_floor(), None);
    }
    assert!(piece6_take(&mut peer).is_empty());
    let (cash, refreshes) = piece6_reconcile_fifo(&mut peer, &desk, resting_events, 0);
    assert!(cash.is_some());
    assert_eq!(refreshes, 0);
    let venue = VenueOrderId::from(VENUE_ORDER);
    {
        let cache = desk.cache.borrow();
        let order = cache
            .order_ref(&id)
            .expect("engine reconciled the resting order");
        assert_eq!(
            order.strategy_id(),
            if claim {
                peer.strategy_id
            } else {
                StrategyId::external()
            }
        );
        assert_eq!(cache.client_order_id(&venue), Some(&id));
        assert_eq!(cache.venue_order_id(&id), Some(&venue));
        assert_eq!(cache.client_id(&id), Some(&client.client_id()));
    }
    run_fill_report(&client.client.borrow(), &peer, false)
        .await
        .unwrap();
    if !claim {
        // An unclaimed report may leave raw intake. Consume it at the usual worker boundary
        peer.private
            .prepare_pass(&mut peer.ws_events, &mut peer.requests, &peer.refresh_again)
            .await
            .expect("rebind the unclaimed raw intake");
    }
    let registry = registry.lock().unwrap();
    piece6_assert_unsent_row(&read_piece6_row(&registry, id, trade), t);
    assert_eq!(registry.expectation(id, trade), Some(terms));
    assert_eq!(
        registry.owned_report_client(Some(id), trade, terms),
        claim.then_some(id)
    );
    assert_eq!(registry.recovery_debt(), (claim, claim));
    assert_eq!(registry.obligation_floor(), claim.then_some(t));
    assert_eq!(
        registry
            .open_fill_instruments()
            .contains(&peer.instrument_id),
        claim
    );
    assert!(registry.rest_rows().is_empty());
    assert!(registry.hard_trade_fault().is_none());
    assert_eq!(desk.manager_total(), 0);
    drop(registry);
    drop(client);
    drop(desk);
    peer.shutdown().await;
}

async fn piece6_external_flat_fixture(claim: bool) -> (ProofPeer, Piece6Desk, Piece6Watches) {
    let mut peer = ProofPeer::open_book("3.00", "2.00", "1.00").await;
    settle_socket(&mut peer).await;
    peer.private.state = Arc::new(Mutex::new(PrivateState::new()));
    peer.private.instruments.insert(peer.instrument_id);
    crate::execution::account::fixtures::seed_total(
        &mut peer.private.state.lock().unwrap().ledger,
        Decimal::from(100),
        UnixNanos::from(BALANCE_VENUE_NANOS),
    )
    .unwrap();
    zero_position_economics(&peer);
    {
        let mut books = peer.books.lock().unwrap();
        let mut sell_order = books.orders["orders"][0].clone();
        sell_order["client_order_id"] = "client-b".into();
        sell_order["order_id"] = "order-b".into();
        sell_order["outcome_side"] = "no".into();
        sell_order["book_side"] = "ask".into();
        books.orders["orders"]
            .as_array_mut()
            .unwrap()
            .push(sell_order);
        let mut sell_fill = books.fills["fills"][0].clone();
        sell_fill["order_id"] = "order-b".into();
        sell_fill["fill_id"] = "trade-b".into();
        sell_fill["trade_id"] = "trade-b".into();
        sell_fill["outcome_side"] = "no".into();
        sell_fill["book_side"] = "ask".into();
        sell_fill["created_time"] = "2026-10-17T03:31:31Z".into();
        books.fills["fills"].as_array_mut().unwrap().push(sell_fill);
        books.positions["market_positions"][0]["position_fp"] = "0.00".into();
    }
    let desk = Piece6Desk::new(&peer);
    let client = Piece6Watches::new(&peer, Rc::clone(&desk.cache));
    client.register_on(&desk.engine);
    if claim {
        desk.engine
            .borrow_mut()
            .register_external_order_claims(peer.strategy_id, &HashSet::from([peer.instrument_id]))
            .unwrap();
    }
    client.attach_ready(&piece6_registry(&peer));
    client.install_fill_watch();
    client.install_account_watch();
    piece6_arm(&mut peer);
    (peer, desk, client)
}

fn piece6_assert_external_route(peer: &ProofPeer, desk: &Piece6Desk, strategy: StrategyId) {
    let cache = desk.cache.borrow();
    let state = peer.private.state.lock().unwrap();
    for (id, venue) in [
        (peer.client_id, VenueOrderId::from(VENUE_ORDER)),
        ("client-b".into(), "order-b".into()),
    ] {
        assert_eq!(cache.order_ref(&id).unwrap().strategy_id(), strategy);
        assert_eq!(cache.client_id(&id), Some(&"KALSHI".into()));
        assert_eq!(cache.venue_order_id(&id), Some(&venue));
        assert_eq!(cache.client_order_id(&venue), Some(&id));
        assert!(state.orders[&id].order.strategy_id().is_external());
    }
}

/// Service any real Application wake raised synchronously by reconciliation.
/// Return the queued Cash and the real Refresh triggers consumed for the next collection.
fn piece6_reconcile_fifo(
    peer: &mut ProofPeer,
    desk: &Piece6Desk,
    fifo: Vec<nautilus_common::messages::ExecutionEvent>,
    expected_fills: usize,
) -> (Option<AccountState>, usize) {
    use nautilus_common::messages::{ExecutionEvent, ExecutionReport};

    let runtime = tokio::runtime::Handle::current();
    let (done, mut delivered) = tokio::sync::oneshot::channel();
    let (private, events, requests) = (&peer.private, &mut peer.ws_events, &mut peer.requests);
    let mut account = None;
    let mut fills = 0;
    let (decisions, refreshes) = std::thread::scope(|scope| {
        let worker = scope.spawn(|| {
            runtime.block_on(async {
                let mut decisions = Vec::new();
                let mut refreshes = 0;
                loop {
                    tokio::select! {
                        biased;
                        command = requests.recv() => {
                            match command.expect("worker command sender") {
                                PrivateStreamCommand::Application | PrivateStreamCommand::AccountObserved => {

                                    decisions.push(private.observe_recovery(events));
                                }
                                PrivateStreamCommand::Refresh => refreshes += 1,
                            }
                        }
                        _ = &mut delivered => break,
                    }
                }
                (decisions, refreshes)
            })
        });
        for event in fifo {
            assert!(account.is_none(), "Cash follows the execution reports");
            match event {
                ExecutionEvent::Report(report) => {
                    if let ExecutionReport::Fill(fill) = &report {
                        fills += 1;
                        assert_eq!(fill.account_id, peer.account_id);
                        assert_eq!(fill.instrument_id, peer.instrument_id);
                    }
                    desk.engine.borrow_mut().reconcile_execution_report(&report);
                }
                ExecutionEvent::Order(event) => desk.process(&event),
                ExecutionEvent::Account(cash) => account = Some(cash),
                other => panic!("unexpected recovery event {other:?}"),
            }
        }
        done.send(()).unwrap();
        worker.join().unwrap()
    });
    assert_eq!(fills, expected_fills);
    assert!(decisions.iter().all(|finish| !is_complete(&finish)));
    (account, refreshes)
}

fn piece6_assert_claim_holds(decision: &Piece6Decision<'_>) {
    assert_eq!(
        decision.holds,
        [Some(Decimal::new(6, 1)), Some(Decimal::new(4, 1))]
    );
    assert_eq!(decision.retry_offers, 0);
}

fn piece6_assert_claim_debt(decision: &Piece6Decision<'_>, t: UnixNanos, disputed: bool) {
    piece6_assert_claim_holds(decision);
    let row = &decision.rows[0];
    assert_eq!(decision.first_terms, Some(t));
    assert_eq!(row.lookback, Some(t));
    assert_eq!(row.verification, disputed);
    assert_eq!(row.floor, disputed.then_some(t));
    assert_eq!(decision.open_market, disputed);
    assert_eq!(decision.venue_debt, disputed);
    assert_eq!(decision.raw_fills, 2);
    for row in &decision.rows {
        assert_eq!(row.state, Some(ApplicationState::Accepted));
    }
}

#[rstest]
#[case::ordinary_mass_exact(false, 0)]
#[case::ordinary_mass_changed(false, 1)]
#[case::mass_ordinary_exact(true, 0)]
#[case::mass_ordinary_changed(true, 100_000_000)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn piece6_claimed_pending_reports_keep_debt(#[case] mass_first: bool, #[case] shift: u64) {
    use nautilus_common::messages::{ExecutionEvent, ExecutionReport};

    let (mut peer, desk, client) = piece6_external_flat_fixture(true).await;
    let registry = piece6_registry(&peer);
    let t = piece6_ns("2026-10-17T03:31:30Z");
    let changed = shift != 0;
    let (filled_orders, exact_fills) = {
        let mut books = peer.books.lock().unwrap();
        let orders = books.orders.clone();
        let fills = books.fills.clone();
        books.fills["fills"] = serde_json::json!([]);
        for order in books.orders["orders"].as_array_mut().unwrap() {
            order["last_update_time"] = "2026-10-17T03:31:10Z".into();
            order["fill_count_fp"] = "0.00".into();
            order["remaining_count_fp"] = "3.00".into();
        }
        (orders, fills)
    };
    assert!(matches!(
        recover_socket(&mut peer).await,
        RecoveryOutcome::Incomplete(_)
    ));
    let fifo = piece6_take(&mut peer);
    let (cash, refreshes) = piece6_reconcile_fifo(&mut peer, &desk, fifo, 0);
    assert_eq!(refreshes, 0);
    let cash = cash.unwrap();
    let targets = http_len(&peer);
    let setup = piece6_open_cash(&mut peer, &desk.portfolio, &cash, targets);
    assert!(is_complete(&setup));
    assert!(piece6_connected(&client));
    piece6_assert_external_route(&peer, &desk, peer.strategy_id);

    {
        let mut books = peer.books.lock().unwrap();
        books.orders = filled_orders;
        books.fills = exact_fills.clone();
    }
    run_fill_report(&client.client.borrow(), &peer, true)
        .await
        .unwrap();
    {
        let registry = registry.lock().unwrap();
        let intake = registry.rest_rows();
        assert_eq!(intake.len(), 2);
        let terms = intake[&peer.trade_id].terms.unwrap();
        assert_eq!(terms.ts_event, t);
        assert_eq!(registry.state(peer.client_id, peer.trade_id), None);
        assert_eq!(
            registry.owned_report_client(Some(peer.client_id), peer.trade_id, terms),
            Some(peer.client_id)
        );
        assert_eq!(registry.obligation_floor(), Some(t));
    }
    assert!(!peer.requests.is_empty());
    piece6_consume_refresh(&mut peer).await;
    piece6_assert_report_cash(&mut peer, Decimal::from(3), Decimal::new(20_002, 4));
    let outcome = recover_socket(&mut peer).await;
    let fill_pass = piece6_pass(&peer, outcome);
    let before_reports = piece6_decision(&peer, &desk, &fill_pass.outcome);
    piece6_assert_claim_holds(&before_reports);
    assert!(matches!(
        before_reports.outcome,
        RecoveryOutcome::Incomplete(_)
    ));
    assert_eq!(before_reports.raw_fills, 0);
    assert!(!before_reports.ready && !piece6_connected(&client));
    assert_eq!(is_complete(&finish_socket(&mut peer)), false);
    piece6_same_pass(&peer, &fill_pass);
    let fifo = piece6_take(&mut peer);
    let reports: Vec<_> = fifo
        .iter()
        .filter_map(|event| match event {
            ExecutionEvent::Report(ExecutionReport::Fill(report)) => Some(report.as_ref().clone()),
            _ => None,
        })
        .collect();
    assert_eq!(reports.len(), 2);
    assert_eq!(reports[0].trade_id, peer.trade_id);
    assert_eq!(reports[0].ts_event, t);
    assert_eq!(reports[1].trade_id, TradeId::from("trade-b"));
    assert_eq!(reports[1].ts_event, piece6_ns("2026-10-17T03:31:31Z"));

    run_fill_report(&client.client.borrow(), &peer, mass_first)
        .await
        .unwrap();
    let different = piece6_iso(UnixNanos::from(t.as_u64() + shift));
    peer.push_fill(TRADE, "2.00", &different);
    run_fill_report(&client.client.borrow(), &peer, !mass_first)
        .await
        .unwrap();
    let held = piece6_decision(&peer, &desk, &fill_pass.outcome);
    piece6_assert_claim_holds(&held);
    assert!(matches!(held.outcome, RecoveryOutcome::Incomplete(_)));
    assert!(!held.ready && !piece6_connected(&client));
    assert_eq!(held.raw_fills, 0);
    assert_eq!(held.first_terms, Some(t));
    assert_eq!(held.rows[0].floor, Some(t));
    assert_eq!(held.rows[0].lookback, Some(t));
    assert_eq!(held.rows[0].verification, changed);
    for (row, queued) in held.rows.iter().zip(&before_reports.rows) {
        assert_eq!(row.state, Some(ApplicationState::Pending));
        assert_eq!(row.attempt, queued.attempt);
    }
    assert!(piece6_take(&mut peer).is_empty());

    let (original_cash, refreshes) = piece6_reconcile_fifo(&mut peer, &desk, fifo, 2);
    assert!(refreshes > 0);
    let accepted = piece6_decision(&peer, &desk, &fill_pass.outcome);
    piece6_assert_claim_debt(&accepted, t, changed);
    let old_cash = piece6_absent_wake(&mut peer, &desk.portfolio, &original_cash.unwrap());
    assert!(!is_complete(&old_cash));
    assert!(!piece6_connected(&client));
    piece6_clear_fills(&peer);

    let outcome = recover_socket(&mut peer).await;
    let pass = piece6_pass(&peer, outcome);
    let before = piece6_decision(&peer, &desk, &pass.outcome);
    piece6_assert_claim_debt(&before, t, changed);
    assert!(matches!(before.outcome, RecoveryOutcome::Incomplete(_)));
    assert!(!before.ready && !piece6_connected(&client));
    assert!(!is_complete(&finish_socket(&mut peer)));
    assert!(!piece6_connected(&client));
    let fifo = piece6_take(&mut peer);
    let (cash, _) = piece6_reconcile_fifo(&mut peer, &desk, fifo, 0);
    let cash = cash.unwrap();
    assert_eq!(cash.account_id, peer.account_id);
    let finish = piece6_open_cash(&mut peer, &desk.portfolio, &cash, pass.targets);
    piece6_same_pass(&peer, &pass);
    let after = piece6_decision(&peer, &desk, &finish);
    piece6_assert_claim_debt(&after, t, changed);
    assert!(piece6_take(&mut peer).is_empty());
    assert_eq!(is_complete(after.outcome), !changed);
    assert_eq!(after.ready, !changed);
    assert_eq!(piece6_connected(&client), !changed);
    assert_eq!(piece6_dispatch(&peer).1, 0);

    if changed {
        assert!(matches!(after.outcome, RecoveryOutcome::Incomplete(_)));
        assert!(!is_complete(&finish));
        assert_eq!(after.window, before.window);
        let mut repair = exact_fills.clone();
        repair["fills"].as_array_mut().unwrap().truncate(1);
        peer.books.lock().unwrap().fills = repair;
        let outcome = recover_socket(&mut peer).await;
        let repair = piece6_pass(&peer, outcome);

        let due = piece6_decision(&peer, &desk, &repair.outcome);
        piece6_assert_claim_debt(&due, t, false);
        assert!(matches!(due.outcome, RecoveryOutcome::Incomplete(_)));
        assert!(!due.ready && !piece6_connected(&client));
        assert!(piece6_dispatch(&peer).0.contains(&peer.client_id));
        let fifo = piece6_take(&mut peer);
        let (cash, _) = piece6_reconcile_fifo(&mut peer, &desk, fifo, 0);
        let cash = cash.unwrap();
        let opened = piece6_open_cash(&mut peer, &desk.portfolio, &cash, repair.targets);
        piece6_same_pass(&peer, &repair);
        let grant = piece6_decision(&peer, &desk, &opened);
        piece6_assert_claim_debt(&grant, t, false);
        assert!(is_complete(grant.outcome));
        assert!(is_complete(&opened));
        assert!(grant.ready && grant.window > due.window);
        assert!(piece6_connected(&client));
        assert!(piece6_take(&mut peer).is_empty());
    } else {
        assert!(is_complete(&finish));
        assert!(after.window > before.window);
    }

    peer.books.lock().unwrap().fills = exact_fills;
    run_fill_report(&client.client.borrow(), &peer, !mass_first)
        .await
        .unwrap();
    assert!(piece6_connected(&client));
    assert_eq!(registry.lock().unwrap().obligation_floor(), None);
    let shift = if mass_first { 100_000_000 } else { 1 };
    let contrary = piece6_iso(UnixNanos::from(t.as_u64() + shift));
    peer.push_fill(TRADE, "2.00", &contrary);
    run_fill_report(&client.client.borrow(), &peer, !mass_first)
        .await
        .unwrap();
    assert!(!piece6_ready(&peer).load(Ordering::Acquire));
    assert!(!piece6_connected(&client));
    assert_eq!(registry.lock().unwrap().obligation_floor(), Some(t));
    assert!(registry.lock().unwrap().hard_trade_fault().is_none());
    assert_eq!(piece6_dispatch(&peer).1, 0);
    assert!(piece6_take(&mut peer).is_empty());
    assert_eq!(
        piece6_hold_of(&peer, peer.client_id),
        Some(Decimal::new(6, 1))
    );
    assert_eq!(
        piece6_hold_of(&peer, "client-b".into()),
        Some(Decimal::new(4, 1))
    );
    piece6_assert_flat_book(&peer, &desk, 1, 2);

    for report in reports {
        let id = report.client_order_id.unwrap();
        let trade = report.trade_id;
        let cached = piece6_cache(&desk.cache, &id, trade, &peer.instrument_id);
        assert_eq!(cached.trades, vec![trade]);
        assert_eq!(cached.ts_event, Some(report.ts_event));
        assert_eq!(cached.fee, Decimal::new(1, 4));
        let published = desk.positive_ids(trade);
        assert_eq!(published.len(), 1);
        assert_eq!(desk.manager_records(trade), vec![(id, published[0])]);
        let cache = desk.cache.borrow();
        let order = cache.order_ref(&id).unwrap();
        assert!(order.events().iter().any(|event| {
            matches!(event, OrderEventAny::Filled(fill) if fill.trade_id == trade
                && fill.event_id == published[0] && fill.venue_order_id == report.venue_order_id)
        }));
    }
    drop(client);
    drop(desk);
    peer.shutdown().await;
}

#[rstest]
#[case::claimed(true)]
#[case::unclaimed(false)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn piece6_preliminary_reports_promote_existing_row(#[case] claim: bool) {
    use nautilus_common::messages::{ExecutionEvent, ExecutionReport};

    let (mut peer, desk, client) = piece6_external_flat_fixture(claim).await;
    let registry = piece6_registry(&peer);
    let t = piece6_ns("2026-10-17T03:31:30Z");
    let outcome = recover_socket(&mut peer).await;
    let pass = piece6_pass(&peer, outcome);
    let mut fifo = piece6_take(&mut peer);
    let (first_fill, terms) = fifo
        .iter()
        .enumerate()
        .find_map(|(i, event)| match event {
            ExecutionEvent::Report(ExecutionReport::Fill(report)) => {
                Some((i, super::super::context::terms_of(report)))
            }
            _ => None,
        })
        .unwrap();
    let held = piece6_decision(&peer, &desk, &pass.outcome);
    piece6_assert_claim_holds(&held);
    assert!(matches!(held.outcome, RecoveryOutcome::Incomplete(_)));
    assert_eq!(held.raw_fills, 0);
    assert_eq!(held.rows[0].state, Some(ApplicationState::Pending));

    assert!(!desk.cache.borrow().order_exists(&peer.client_id));
    let (id, trade) = (peer.client_id, peer.trade_id);
    let owner = |registry: &FillRegistry| registry.owned_report_client(Some(id), trade, terms);
    assert_eq!(owner(&registry.lock().unwrap()), None);
    let remaining = fifo.split_off(first_fill);
    let (cash, refreshes) = piece6_reconcile_fifo(&mut peer, &desk, fifo, 0);
    assert!(cash.is_none());
    assert_eq!(refreshes, 0);
    let strategy = if claim {
        peer.strategy_id
    } else {
        StrategyId::external()
    };
    piece6_assert_external_route(&peer, &desk, strategy);

    let shifted = piece6_iso(UnixNanos::from(t.as_u64() + 1));
    peer.push_fill(TRADE, "2.00", &shifted);
    run_fill_report(&client.client.borrow(), &peer, false)
        .await
        .unwrap();
    let attributed = piece6_decision(&peer, &desk, &pass.outcome);
    piece6_assert_claim_holds(&attributed);
    assert_eq!(attributed.rows[0].state, Some(ApplicationState::Pending));
    assert_eq!(attributed.rows[0].attempt, held.rows[0].attempt);
    assert_eq!(attributed.raw_fills, 0);
    assert_eq!(
        owner(&registry.lock().unwrap()),
        claim.then_some(peer.client_id)
    );
    assert_eq!(attributed.rows[0].verification, claim);
    if claim {
        assert!(attributed.venue_debt && attributed.open_market);
        assert_eq!(attributed.rows[0].floor, Some(t));
    } else {
        let registry = registry.lock().unwrap();
        assert!(!registry.has_unresolved_owned());
        assert!(registry.rest_rows()[&peer.trade_id].terms.is_none());
    }

    let (cash, refreshes) = piece6_reconcile_fifo(&mut peer, &desk, remaining, 2);
    assert!(cash.is_some());
    assert!(refreshes > 0);
    let accepted = piece6_decision(&peer, &desk, &pass.outcome);
    piece6_assert_claim_holds(&accepted);
    assert_eq!(accepted.raw_fills, if claim { 2 } else { 0 });
    assert_eq!(accepted.rows[0].state, Some(ApplicationState::Accepted));
    assert_eq!(accepted.rows[0].verification, claim);
    assert_eq!(accepted.venue_debt, claim);
    assert_eq!(accepted.open_market, claim);
    assert_eq!(accepted.rows[0].floor, claim.then_some(t));
    assert!(registry.lock().unwrap().hard_trade_fault().is_none());
    assert_eq!(piece6_dispatch(&peer).1, 0);
    assert!(piece6_take(&mut peer).is_empty());
    drop(client);
    drop(desk);
    peer.shutdown().await;
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ParkedReport {
    Exact,
    ChangedInstant,
    WrongClient,
}

/// The owner reads each report over HTTP while the original fills are still in flight.
#[rstest]
#[case::same_instant(false, ParkedReport::Exact, false)]
#[case::contrary_then_exact(true, ParkedReport::Exact, false)]
#[case::contrary_then_renewed(true, ParkedReport::ChangedInstant, false)]
#[case::changed_liquidity(false, ParkedReport::Exact, true)]
#[case::contrary_then_wrong_client(true, ParkedReport::WrongClient, false)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn piece6_pending_report_objection_survives_acceptance(
    #[case] changed_time: bool,
    #[case] parked_report: ParkedReport,
    #[case] changed_liquidity: bool,
) {
    let changed = changed_time || changed_liquidity;
    let renewed = parked_report != ParkedReport::Exact;
    let (mut peer, desk, client) = piece6_flat_fixture().await;
    let registry = piece6_registry(&peer);
    client.attach_ready(&registry);
    let t = piece6_ns("2026-10-17T03:31:30Z");
    let second = UnixNanos::from(t.as_u64() + u64::from(changed_time));
    if changed_liquidity {
        peer.books.lock().unwrap().fills["fills"][0]["is_taker"] = false.into();
    }
    piece6_set_fee(&peer, TRADE, "0.0001");
    piece6_set_fee(&peer, "trade-b", "0.0001");

    let outcome = recover_socket(&mut peer).await;
    let initiating_pass = piece6_pass(&peer, outcome);
    let before = piece6_decision(&peer, &desk, &initiating_pass.outcome);
    assert!(!is_complete(before.outcome));
    assert!(!before.ready && !piece6_connected(&client));
    assert_eq!(before.raw_fills, 0);
    assert_eq!(before.rows[0].floor, Some(t));
    let ordinary = finish_socket(&mut peer);
    assert!(!is_complete(&ordinary));
    piece6_same_pass(&peer, &initiating_pass);
    let original = piece6_split(piece6_take(&mut peer));
    assert_eq!(original.fills.len(), 2);
    for row in &before.rows {
        assert_eq!(row.state, Some(ApplicationState::Pending));

        assert!(
            original
                .fills
                .iter()
                .any(|event| row.attempt == Some(piece6_fill_id(event)))
        );
    }
    assert_eq!(before.rows[0].lookback, Some(t));
    for update in &original.updates {
        desk.process(update);
    }

    run_fill_report(&client.client.borrow(), &peer, false)
        .await
        .unwrap();
    let second_wire_time = if changed_time {
        piece6_iso(second)
    } else {
        "2026-10-17T04:31:30+01:00".to_owned()
    };
    peer.push_fill(TRADE, "2.00", &second_wire_time);
    if changed_liquidity {
        peer.books.lock().unwrap().fills["fills"][0]["is_taker"] = true.into();
    }
    run_fill_report(&client.client.borrow(), &peer, false)
        .await
        .unwrap();
    let pending = piece6_row(&registry, peer.client_id, peer.trade_id);
    assert_eq!(pending.state, Some(ApplicationState::Pending));
    assert_eq!(pending.attempt, before.rows[0].attempt);
    assert_eq!(pending.verification, changed);
    if changed_liquidity {
        let terms = registry
            .lock()
            .unwrap()
            .expectation(peer.client_id, peer.trade_id)
            .unwrap();
        assert_eq!(
            terms.liquidity_side,
            nautilus_model::enums::LiquiditySide::Maker
        );
    }
    assert_eq!(pending.floor, Some(t));
    piece6_expect_instant(&peer, t);
    assert!(piece6_split(piece6_take(&mut peer)).fills.is_empty());

    for fill in &original.fills {
        desk.process(fill);
    }
    let accepted = piece6_row(&registry, peer.client_id, peer.trade_id);
    assert_eq!(accepted.state, Some(ApplicationState::Accepted));
    assert_eq!(accepted.verification, changed);
    assert_eq!(accepted.floor, changed.then_some(t));
    assert!(accepted.attempt.is_none());

    assert_eq!(
        piece6_hold_of(&peer, peer.client_id),
        Some(Decimal::new(6, 1))
    );
    piece6_assert_flat_book(&peer, &desk, 1, 2);

    piece6_consume_refresh(&mut peer).await;
    let exact_rows = peer.books.lock().unwrap().fills.clone();
    piece6_clear_fills(&peer);
    let outcome = recover_socket(&mut peer).await;
    let pass = piece6_pass(&peer, outcome);
    let pre_cash = piece6_decision(&peer, &desk, &pass.outcome);
    assert!(!is_complete(pre_cash.outcome));
    assert_eq!(pre_cash.raw_fills, 2);
    assert!(!pre_cash.ready && !piece6_connected(&client));
    assert_eq!(pre_cash.rows[0].verification, changed);
    assert_eq!(pre_cash.rows[0].floor, changed.then_some(t));
    assert!(!is_complete(&finish_socket(&mut peer)));
    assert!(!piece6_connected(&client));
    let emitted = piece6_split(piece6_take(&mut peer));
    assert!(emitted.fills.is_empty() && emitted.updates.is_empty() && emitted.cancels.is_empty());
    let account = emitted.account.expect("fill-free collection's own Cash");
    assert_eq!(account.account_id, peer.account_id);
    let finish = piece6_open_cash(&mut peer, &desk.portfolio, &account, pass.targets);
    let omitted = piece6_decision(&peer, &desk, &finish);
    piece6_same_pass(&peer, &pass);
    assert_eq!(is_complete(&finish), if changed { false } else { true });
    assert_eq!(is_complete(omitted.outcome), !changed);
    assert_eq!(piece6_connected(&client), !changed);
    assert_eq!(omitted.ready, !changed);
    assert_eq!(omitted.rows[0].floor, changed.then_some(t));
    assert_eq!(omitted.raw_fills, 2);
    assert!(piece6_take(&mut peer).is_empty());
    assert_eq!(omitted.window > pre_cash.window, !changed);
    for row in pre_cash.rows.iter().chain(&omitted.rows) {
        assert_eq!(row.state, Some(ApplicationState::Accepted));
    }
    assert_eq!(
        piece6_hold_of(&peer, peer.client_id),
        Some(Decimal::new(6, 1))
    );
    assert_eq!(
        piece6_hold_of(&peer, "client-b".into()),
        Some(Decimal::new(4, 1))
    );

    if changed {
        assert_eq!(omitted.window, pre_cash.window);
        let mut exact_rows = exact_rows;
        exact_rows["fills"][0]["created_time"] = piece6_iso(t).into();
        if changed_liquidity {
            exact_rows["fills"][0]["is_taker"] = false.into();
        }
        let mut older = exact_rows["fills"][0].clone();
        older["created_time"] = piece6_iso(UnixNanos::from(t.as_u64() - 1)).into();
        older["fill_id"] = "before-inclusive-floor".into();
        older["trade_id"] = "before-inclusive-floor".into();
        exact_rows["fills"].as_array_mut().unwrap().push(older);
        peer.books.lock().unwrap().fills = exact_rows;
        // Start after T so only the obligation can lower the scoped read to it.
        peer.private.state.lock().unwrap().start = UnixNanos::from(t.as_u64() + 1_000_000_000);
        let request_start = http_len(&peer);
        let (returned, outcome, copy) =
            piece6_repeat_during_order_read(peer, &client, t, parked_report);
        peer = returned;
        let parked_pass = piece6_pass(&peer, outcome);
        let parked_targets = parked_pass.targets;
        let pre_cash = piece6_decision(&peer, &desk, &parked_pass.outcome);
        assert!(!is_complete(pre_cash.outcome));
        assert_eq!(pre_cash.raw_fills, 2);
        assert_eq!(pre_cash.window, t, "Cash has not released the searchable floor");
        assert_eq!(pre_cash.rows[0].floor, renewed.then_some(t));
        assert!(!pre_cash.ready);
        let parked = piece6_split(piece6_take(&mut peer));
        assert!(parked.fills.is_empty());
        let account = parked.account.expect("parked collection's own Cash");
        assert_eq!(account.account_id, peer.account_id);
        let finish = piece6_open_cash(&mut peer, &desk.portfolio, &account, parked_targets);
        let after = piece6_decision(&peer, &desk, &finish);
        piece6_same_pass(&peer, &parked_pass);
        assert_eq!(is_complete(&finish), if renewed { false } else { true });
        assert_eq!(is_complete(after.outcome), !renewed);
        assert_eq!(after.rows[0].floor, renewed.then_some(t));
        assert_eq!(after.window > t, !renewed);
        assert_eq!(after.ready, !renewed);
        assert_eq!(after.raw_fills, 2);
        assert_eq!(piece6_connected(&client), !renewed);
        assert!(piece6_take(&mut peer).is_empty());

        if renewed {
            let scope = piece6_recovery_targets(&mut peer);
            let repair_start = http_len(&peer);
            let repaired = piece6_flat_cash_for(&mut peer, &desk, "exact inclusive repair", scope)
                .await
                .unwrap();
            assert_eq!(is_complete(&repaired.finish), true);
            assert!(is_complete(&repaired.finish));
            let grant = piece6_decision(&peer, &desk, &repaired.finish);
            assert_eq!(repaired.fills, 0);
            assert!(repaired.floor.is_none() && grant.rows[0].floor.is_none());
            assert_eq!(grant.raw_fills, 2);
            assert!(grant.ready && grant.window > after.window);
            assert!(repaired.window_after > repaired.window_before);
            let min_ts = query_min_ts(&peer.http_targets.lock().unwrap()[repair_start..], "/portfolio/fills");
            assert_eq!(min_ts, Some(i64::try_from(t.as_u64() / 1_000_000_000).unwrap() - 1));
            assert!(piece6_connected(&client));
            assert!(piece6_take(&mut peer).is_empty());

            if parked_report == ParkedReport::ChangedInstant {
                let (report, intake) = copy.expect("the renewed observation's original conversion");
                let previous = registry.lock().unwrap().occurrence();
                client
                    .client
                    .borrow()
                    .admit_reports(&[], &[report], Some(&intake), None)
                    .unwrap();
                assert_eq!(registry.lock().unwrap().occurrence(), previous);
                assert!(piece6_connected(&client));
                assert!(
                    piece6_row(&registry, peer.client_id, peer.trade_id)
                        .floor
                        .is_none()
                );
            }
        }
        let targets = peer.http_targets.lock().unwrap();
        let seconds = i64::try_from(t.as_u64() / 1_000_000_000).unwrap();
        let min_ts = query_min_ts(&targets[request_start..], "/portfolio/fills").unwrap();
        assert_eq!(min_ts, seconds - 1);
        assert!(
            registry
                .lock()
                .unwrap()
                .rest_rows()
                .get(&TradeId::from("before-inclusive-floor"))
                .is_none()
        );
    }

    for event in original.fills {
        let OrderEventAny::Filled(fill) = event else {
            panic!("original engine fill");
        };
        assert_eq!(fill.account_id, peer.account_id);
        let id = fill.client_order_id;
        let trade = fill.trade_id;
        let cached = piece6_cache(&desk.cache, &id, trade, &peer.instrument_id);
        assert_eq!(cached.trades, vec![trade]);
        assert_eq!(cached.ts_event, Some(fill.ts_event));
        assert_eq!(cached.fee, Decimal::new(1, 4));
        assert_eq!(desk.positive_ids(trade), vec![fill.event_id]);
        assert_eq!(desk.manager_records(trade), vec![(id, fill.event_id)]);
    }
    if changed {
        // Repeat against a real open grant. Cache already contains T, so the
        // report's guarded comparison is responsible for revoking readiness.
        peer.books.lock().unwrap().fills["fills"]
            .as_array_mut()
            .unwrap()
            .retain(|row| row["trade_id"] != "before-inclusive-floor");
        run_fill_report(&client.client.borrow(), &peer, false)
            .await
            .unwrap();
        assert!(
            piece6_connected(&client),
            "an exact report preserves the grant"
        );
        peer.push_fill(TRADE, "2.00", &piece6_iso(second));
        if changed_liquidity {
            peer.books.lock().unwrap().fills["fills"][0]["is_taker"] = true.into();
        }
        run_fill_report(&client.client.borrow(), &peer, false)
            .await
            .unwrap();
        assert!(!piece6_ready(&peer).load(Ordering::Acquire));
        assert!(!piece6_connected(&client));
        assert_eq!(
            piece6_row(&registry, peer.client_id, peer.trade_id).floor,
            Some(t)
        );
    }
    assert!(registry.lock().unwrap().hard_trade_fault().is_none());
    assert_eq!(piece6_dispatch(&peer).1, 0);
    assert!(piece6_take(&mut peer).is_empty());
    piece6_assert_flat_book(&peer, &desk, 1, 2);
    drop(client);
    drop(desk);
    peer.shutdown().await;
}

fn piece6_repeat_during_order_read(
    peer: ProofPeer,
    client: &Piece6Watches,
    time: UnixNanos,
    parked_report: ParkedReport,
) -> (
    ProofPeer,
    RecoveryOutcome,
    Option<(FillReport, super::super::ReportIntake)>,
) {
    use futures_util::FutureExt;

    let registry = piece6_registry(&peer);
    let id = peer.client_id;
    let trade = peer.trade_id;
    let books = Arc::clone(&peer.books);
    let targets = Arc::clone(&peer.http_targets);
    let target_start = http_len(&peer);
    let park = books.lock().unwrap();
    let worker = piece6_spawn_recover(peer);
    piece6_wait_target(&targets, target_start, "/historical/cutoff");
    let (terms, cutoff) = {
        let registry = registry.lock().unwrap();
        let terms = registry.expectation(id, trade).unwrap();
        assert_eq!(terms.ts_event, time);
        (terms, registry.occurrence())
    };
    let can_clear = || {
        registry.lock().unwrap().resolves_disagreement(
            id,
            trade,
            terms,
            cutoff,
            Some(Decimal::ZERO),
            Decimal::ZERO,
        )
    };
    assert!(can_clear());

    let mut source: super::super::VenueOrder =
        serde_json::from_value(park.orders["orders"][0].clone()).unwrap();
    let mut raw =
        serde_json::from_value::<super::super::Fill>(park.fills["fills"][0].clone()).unwrap();
    match parked_report {
        ParkedReport::Exact => {}
        ParkedReport::ChangedInstant => {
            raw.created_time =
                serde_json::from_value(piece6_iso(UnixNanos::from(time.as_u64() + 1)).into())
                    .unwrap();
        }
        ParkedReport::WrongClient => source.client_order_id = "wrong-client".into(),
    }
    let mut intake = super::super::ReportIntake::default();
    let client = client.client.borrow();
    // The HTTP fixture is parked on the cutoff request. Run the same conversion and
    // admission boundary with the separate, validated report call's inputs.
    let collected_at = nautilus_core::time::get_atomic_clock_realtime().get_time_ns();
    let report = client
        .fill_report(&raw, &source, collected_at, &mut intake)
        .now_or_never()
        .expect("conversion uses the already cached definition");
    let copy = if parked_report == ParkedReport::WrongClient {
        assert!(report.is_err());
        None
    } else {
        let report = report.unwrap();
        client
            .admit_reports(&[], std::slice::from_ref(&report), Some(&intake), None)
            .unwrap();
        (parked_report == ParkedReport::ChangedInstant).then_some((report, intake))
    };
    assert_eq!(can_clear(), parked_report == ParkedReport::Exact);
    assert!(!worker.is_finished());
    drop(park);
    let (peer, outcome) = worker.join().expect("parked worker collection");
    (peer, outcome, copy)
}

/// The later malformed row fails conversion, after T has become eligible.
#[rstest]
#[case::ordinary_then_mass(false)]
#[case::mass_then_ordinary(true)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn piece6_report_conversion_survives_later_row_error(#[case] first_mass: bool) {
    use nautilus_common::clients::ExecutionClient;

    let (mut peer, desk, client) = piece6_flat_fixture().await;
    let registry = piece6_registry(&peer);
    client.attach_ready(&registry);
    let t = piece6_ns("2026-10-17T03:31:30Z");
    let outcome = recover_socket(&mut peer).await;
    let held = piece6_split(piece6_take(&mut peer));
    assert!(!is_complete(&outcome));
    assert_eq!(held.fills.len(), 2);
    assert_eq!(desk.manager_total(), 0);

    let occurrence = registry.lock().unwrap().occurrence();
    run_fill_report(&client.client.borrow(), &peer, first_mass)
        .await
        .unwrap();
    let admitted = registry.lock().unwrap().occurrence();
    assert_eq!(admitted - occurrence, if first_mass { 2 } else { 1 });
    assert!(!piece6_row(&registry, peer.client_id, peer.trade_id).verification);

    let shifted = UnixNanos::from(t.as_u64() + 1);
    peer.push_fill(TRADE, "2.00", &piece6_iso(shifted));
    piece6_set_fee(&peer, "trade-b", "-0.0001");
    let venue_client = client.client.borrow();
    let error = if first_mass {
        let mut command = fill_reports_command(&peer);
        command.venue_order_id = None;
        venue_client
            .generate_fill_reports(command)
            .await
            .unwrap_err()
    } else {
        venue_client.generate_mass_status(None).await.unwrap_err()
    };
    assert!(error.to_string().contains("negative fill fee"), "{error:#}");
    assert_eq!(registry.lock().unwrap().occurrence() - admitted, 1);
    let pending = piece6_row(&registry, peer.client_id, peer.trade_id);
    assert_eq!(pending.state, Some(ApplicationState::Pending));

    assert_eq!(pending.floor, Some(t));
    piece6_expect_instant(&peer, t);
    assert_eq!(desk.manager_total(), 0);
    drop(venue_client);
    drop(client);
    drop(desk);
    peer.shutdown().await;
}

#[rstest]
#[case::changed_reconstruction(false)]
#[case::exact_reconstruction_then_challenge(true)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn piece6_report_compares_owned_fill_after_cache_purge(#[case] exact_first: bool) {
    let mut peer = ProofPeer::open_book("1.00", "1.00", "0.00").await;
    settle_socket(&mut peer).await;
    peer.books.lock().unwrap().orders["orders"][0]["status"] = "executed".into();
    // Begin with ownership in Cache. The fixture normally seeds a private projection.
    peer.private
        .state
        .lock()
        .unwrap()
        .orders
        .remove(&peer.client_id);
    let (desk, client) = piece6_route(&peer, "1.00");
    let registry = piece6_registry(&peer);
    client.attach_ready(&registry);
    let t = piece6_ns("2026-10-17T03:31:30Z");
    peer.push_fill(TRADE, "1.00", &piece6_iso(t));
    piece6_set_fee(&peer, TRADE, "0.0001");
    run_fill_report(&client.client.borrow(), &peer, false)
        .await
        .unwrap();
    piece6_assert_report_cash(&mut peer, Decimal::ZERO, Decimal::new(6_001, 4));
    piece6_cover(&desk, &peer, peer.trade_id, "1.00", t, "0.0001");
    assert_eq!(desk.manager(peer.trade_id), 1);
    assert!(
        desk.cache
            .borrow()
            .order(&peer.client_id)
            .unwrap()
            .is_closed()
    );
    desk.cache
        .borrow_mut()
        .purge_order(peer.client_id, false)
        .unwrap();
    assert!(desk.cache.borrow().order(&peer.client_id).is_none());
    assert!(
        !peer
            .private
            .state
            .lock()
            .unwrap()
            .orders
            .contains_key(&peer.client_id)
    );
    let owned = piece6_row(&registry, peer.client_id, peer.trade_id);
    assert_eq!(owned.state, Some(ApplicationState::Accepted));
    assert!(!owned.verification);

    peer.private.instruments.insert(peer.instrument_id);
    piece6_arm(&mut peer);
    if exact_first {
        let opened = piece6_flat_cash(&mut peer, &desk, "purged exact reconstruction")
            .await
            .unwrap();
        let reading = piece6_decision(&peer, &desk, &opened.finish);
        assert!(is_complete(reading.outcome) && reading.ready);
        assert_eq!(is_complete(&opened.finish), true);
        assert_eq!(reading.raw_fills, 1);
        assert!(!reading.venue_debt && !reading.open_market);
        assert!(piece6_connected(&client));
        assert!(
            peer.private.state.lock().unwrap().orders[&peer.client_id]
                .order
                .strategy_id()
                .is_external()
        );
        assert!(desk.cache.borrow().order_ref(&peer.client_id).is_none());
    }

    let before = registry.lock().unwrap().occurrence();
    peer.push_fill(TRADE, "1.00", &piece6_iso(UnixNanos::from(t.as_u64() + 1)));
    run_fill_report(&client.client.borrow(), &peer, false)
        .await
        .unwrap();
    let expected = registry
        .lock()
        .unwrap()
        .expectation(peer.client_id, peer.trade_id)
        .unwrap();
    assert_eq!(expected.ts_event, t);
    assert_eq!(expected.quantity, Quantity::from("1.00"));
    let challenged = piece6_row(&registry, peer.client_id, peer.trade_id);
    assert_eq!(challenged.state, Some(ApplicationState::Accepted));
    assert!(challenged.verification);
    assert_eq!(challenged.floor, Some(t));
    assert_eq!(desk.manager(peer.trade_id), 1);
    assert_eq!(registry.lock().unwrap().occurrence() - before, 1);
    {
        let registry = registry.lock().unwrap();
        assert_eq!(challenged.lookback, Some(t));
        assert!(
            registry
                .open_fill_instruments()
                .contains(&peer.instrument_id)
        );
        assert!(registry.recovery_debt().0);
        assert!(registry.hard_trade_fault().is_none());
    }
    assert!(!peer.private.ready.load(Ordering::Acquire));
    assert!(!piece6_connected(&client));
    if !exact_first {
        let window = peer.private.state.lock().unwrap().start;
        drain_socket_controls(&mut peer.ws_events);
        let error = match peer
            .private
            .prepare_pass(&mut peer.ws_events, &mut peer.requests, &peer.refresh_again)
            .await
        {
            Ok(_) => panic!("contrary reconstruction must fail coverage"),
            Err(error) => error,
        };
        assert!(
            error
                .to_string()
                .contains("private order fill coverage is incomplete")
        );
        peer.private.note_recovery_error(&error);
        let outcome = RecoveryOutcome::Incomplete(error);
        let reading = piece6_decision(&peer, &desk, &outcome);
        let row = &reading.rows[0];
        assert!(!is_complete(reading.outcome) && !reading.ready);
        assert_eq!(reading.first_terms, Some(t));
        assert_eq!(row.state, Some(ApplicationState::Accepted));
        assert_eq!(row.lookback, Some(t));
        assert_eq!(row.floor, Some(t));
        assert!(row.verification && reading.open_market && reading.venue_debt);
        assert_eq!(reading.raw_fills, 1);
        assert!(!piece6_connected(&client));
        assert!(registry.lock().unwrap().hard_trade_fault().is_none());
        assert_eq!(peer.private.state.lock().unwrap().start, window);
        assert!(piece6_take(&mut peer).is_empty());
    }
    drop(client);
    drop(desk);
    peer.shutdown().await;
}

/// A genuine application between two mass reports keeps the first scoped terms
/// and leaves a conflict between the venue expectation and the application.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn piece6_mass_report_publication_between_observations() {
    let (mut peer, desk, client, t) = piece6_bind_unfilled().await;
    let registry = piece6_registry(&peer);
    client.attach_ready(&registry);
    let first = UnixNanos::from(t.as_u64() + 1);
    peer.push_fill(TRADE, "2.00", &piece6_iso(first));
    piece6_set_fee(&peer, TRADE, "0.0001");
    piece6_set_book(&peer, "3.00", "2.00", "1.00", "2.00");
    run_fill_report(&client.client.borrow(), &peer, true)
        .await
        .unwrap();
    piece6_assert_report_cash(&mut peer, Decimal::ZERO, Decimal::new(12_001, 4));
    piece6_expect_instant(&peer, first);
    assert_eq!(
        piece6_row(&registry, peer.client_id, peer.trade_id).state,
        None
    );

    piece6_cover(&desk, &peer, peer.trade_id, "2.00", t, "0.0001");
    peer.push_fill(TRADE, "2.00", &piece6_iso(t));
    run_fill_report(&client.client.borrow(), &peer, true)
        .await
        .unwrap();
    piece6_expect_instant(&peer, first);
    let accepted = piece6_row(&registry, peer.client_id, peer.trade_id);
    assert_eq!(accepted.state, Some(ApplicationState::Accepted));
    assert_eq!(accepted.proof, Some(ProofSource::Publication));
    assert!(accepted.verification);
    assert_eq!(accepted.floor, Some(t));
    assert_eq!(accepted.lookback, Some(t));
    {
        let registry = registry.lock().unwrap();
        let expected = registry.expectation(peer.client_id, peer.trade_id).unwrap();
        let applied = super::super::fill_registry::FillTerms {
            ts_event: t,
            ..expected
        };
        for terms in [expected, applied] {
            assert!(!registry.source_agrees(peer.client_id, peer.trade_id, terms));
        }
    }
    assert_eq!(desk.manager(peer.trade_id), 1);
    assert!(!piece6_connected(&client));
    assert!(registry.lock().unwrap().hard_trade_fault().is_none());
    drop(client);
    drop(desk);
    peer.shutdown().await;
}

/// A guard needs the whole current child set. An exact Pending fill and an
/// independently proved cancellation can resolve the token before a flat opening.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn piece6_pending_batch_token_and_opening_resolve_separately() {
    let (mut peer, desk, client) = piece6_flat_fixture().await;
    let registry = piece6_registry(&peer);
    let child = ClientOrderId::from("guard-sibling");
    let venue = "guard-sibling-order";
    piece6_accept_sell(&desk, &client, &peer, child.as_str(), venue, "1.00");
    {
        let mut books = peer.books.lock().unwrap();
        let mut sibling = books.orders["orders"][1].clone();
        sibling["client_order_id"] = child.as_str().into();
        sibling["order_id"] = venue.into();
        sibling["initial_count_fp"] = "1.00".into();
        sibling["fill_count_fp"] = "0.00".into();
        sibling["remaining_count_fp"] = "1.00".into();
        sibling["status"] = "resting".into();
        books.orders["orders"].as_array_mut().unwrap().push(sibling);
    }
    client.restore_cache().unwrap();
    assert!(!is_complete(&recover_socket(&mut peer).await));
    let original = piece6_split(piece6_take(&mut peer));
    for update in &original.updates {
        desk.process(update);
    }
    assert_eq!(original.fills.len(), 2);
    assert_eq!(piece6_hold_of(&peer, child), Some(Decimal::new(4, 1)));
    let token = UUID4::new();
    peer.private
        .state
        .lock()
        .unwrap()
        .insert_batch_guard(token, 0, vec![peer.client_id, child]);
    let outstanding = |peer: &ProofPeer| {
        peer.private
            .state
            .lock()
            .unwrap()
            .batches_blocking_admission
            .iter()
            .find(|guard| guard.command == token && guard.ordinal == 0)
            .map(|guard| guard.outstanding.clone())
    };

    let t = piece6_ns("2026-10-17T03:31:30Z");
    let changed = UnixNanos::from(t.as_u64() + 1);
    peer.push_fill(TRADE, "2.00", &piece6_iso(changed));
    patch_venue_counts(&peer, venue, "canceled", "0.00", "0.00");
    let opening = {
        let mut books = peer.books.lock().unwrap();
        std::mem::replace(
            &mut books.positions["market_positions"],
            serde_json::json!([]),
        )
    };
    let contrary = piece6_flat_cash(&mut peer, &desk, "contrary child and terminal sibling")
        .await
        .unwrap();
    assert_eq!(is_complete(&contrary.finish), false);
    assert_eq!(contrary.fills, 0);
    assert_eq!(outstanding(&peer), Some(vec![peer.client_id, child]));
    assert_eq!(piece6_hold_of(&peer, child), None);
    assert_eq!(
        desk.cache.borrow().order(&child).unwrap().status(),
        nautilus_model::enums::OrderStatus::Canceled
    );

    peer.push_fill(TRADE, "2.00", &piece6_iso(t));
    let sibling = peer.books.lock().unwrap().orders["orders"]
        .as_array_mut()
        .unwrap()
        .pop()
        .unwrap();
    let incomplete = piece6_flat_cash(&mut peer, &desk, "exact A alone")
        .await
        .unwrap();
    assert_eq!(is_complete(&incomplete.finish), false);
    assert_eq!(incomplete.fills, 0);
    assert_eq!(outstanding(&peer), Some(vec![peer.client_id, child]));

    peer.books.lock().unwrap().orders["orders"]
        .as_array_mut()
        .unwrap()
        .push(sibling);
    let covered = piece6_flat_cash(&mut peer, &desk, "exact A and terminal B without opening")
        .await
        .unwrap();
    assert_eq!(is_complete(&covered.finish), false);
    assert_eq!(covered.fills, 0);
    assert!(outstanding(&peer).is_none());
    assert_eq!(piece6_hold_of(&peer, child), None);
    let pending = piece6_row(&registry, peer.client_id, peer.trade_id);
    assert_eq!(pending.state, Some(ApplicationState::Pending));

    assert_eq!(pending.floor, Some(t));
    assert!(!piece6_connected(&client));

    for fill in &original.fills {
        desk.process(fill);
    }
    {
        let mut books = peer.books.lock().unwrap();
        books.orders["orders"].as_array_mut().unwrap().pop();
        books.positions["market_positions"] = opening;
    }
    let repaired = piece6_flat_cash(&mut peer, &desk, "remaining objection with explicit zero")
        .await
        .unwrap();
    assert_eq!(is_complete(&repaired.finish), true);
    assert_eq!(repaired.fills, 0);
    assert!(repaired.floor.is_none());
    assert!(piece6_connected(&client));
    assert!(registry.lock().unwrap().hard_trade_fault().is_none());
    piece6_assert_flat_book(&peer, &desk, 1, 2);
    drop(client);
    drop(desk);
    peer.shutdown().await;
}

/// An engine-applied flat pair still owes both private fill contributions.
#[rstest]
#[case::clean_flat(false, false)]
#[case::fills_after_cash(true, false)]
#[case::cash_after_fills(true, true)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn piece6_engine_first_flat_fills_withhold_close(
    #[case] filled: bool,
    #[case] later_cash: bool,
) {
    let mut peer = ProofPeer::open_book("1.00", "0.00", "1.00").await;
    settle_socket(&mut peer).await;
    piece6_clear_fills(&peer);
    let (desk, client) = piece6_route(&peer, "1.00");
    let sell = ClientOrderId::from("client-b");
    let sell_trade = TradeId::from("trade-b");
    piece6_accept_sell(&desk, &client, &peer, sell.as_str(), "order-b", "1.00");
    client.restore_cache().unwrap();

    let t = piece6_ns("2026-10-17T03:31:30Z");
    let close_time = piece6_ns("2026-10-17T03:34:00Z");
    let close = InstrumentClose::new(
        peer.instrument_id,
        Price::from("1.000000"),
        InstrumentCloseType::ContractExpired,
        close_time,
        close_time,
    );
    let (barrier, session) = {
        let state = peer.private.state.lock().unwrap();
        (Arc::clone(&state.barrier), state.session.clone())
    };
    {
        let mut guard = barrier.lock().unwrap();
        guard.track(peer.instrument_id);
        guard
            .prepare(peer.instrument_id, Decimal::ONE, close_time, Decimal::ZERO)
            .unwrap();
    }
    let cash = session_account(peer.account_id, &session);
    desk.portfolio.borrow_mut().update_account(&cash);

    let registry = piece6_registry(&peer);
    client.attach_ready(&registry);
    let (raw, mut close_events) = tokio::sync::mpsc::unbounded_channel();
    let sender: EventSender<DataEvent> = raw.into();
    let registration =
        super::super::settlement::Registration::new(sender.clone(), &barrier, &registry);
    if filled {
        {
            let registry = registry.lock().unwrap();
            assert!(registry.notices().is_empty() && registry.rest_rows().is_empty());
        }
        piece6_cover(&desk, &peer, peer.trade_id, "1.00", t, "0.0001");
        let sell_report = FillReport::new(
            peer.account_id,
            peer.instrument_id,
            "order-b".into(),
            sell_trade,
            OrderSide::Sell,
            Quantity::from("1.00"),
            Price::from("0.600000"),
            piece6_money("0.0001"),
            nautilus_model::enums::LiquiditySide::Taker,
            Some(sell),
            None,
            UnixNanos::from(t.as_u64() + 1),
            desk.clock.borrow().timestamp_ns(),
            None,
        );
        desk.engine.borrow_mut().reconcile_fill_report(&sell_report);
        if later_cash {
            let mut next = session_account(peer.account_id, &session);
            next.ts_event = UnixNanos::from(cash.ts_event.as_u64() + 1);
            desk.portfolio.borrow_mut().update_account(&next);
            assert_eq!(
                desk.cache
                    .borrow()
                    .account(&peer.account_id)
                    .unwrap()
                    .last_event()
                    .unwrap()
                    .event_id,
                next.event_id
            );
        }
        let cache_net: Decimal = desk
            .cache
            .borrow()
            .positions_open(
                None,
                Some(&peer.instrument_id),
                None,
                Some(&peer.account_id),
                None,
            )
            .iter()
            .map(|position| position.signed_decimal_qty())
            .sum();
        assert!(cache_net.is_zero());
        for (id, trade) in [(peer.client_id, peer.trade_id), (sell, sell_trade)] {
            let cached = piece6_cache(&desk.cache, &id, trade, &peer.instrument_id);
            assert_eq!(cached.trades, vec![trade]);
            assert_eq!(
                cached.ts_event,
                Some(if id == peer.client_id {
                    t
                } else {
                    UnixNanos::from(t.as_u64() + 1)
                })
            );
            let positives = desk.positive_ids(trade);
            assert_eq!(positives.len(), 1);
            assert_eq!(desk.manager_records(trade), vec![(id, positives[0])]);
            let row = piece6_row(&registry, id, trade);
            assert_eq!(row.state, Some(ApplicationState::Accepted));
            assert_eq!(row.proof, Some(ProofSource::Publication));
        }
        assert_eq!(desk.manager_total(), 2);
        let registry = registry.lock().unwrap();
        assert!(
            registry
                .open_fill_instruments()
                .contains(&peer.instrument_id)
        );
        assert_eq!(
            registry.obligation_floor(),
            Some(UnixNanos::from(1_792_207_890_000_000_000))
        );
        assert!(registry.hard_trade_fault().is_none());
    }

    let published = super::super::settlement::publish_close(&sender, close);
    assert!(matches!(published, Ok(sent) if sent == !filled));
    if filled {
        assert_eq!(
            barrier.lock().unwrap().requested(),
            vec![(peer.instrument_id, Decimal::ONE, close_time)]
        );
    } else {
        let DataEvent::Data(Data::InstrumentClose(emitted)) = close_events.try_recv().unwrap()
        else {
            panic!("the matching close should be sent");
        };
        assert_eq!(emitted, close);
        assert!(barrier.lock().unwrap().requested().is_empty());
    }
    assert!(matches!(
        close_events.try_recv(),
        Err(tokio::sync::mpsc::error::TryRecvError::Empty)
    ));
    drop(registration);
    drop(client);
    drop(desk);
    peer.shutdown().await;
}

/// Real registry controls for an omitted opening and an explicit zero.
///
/// The simulated grant and removal model is not an acceptance proof. Command
/// allow and refuse cases are `faultgate_submission_reaches_the_peer_until_the_first_fault`.
#[test]
fn piece6_real_discharge_keeps_omission_closed() {
    use super::super::fill_registry::FillTerms;

    #[derive(Clone, Copy)]
    enum OpeningKind {
        Omitted,
        ExplicitZero,
        ExplicitOther,
    }

    fn real_discharge(opening: OpeningKind, cutoff_covers: bool, effects: bool) -> bool {
        let mut registry = FillRegistry::new();
        let client = ClientOrderId::from("contested");
        let trade = TradeId::from("contested-trade");
        let partial_client = ClientOrderId::from("partial");
        let partial_trade = TradeId::from("partial-trade");
        let terms = FillTerms {
            side: OrderSide::Buy,
            quantity: Quantity::from("2"),
            price: Price::from("0.600000"),
            commission: piece6_money("0.0001"),
            liquidity_side: nautilus_model::enums::LiquiditySide::Taker,
            venue_order_id: VenueOrderId::from("order-a"),
            instrument_id: nautilus_model::identifiers::InstrumentId::from("KX.KALSHI"),
            ts_event: UnixNanos::from(1_792_207_890_000_000_000),
        };
        let mut later = terms;
        later.ts_event = UnixNanos::from(terms.ts_event.as_u64() + 1);
        registry.retain_rest(
            "contested-trade",
            "contested-trade",
            "KX",
            "order-a",
            terms.ts_event,
            Some(terms),
        );
        registry.observe_bound(
            client,
            trade,
            terms.ts_event,
            true,
            Some(terms.venue_order_id),
            Some(terms.instrument_id),
        );
        registry.observe_bound(
            partial_client,
            partial_trade,
            terms.ts_event,
            true,
            Some(VenueOrderId::from("order-b")),
            Some(terms.instrument_id),
        );
        let attempt_a = UUID4::new();
        let attempt_b = UUID4::new();
        assert_ne!(attempt_a, attempt_b, "the two attempts are distinct");
        assert!(
            registry
                .offer(client, trade, attempt_a, None, || Ok(()))
                .unwrap()
        );
        assert!(
            registry
                .offer(partial_client, partial_trade, attempt_b, None, || Ok(()))
                .unwrap()
        );
        let cutoff = registry.occurrence();
        registry.observe_candidate(client, trade, later);
        registry.observe_candidate(client, trade, terms);
        if effects {
            registry.record_positive(
                client,
                trade,
                ProofSource::Publication,
                terms.ts_event,
                true,
            );
        }
        let cutoff = if cutoff_covers { u64::MAX } else { cutoff };
        let (reported, installed) = match opening {
            OpeningKind::Omitted => (None, Decimal::ZERO),
            OpeningKind::ExplicitZero => (Some(Decimal::ZERO), Decimal::ZERO),
            OpeningKind::ExplicitOther => (Some(Decimal::ONE), Decimal::ZERO),
        };
        let partial = registry.resolves_disagreement(
            partial_client,
            partial_trade,
            terms,
            u64::MAX,
            Some(Decimal::ZERO),
            Decimal::ZERO,
        );
        assert!(!partial, "the partial key has no qualifying collection");
        registry.resolves_disagreement(client, trade, terms, cutoff, reported, installed)
    }

    assert!(
        !real_discharge(OpeningKind::Omitted, true, true),
        "omission is not an opening"
    );
    assert!(
        real_discharge(OpeningKind::ExplicitZero, true, true),
        "explicit zero matches the installed flat net"
    );
    assert!(!real_discharge(OpeningKind::ExplicitOther, true, true));
    assert!(!real_discharge(OpeningKind::ExplicitZero, false, true));
    assert!(!real_discharge(OpeningKind::ExplicitZero, true, false));
}

fn faultgate_path_count(targets: &[String], method: &str, path: &str) -> usize {
    targets
        .iter()
        .filter(|target| {
            let mut parts = target.split_whitespace();
            let got_method = parts.next();
            let got_target = parts.next().unwrap_or("");
            let got_path = got_target.split('?').next().unwrap_or("");
            got_method == Some(method) && got_path == path
        })
        .count()
}

fn faultgate_reason(event: &OrderEventAny) -> Option<&str> {
    match event {
        OrderEventAny::Denied(denied) => Some(denied.reason.as_str()),
        OrderEventAny::Rejected(rejected) => Some(rejected.reason.as_str()),
        OrderEventAny::ModifyDenied(denied) => Some(denied.reason.as_str()),
        OrderEventAny::CancelDenied(denied) => Some(denied.reason.as_str()),
        _ => None,
    }
}

struct FaultgateDesk {
    client: super::super::KalshiExecutionClient,
    events: tokio::sync::mpsc::UnboundedReceiver<nautilus_common::messages::ExecutionEvent>,
    cache: Rc<RefCell<Cache>>,
    instrument_id: InstrumentId,
    definition: nautilus_model::instruments::BinaryOption,
    trader_id: nautilus_model::identifiers::TraderId,
    client_id: nautilus_model::identifiers::ClientId,
    account_id: AccountId,
}

impl FaultgateDesk {
    fn open(peer: &ProofPeer) -> Self {
        Self::open_at(peer, None)
    }

    fn open_at(peer: &ProofPeer, http_base: Option<String>) -> Self {
        use nautilus_common::clients::ExecutionClient;
        use nautilus_model::enums::{AccountType, OmsType};

        let mut config = crate::config::KalshiExecutionClientConfig {
            account_id: peer.account_id,
            api_key_id: peer.transport.api_key_id.clone(),
            private_key: peer.transport.private_key.clone(),
            base_url_http: peer.transport.base_url_http.clone(),
            base_url_ws: peer.transport.base_url_ws.clone(),
            exchange_index: 3,
            ws_timeout_secs: 15,
            ..Default::default()
        };
        if let Some(http_base) = http_base {
            config.base_url_http = Some(http_base.into());
        }
        let cache = Rc::new(RefCell::new(Cache::default()));
        let core = nautilus_live::ExecutionClientCore::new(
            peer.private.emitter.trader_id(),
            "KALSHI".into(),
            *crate::common::consts::KALSHI_VENUE,
            OmsType::Netting,
            config.account_id,
            AccountType::Cash,
            Some(Currency::USD()),
            Rc::clone(&cache),
        );
        let mut client =
            super::super::KalshiExecutionClient::new(core, config, Rc::clone(&cache).into())
                .expect("constructor keeps the registry and ready link");
        let definition = peer
            .private
            .definitions
            .read()
            .expect("definitions")
            .get(&peer.instrument_id)
            .cloned()
            .expect("proof instrument");
        cache
            .borrow_mut()
            .add_instrument(nautilus_model::instruments::InstrumentAny::BinaryOption(
                definition.clone(),
            ))
            .expect("cache instrument");
        let (events_tx, events) = tokio::sync::mpsc::unbounded_channel();
        client.emitter.set_sender(events_tx);
        let (refresh_tx, _refresh_rx) = tokio::sync::mpsc::unbounded_channel();
        client.refresh = Some(refresh_tx);
        client.ws_client = Some(peer.ws.clone());
        client.core.set_connected();
        client.core.set_started();
        crate::execution::account::fixtures::seed_total(
            &mut client.private.lock().expect("private state").ledger,
            Decimal::from(100),
            UnixNanos::default(),
        )
        .expect("cash");
        let trader_id = client.core.trader_id;
        let client_id = ExecutionClient::client_id(&client);
        let account_id = ExecutionClient::account_id(&client);
        Self {
            client,
            events,
            cache,
            instrument_id: peer.instrument_id,
            definition,
            trader_id,
            client_id,
            account_id,
        }
    }

    fn registry(&self) -> std::sync::Arc<Mutex<FillRegistry>> {
        std::sync::Arc::clone(&self.client.private.lock().expect("private state").registry)
    }

    fn drain(&mut self) -> Vec<OrderEventAny> {
        let mut orders = Vec::new();
        while let Ok(event) = self.events.try_recv() {
            if let nautilus_common::messages::ExecutionEvent::Order(order) = event {
                self.cache
                    .borrow_mut()
                    .update_order(&order)
                    .expect("cache applies the execution event");
                orders.push(order);
            }
        }
        orders
    }

    async fn until(
        &mut self,
        mut done: impl FnMut(&Self, &[OrderEventAny]) -> bool,
    ) -> Vec<OrderEventAny> {
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(15);
        let mut seen = Vec::new();
        loop {
            seen.extend(self.drain());
            if done(self, &seen) {
                return seen;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "command did not reach the expected event: {seen:?}"
            );
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    }

    fn order(&self, id: &str) -> OrderAny {
        use nautilus_model::enums::TimeInForce;
        OrderTestBuilder::new(OrderType::Limit)
            .trader_id(self.trader_id)
            .strategy_id(StrategyId::from("FAULT-001"))
            .instrument_id(self.instrument_id)
            .client_order_id(ClientOrderId::from(id))
            .side(OrderSide::Buy)
            .quantity(Quantity::from("1.00"))
            .price(Price::from("0.600000"))
            .time_in_force(TimeInForce::Gtc)
            .build()
    }

    fn cache_order(&self, order: &OrderAny) {
        self.cache
            .borrow_mut()
            .add_order(order.clone(), None, Some(self.client_id), false)
            .expect("cache order");
    }

    fn submit(&self, order: &OrderAny) -> anyhow::Result<()> {
        use nautilus_common::clients::ExecutionClient;
        self.cache_order(order);
        ExecutionClient::submit_order(
            &self.client,
            nautilus_common::messages::execution::SubmitOrder::from_order(
                order,
                self.trader_id,
                Some(self.client_id),
                None,
                UUID4::new(),
                UnixNanos::default(),
            ),
        )
    }

    fn hold(&self, id: &ClientOrderId) -> Option<Decimal> {
        self.client
            .private
            .lock()
            .expect("private state")
            .ledger
            .client_reservation(*id)
    }
}

/// F1, F4 command half, F5 amend/cancel distinction, and F7 refusals.
///
/// The client is the constructor instance. Its registry is the one `attach_ready`
/// linked. Recovery stays incomplete (`ready` false, passive getter false) while
/// a retained fill notice is present and no hard fault exists.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn faultgate_submission_reaches_the_peer_until_the_first_fault() {
    use std::sync::atomic::Ordering;

    use nautilus_common::clients::ExecutionClient;
    use nautilus_model::{
        enums::{LiquiditySide, OmsType, TimeInForce},
        events::OrderFilled,
        identifiers::{PositionId, VenueOrderId},
        instruments::InstrumentAny,
        orders::OrderList,
        position::Position,
    };

    use super::super::{
        context::{CommandBlock, ReductionGate, VenueWrite},
        fill_registry::{CacheLookup, FillNotice, HARD_TRADE_FAULT_CAUSE},
    };

    let peer = ProofPeer::open().await;
    let mut desk = FaultgateDesk::open(&peer);
    assert!(
        !desk.client.ready.load(Ordering::Acquire),
        "bootstrap has not granted recovery"
    );
    assert!(
        !ExecutionClient::is_connected(&desk.client),
        "the passive getter stays false during incomplete recovery"
    );
    {
        let registry_handle = desk.registry();
        let mut registry = registry_handle.lock().expect("registry");
        registry
            .record_ws_notice(
                TradeId::from("faultgate-notice"),
                FillNotice {
                    instrument: Some(desk.instrument_id),
                    order: None,
                    conflicting_order: None,
                    disputed_order: None,
                    ticker: desk.instrument_id.symbol.to_string(),
                    ts_event: UnixNanos::from(1_792_207_890_000_000_000),
                    sequence: 1,
                    version: 0,

                    malformed_order: false,
                    contributed: None,
                },
            )
            .unwrap()
            .expect("new notice");
        assert!(
            registry.hard_trade_fault().is_none(),
            "a leading notice is quarantine"
        );
        assert!(
            registry.obligation_floor().is_some(),
            "the notice keeps an inclusive search bound"
        );
    }

    let trader_id = desk.trader_id;
    let instrument_id = desk.instrument_id;
    let reduce = move |id: &str, side: OrderSide, qty: &str| {
        let mut builder = OrderTestBuilder::new(OrderType::Limit);
        builder
            .trader_id(trader_id)
            .strategy_id(StrategyId::from("REDUCE-001"))
            .instrument_id(instrument_id)
            .client_order_id(ClientOrderId::from(id))
            .side(side)
            .quantity(Quantity::from(qty))
            .price(Price::from("0.600000"))
            .time_in_force(TimeInForce::Ioc)
            .reduce_only(true);
        builder.build()
    };
    desk.submit(&reduce("faultgate-no-net", OrderSide::Sell, "0.10"))
        .expect("absent account net is one denial");
    desk.until(|_, events| {
        events.iter().any(|event| {
            faultgate_reason(event)
                .is_some_and(|reason| reason.contains("does not reduce the account net"))
        })
    })
    .await;
    desk.client
        .private
        .lock()
        .expect("private state")
        .positions
        .insert(desk.instrument_id, Decimal::ONE);
    desk.submit(&reduce("faultgate-no-position", OrderSide::Sell, "0.10"))
        .expect("absent canonical capacity is one denial");
    desk.until(|_, events| {
        events.iter().any(|event| {
            faultgate_reason(event).is_some_and(|reason| {
                reason.contains("requires a strategy-owned canonical position")
            })
        })
    })
    .await;

    let position_id = PositionId::new(format!("{}-REDUCE-001", desk.instrument_id));
    let opening = OrderFilled::new(
        desk.trader_id,
        StrategyId::from("REDUCE-001"),
        desk.instrument_id,
        ClientOrderId::from("faultgate-opening"),
        VenueOrderId::from("faultgate-opening-venue"),
        desk.account_id,
        TradeId::from("faultgate-opening-fill"),
        OrderSide::Buy,
        OrderType::Limit,
        Quantity::from("1.00"),
        Price::from("0.600000"),
        Currency::USD(),
        LiquiditySide::Taker,
        UUID4::new(),
        UnixNanos::from(1),
        UnixNanos::from(2),
        false,
        Some(position_id),
        Some(piece6_money("0.0001")),
        None,
    );
    let position = Position::new(
        &InstrumentAny::BinaryOption(desk.definition.clone()),
        opening,
    );
    desk.cache
        .borrow_mut()
        .add_position_without_order(&position, OmsType::Netting)
        .expect("canonical position");
    {
        let mut state = desk.client.private.lock().expect("private state");
        state.positions.insert(desk.instrument_id, Decimal::ONE);
        let before = state.accounting_base();
        state.bump_accounting_base();
        let gate = ReductionGate {
            client_order_id: ClientOrderId::from("faultgate-stale-base"),
            instrument_id: desk.instrument_id,
            strategy_id: StrategyId::from("REDUCE-001"),
            side: OrderSide::Sell,
            quantity: Decimal::ONE,
            reduce_only: true,
            position_qty: Some(Decimal::ONE),
            accounting_base: before,
        };
        match state.command_block(VenueWrite::Create, &[gate]) {
            Some(CommandBlock::Reduction(reason)) => {
                assert_eq!(reason, "Kalshi reduce-only accounting base changed");
            }
            other => panic!("accounting base refusal, got {other:?}"),
        }
    }
    desk.submit(&reduce("faultgate-wrong-side", OrderSide::Buy, "0.10"))
        .expect("wrong-side reduction is one denial");
    desk.until(|_, events| {
        events.iter().any(|event| {
            faultgate_reason(event)
                .is_some_and(|reason| reason.contains("does not reduce the account net"))
        })
    })
    .await;
    desk.submit(&reduce("faultgate-oversized", OrderSide::Sell, "5.00"))
        .expect("oversized reduction is one denial");
    desk.until(|_, events| {
        events.iter().any(|event| {
            faultgate_reason(event).is_some_and(|reason| {
                reason.contains("exceeds the unreserved account net")
                    || reason.contains("exceeds the canonical position")
            })
        })
    })
    .await;

    let mut notice = serde_json::from_str::<serde_json::Value>(include_str!(
        "../../test_data/websocket_messages.json"
    ))
    .expect("fixtures")["position_small"]
        .clone();
    notice["msg"]["market_ticker"] = serde_json::json!(desk.instrument_id.symbol.as_str());
    let message: crate::websocket::messages::KalshiWsMessage =
        serde_json::from_value(notice).expect("position notice");
    desk.client
        .private
        .lock()
        .expect("private state")
        .test_notice(&message, false)
        .expect("target position notice");
    let waiting = desk
        .submit(&reduce("faultgate-pending-notice", OrderSide::Sell, "0.10"))
        .expect_err("pending target position");
    assert!(
        waiting
            .to_string()
            .contains("waits for the target position notice"),
        "{waiting}"
    );
    desk.client
        .private
        .lock()
        .expect("private state")
        .notices_positions
        .remove(&desk.instrument_id);

    let targets_before = peer.http_targets.lock().expect("targets").clone();
    assert_eq!(
        faultgate_path_count(&targets_before, "POST", "/portfolio/events/orders"),
        0,
        "independent refusals do not write"
    );

    desk.submit(&reduce("faultgate-reduce", OrderSide::Sell, "0.10"))
        .expect("eligible reduce-only");
    desk.until(|desk, events| {
        events.iter().any(|event| {
            matches!(event, OrderEventAny::Accepted(accepted)
                if accepted.client_order_id == ClientOrderId::from("faultgate-reduce"))
        }) || desk
            .client
            .private
            .lock()
            .expect("private state")
            .orders
            .get(&ClientOrderId::from("faultgate-reduce"))
            .is_some_and(|order| order.order.venue_order_id().is_some())
    })
    .await;
    let after_reduce = peer.http_targets.lock().expect("targets").clone();
    assert_eq!(
        faultgate_path_count(&after_reduce, "POST", "/portfolio/events/orders"),
        1,
        "one reduce-only create reached the peer: {after_reduce:?}"
    );
    assert!(
        desk.registry()
            .lock()
            .expect("registry")
            .hard_trade_fault()
            .is_none(),
        "the reduce-only write did not latch"
    );

    let single = desk.order("faultgate-single");
    desk.submit(&single)
        .expect("single create during quarantine");
    desk.until(|desk, _| {
        desk.client
            .private
            .lock()
            .expect("private state")
            .orders
            .get(&ClientOrderId::from("faultgate-single"))
            .is_some_and(|order| order.order.venue_order_id().is_some())
    })
    .await;
    let single_hold = desk
        .hold(&ClientOrderId::from("faultgate-single"))
        .expect("single hold");
    assert_eq!(
        single_hold.normalize(),
        Decimal::new(60, 2).normalize(),
        "buy hold is quantity times YES price"
    );

    let list_b = OrderTestBuilder::new(OrderType::Limit)
        .trader_id(desk.trader_id)
        .strategy_id(StrategyId::from("FAULT-001"))
        .instrument_id(desk.instrument_id)
        .client_order_id(ClientOrderId::from("faultgate-list-b"))
        .side(OrderSide::Buy)
        .quantity(Quantity::from("0.20"))
        .price(Price::from("0.600000"))
        .time_in_force(TimeInForce::Gtc)
        .build();
    let list_a = OrderTestBuilder::new(OrderType::Limit)
        .trader_id(desk.trader_id)
        .strategy_id(StrategyId::from("FAULT-001"))
        .instrument_id(desk.instrument_id)
        .client_order_id(ClientOrderId::from("faultgate-list-a"))
        .side(OrderSide::Buy)
        .quantity(Quantity::from("0.10"))
        .price(Price::from("0.600000"))
        .time_in_force(TimeInForce::Gtc)
        .build();
    desk.cache_order(&list_a);
    desk.cache_order(&list_b);
    let list_command = UUID4::new();
    let order_list = OrderList::new(
        nautilus_model::identifiers::OrderListId::new("FAULT-LIST"),
        desk.instrument_id,
        StrategyId::from("FAULT-001"),
        vec![list_a.client_order_id(), list_b.client_order_id()],
        UnixNanos::from(1),
    );
    ExecutionClient::submit_order_list(
        &desk.client,
        nautilus_common::messages::execution::SubmitOrderList::new(
            desk.trader_id,
            Some(desk.client_id),
            StrategyId::from("FAULT-001"),
            order_list,
            vec![
                nautilus_model::events::OrderInitialized::from(&list_a),
                nautilus_model::events::OrderInitialized::from(&list_b),
            ],
            None,
            None,
            None,
            list_command,
            UnixNanos::from(1),
            None,
        ),
    )
    .expect("list create during quarantine");
    desk.until(|desk, _| {
        let state = desk.client.private.lock().expect("private state");
        ["faultgate-list-a", "faultgate-list-b"].iter().all(|id| {
            state
                .orders
                .get(&ClientOrderId::from(*id))
                .is_some_and(|order| order.order.venue_order_id().is_some())
        })
    })
    .await;
    let after_list = peer.http_targets.lock().expect("targets").clone();
    assert_eq!(
        faultgate_path_count(&after_list, "POST", "/portfolio/events/orders"),
        2,
        "single and reduce-only each wrote once: {after_list:?}"
    );
    assert_eq!(
        faultgate_path_count(&after_list, "POST", "/portfolio/events/orders/batched"),
        1,
        "the list wrote once: {after_list:?}"
    );

    let amend_command = UUID4::new();
    ExecutionClient::modify_order(
        &desk.client,
        nautilus_common::messages::execution::ModifyOrder::new(
            desk.trader_id,
            Some(desk.client_id),
            StrategyId::from("FAULT-001"),
            desk.instrument_id,
            ClientOrderId::from("faultgate-single"),
            None,
            None,
            Some(Price::from("0.550000")),
            None,
            amend_command,
            UnixNanos::from(3),
            None,
            None,
        ),
    )
    .expect("amend while quarantined");
    desk.until(|_, _| {
        peer.http_targets
            .lock()
            .expect("targets")
            .iter()
            .any(|target| {
                target.starts_with("POST /portfolio/events/orders/") && target.contains("/amend")
            })
    })
    .await;
    let after_amend = peer.http_targets.lock().expect("targets").clone();
    assert!(
        after_amend.iter().any(|target| {
            target.starts_with("POST /portfolio/events/orders/") && target.contains("/amend")
        }),
        "quarantine allows the amend: {after_amend:?}"
    );

    let event_id = UUID4::new();
    let fault_client = ClientOrderId::from("faultgate-fill");
    let fault_trade = TradeId::from("faultgate-trade");
    {
        let registry_handle = desk.registry();
        let mut registry = registry_handle.lock().expect("registry");
        registry.observe_bound(
            fault_client,
            fault_trade,
            UnixNanos::from(4),
            true,
            Some(VenueOrderId::from("faultgate-venue")),
            Some(desk.instrument_id),
        );
        assert!(
            registry
                .offer(fault_client, fault_trade, event_id, None, || Ok(()))
                .unwrap()
        );

        assert!(registry.record_decline(
            fault_client,
            fault_trade,
            event_id,
            CacheLookup::Missing,
            UnixNanos::from(4),
            Some(VenueOrderId::from("faultgate-venue")),
            Some(desk.instrument_id),
        ));
        let fault = registry
            .hard_trade_fault()
            .expect("verified decline latches");
        assert_eq!(fault.client, fault_client);
        assert_eq!(fault.trade, fault_trade);
        assert_eq!(fault.event, event_id);
        assert_eq!(fault.cause, HARD_TRADE_FAULT_CAUSE);
        let second = UUID4::new();
        let second_trade = TradeId::from("faultgate-trade-2");
        registry.observe_bound(
            fault_client,
            second_trade,
            UnixNanos::from(5),
            true,
            Some(VenueOrderId::from("faultgate-venue")),
            Some(desk.instrument_id),
        );
        assert!(
            registry
                .offer(fault_client, second_trade, second, None, || Ok(()))
                .unwrap()
        );

        assert!(registry.record_decline(
            fault_client,
            second_trade,
            second,
            CacheLookup::Missing,
            UnixNanos::from(5),
            Some(VenueOrderId::from("faultgate-venue")),
            Some(desk.instrument_id),
        ));
        assert_eq!(
            registry.hard_trade_fault().expect("first fault").event,
            event_id
        );
    }
    {
        let state = desk.client.private.lock().expect("private state");
        assert!(state.command_allows(VenueWrite::DecreaseOrCancel, &[]));
        assert!(state.command_block(VenueWrite::Amend, &[]).is_some());
        assert!(state.command_block(VenueWrite::Create, &[]).is_some());
    }
    assert!(
        desk.registry()
            .lock()
            .expect("registry")
            .hard_trade_fault()
            .is_some()
    );
    assert!(
        !desk.client.ready.load(Ordering::Acquire),
        "the fault does not grant recovery"
    );

    let writes_at_fault = peer.http_targets.lock().expect("targets").len();
    let refused = desk.order("faultgate-refused");
    desk.submit(&refused)
        .expect("local refusal is asynchronous");
    let denied = desk
        .until(|_, events| {
            events.iter().any(|event| {
                faultgate_reason(event).is_some_and(|reason| {
                    reason.contains("Kalshi submission is blocked by a hard trade fault")
                })
            })
        })
        .await;
    let refusal = denied
        .iter()
        .find_map(faultgate_reason)
        .expect("denial event");
    assert!(
        refusal.contains("Kalshi submission is blocked by a hard trade fault"),
        "{refusal}"
    );
    assert!(
        desk.hold(&ClientOrderId::from("faultgate-refused"))
            .is_none()
    );
    let after_refusal = peer.http_targets.lock().expect("targets").clone();
    assert_eq!(
        after_refusal.len(),
        writes_at_fault,
        "the refused create does not reach the peer: {after_refusal:?}"
    );

    let refused_amend = UUID4::new();
    ExecutionClient::modify_order(
        &desk.client,
        nautilus_common::messages::execution::ModifyOrder::new(
            desk.trader_id,
            Some(desk.client_id),
            StrategyId::from("FAULT-001"),
            desk.instrument_id,
            ClientOrderId::from("faultgate-list-a"),
            None,
            None,
            Some(Price::from("0.560000")),
            None,
            refused_amend,
            UnixNanos::from(4),
            None,
            None,
        ),
    )
    .expect("amend refusal is asynchronous");
    let amend_denied = desk
        .until(|_, events| {
            events.iter().any(|event| {
                matches!(event, OrderEventAny::ModifyDenied(denied)
                    if denied.causation_id == Some(refused_amend))
            })
        })
        .await;
    let amend_reason = amend_denied
        .iter()
        .find_map(faultgate_reason)
        .expect("amend denial");
    assert!(
        amend_reason.contains("Kalshi change is blocked by a hard trade fault"),
        "{amend_reason}"
    );
    assert_eq!(
        peer.http_targets.lock().expect("targets").len(),
        writes_at_fault,
        "the refused amend does not reach the peer"
    );

    let cancel_before = faultgate_path_count(
        &peer.http_targets.lock().expect("targets"),
        "DELETE",
        "/portfolio/events/orders/faultgate-list-b",
    );
    ExecutionClient::cancel_order(
        &desk.client,
        nautilus_common::messages::execution::CancelOrder::new(
            desk.trader_id,
            Some(desk.client_id),
            StrategyId::from("FAULT-001"),
            desk.instrument_id,
            ClientOrderId::from("faultgate-list-b"),
            None,
            UUID4::new(),
            UnixNanos::from(5),
            None,
            None,
        ),
    )
    .expect("cancel under a trade fault");
    desk.until(|_, _| {
        faultgate_path_count(
            &peer.http_targets.lock().expect("targets"),
            "DELETE",
            "/portfolio/events/orders/faultgate-list-b",
        ) > cancel_before
    })
    .await;

    desk.client
        .private
        .lock()
        .expect("private state")
        .invalidate();
    assert_eq!(
        desk.registry()
            .lock()
            .expect("registry")
            .hard_trade_fault()
            .expect("reset leaves the latch")
            .event,
        event_id
    );

    let mut fresh = FaultgateDesk::open(&peer);
    assert!(
        fresh
            .registry()
            .lock()
            .expect("registry")
            .hard_trade_fault()
            .is_none(),
        "a fresh client has no latch"
    );
    let fresh_order = fresh.order("faultgate-fresh");
    fresh.submit(&fresh_order).expect("fresh client create");
    fresh
        .until(|desk, _| {
            desk.client
                .private
                .lock()
                .expect("private state")
                .orders
                .get(&ClientOrderId::from("faultgate-fresh"))
                .is_some_and(|order| order.order.venue_order_id().is_some())
        })
        .await;
    fresh
        .client
        .private
        .lock()
        .expect("private state")
        .barrier
        .lock()
        .expect("barrier")
        .block();
    let blocked_writes = peer.http_targets.lock().expect("targets").len();
    fresh
        .submit(&fresh.order("faultgate-settlement-create"))
        .expect("settlement refusal is asynchronous");
    fresh
        .until(|_, events| {
            events.iter().any(|event| {
                faultgate_reason(event).is_some_and(|reason| {
                    reason.contains("Kalshi submission is blocked by settlement authority")
                })
            })
        })
        .await;
    ExecutionClient::cancel_order(
        &fresh.client,
        nautilus_common::messages::execution::CancelOrder::new(
            fresh.trader_id,
            Some(fresh.client_id),
            StrategyId::from("FAULT-001"),
            fresh.instrument_id,
            ClientOrderId::from("faultgate-fresh"),
            None,
            UUID4::new(),
            UnixNanos::from(6),
            None,
            None,
        ),
    )
    .expect("settlement cancel refusal is asynchronous");
    fresh
        .until(|_, events| {
            events.iter().any(|event| {
                faultgate_reason(event).is_some_and(|reason| {
                    reason.contains("Kalshi change is blocked by settlement authority")
                })
            })
        })
        .await;
    assert_eq!(
        peer.http_targets.lock().expect("targets").len(),
        blocked_writes,
        "settlement blocks the create and the cancel"
    );
    let balance = desk
        .client
        .private
        .lock()
        .expect("private state")
        .ledger
        .balance()
        .expect("balance");
    assert!(balance.free.as_decimal() >= Decimal::ZERO);
    assert!(balance.locked.as_decimal() <= balance.total.as_decimal());

    drop(fresh);
    drop(desk);
    peer.shutdown().await;
}

#[derive(Clone, Copy)]
enum FaultgateHttpMode {
    ParkLimits,
    ParkBatch,
    ParkChangeRateLimit,
    RejectBalance,
    ChangeResponse(u16, &'static str),
}

struct FaultgateHttp {
    base: String,
    targets: Arc<Mutex<Vec<String>>>,
    parked: Arc<AtomicBool>,
    open: Arc<AtomicBool>,
    wake: Arc<tokio::sync::Notify>,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for FaultgateHttp {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl FaultgateHttp {
    async fn open(mode: FaultgateHttpMode) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let targets = Arc::new(Mutex::new(Vec::new()));
        let parked = Arc::new(AtomicBool::new(false));
        let open = Arc::new(AtomicBool::new(false));
        let wake = Arc::new(tokio::sync::Notify::new());
        let observed = Arc::clone(&targets);
        let parked_flag = Arc::clone(&parked);
        let open_flag = Arc::clone(&open);
        let wake_flag = Arc::clone(&wake);
        let task = tokio::spawn(async move {
            use tokio::io::{AsyncReadExt, AsyncWriteExt};

            let mut fixtures: serde_json::Value =
                serde_json::from_str(include_str!("../../test_data/rest_responses.json")).unwrap();
            if matches!(mode, FaultgateHttpMode::ParkBatch) {
                fixtures["limits"]["write"]["bucket_capacity"] = 11.into();
                fixtures["limits"]["write"]["refill_rate"] = 1_000_000.into();
                fixtures["costs"]["default_cost"] = 11.into();
                fixtures["costs"]["endpoint_costs"] = serde_json::json!([]);
            }
            let mut held_limits = false;
            let mut held_batch = false;
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    return;
                };
                let mut request = Vec::new();
                while !request.ends_with(b"\r\n\r\n") {
                    if socket
                        .read_u8()
                        .await
                        .map(|byte| request.push(byte))
                        .is_err()
                    {
                        break;
                    }
                }
                if request.is_empty() {
                    continue;
                }
                let Ok(head) = String::from_utf8(request.clone()) else {
                    continue;
                };
                let Some(line) = head.lines().next() else {
                    continue;
                };
                let mut parts = line.split_whitespace();
                let Some(method) = parts.next() else {
                    continue;
                };
                let Some(target) = parts.next() else {
                    continue;
                };
                let mut length = 0usize;
                for header in head.lines() {
                    if let Some(rest) = header.to_ascii_lowercase().strip_prefix("content-length:")
                    {
                        length = rest.trim().parse().unwrap_or(0);
                    }
                }
                let mut payload = vec![0u8; length];
                if length > 0 && socket.read_exact(&mut payload).await.is_err() {
                    continue;
                }
                let payload = String::from_utf8_lossy(&payload);
                observed
                    .lock()
                    .expect("targets")
                    .push(format!("{method} {target}"));
                let path = target.split('?').next().unwrap_or(target);
                let amendment = method == "POST"
                    && path == "/portfolio/events/orders/faultgate-maker-venue/amend";
                let park = match mode {
                    FaultgateHttpMode::ParkLimits => {
                        method == "GET" && path == "/account/limits" && !held_limits
                    }
                    FaultgateHttpMode::ParkBatch => {
                        method == "POST"
                            && path == "/portfolio/events/orders/batched"
                            && !held_batch
                    }
                    FaultgateHttpMode::ParkChangeRateLimit => amendment,
                    FaultgateHttpMode::RejectBalance | FaultgateHttpMode::ChangeResponse(..) => {
                        false
                    }
                };
                if park {
                    if method == "GET" {
                        held_limits = true;
                    } else {
                        held_batch = true;
                    }
                    parked_flag.store(true, Ordering::Release);
                    while !open_flag.load(Ordering::Acquire) {
                        wake_flag.notified().await;
                    }
                }
                let (status, body) = if matches!(mode, FaultgateHttpMode::RejectBalance)
                    && method == "POST"
                    && path == "/portfolio/events/orders"
                {
                    (400, serde_json::json!({"code": "insufficient_balance"}))
                } else if matches!(mode, FaultgateHttpMode::ParkChangeRateLimit) && amendment {
                    (429, serde_json::json!({"code": "too_many_requests"}))
                } else if let FaultgateHttpMode::ChangeResponse(status, code) = mode
                    && matches!(
                        (method, path),
                        ("DELETE", "/portfolio/events/orders/faultgate-maker-venue")
                            | (
                                "POST",
                                "/portfolio/events/orders/faultgate-maker-venue/amend"
                            )
                    )
                {
                    (status, serde_json::json!({"code": code}))
                } else if method == "GET" && path == "/account/limits" {
                    (200, fixtures["limits"].clone())
                } else if method == "GET" && path == "/account/endpoint_costs" {
                    (200, fixtures["costs"].clone())
                } else if method == "GET" || method == "HEAD" {
                    (404, serde_json::json!({"code": "not_found"}))
                } else {
                    let ts_ms =
                        if path.starts_with("/portfolio/events/orders/faultgate-maker-venue") {
                            head.lines()
                                .find_map(|line| {
                                    let (name, value) = line.split_once(':')?;
                                    name.eq_ignore_ascii_case(
                                        crate::common::consts::KALSHI_ACCESS_TIMESTAMP_HEADER,
                                    )
                                    .then(|| value.trim().parse::<i64>().unwrap() + 1)
                                })
                                .unwrap()
                        } else {
                            1_792_800_000_000
                        };
                    (200, write_ack(method, target, &payload, ts_ms))
                };
                let body = body.to_string();
                let response = format!(
                    "HTTP/1.1 {status} Response\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = socket.write_all(response.as_bytes()).await;
            }
        });
        Self {
            base: format!("http://{address}"),
            targets,
            parked,
            open,
            wake,
            task,
        }
    }

    fn release(&self) {
        self.open.store(true, Ordering::Release);
        self.wake.notify_waiters();
    }
}

fn faultgate_seed_maker(desk: &mut FaultgateDesk) -> OrderAny {
    let mut order = OrderTestBuilder::new(OrderType::Limit)
        .trader_id(desk.trader_id)
        .strategy_id("FAULT-001".into())
        .instrument_id(desk.instrument_id)
        .client_order_id("faultgate-maker".into())
        .side(OrderSide::Buy)
        .quantity(Quantity::from("1.25"))
        .price(Price::from("0.600000"))
        .time_in_force(nautilus_model::enums::TimeInForce::Gtc)
        .post_only(true)
        .build();
    desk.cache_order(&order);
    let id = order.client_order_id();
    {
        let mut state = desk.client.private.lock().unwrap();
        state
            .submit(
                &mut order,
                "0.75".parse().unwrap(),
                None,
                &desk.client.emitter,
            )
            .unwrap();
        state
            .acknowledge(
                id,
                VenueOrderId::from("faultgate-maker-venue"),
                order.ts_last(),
                Decimal::ZERO,
                &desk.client.emitter,
            )
            .unwrap();
    }
    assert!(matches!(
        desk.drain().as_slice(),
        [OrderEventAny::Submitted(_), OrderEventAny::Accepted(_)]
    ));
    desk.cache.borrow().order(&id).unwrap().clone()
}

fn faultgate_change(order: &OrderAny, amend: bool) -> super::super::mutation::Command {
    use nautilus_common::messages::execution::{CancelOrder, ModifyOrder};

    use super::super::mutation::Command;

    if amend {
        Command::Modify(ModifyOrder::new(
            order.trader_id(),
            None,
            order.strategy_id(),
            order.instrument_id(),
            order.client_order_id(),
            order.venue_order_id(),
            None,
            Some(Price::from("0.55")),
            None,
            UUID4::new(),
            UnixNanos::default(),
            None,
            None,
        ))
    } else {
        Command::Cancel(CancelOrder::new(
            order.trader_id(),
            None,
            order.strategy_id(),
            order.instrument_id(),
            order.client_order_id(),
            order.venue_order_id(),
            UUID4::new(),
            UnixNanos::default(),
            None,
            None,
        ))
    }
}

fn assert_faultgate_maker(desk: &FaultgateDesk, initial: &OrderAny) {
    use nautilus_model::enums::OrderStatus;

    let id = initial.client_order_id();
    let state = desk.client.private.lock().unwrap();
    let cache = desk.cache.borrow();
    let cached = cache.order(&id).unwrap();
    for order in [&state.orders[&id].order, &cached] {
        assert_eq!(order.status(), OrderStatus::Accepted);
        assert!(order.is_post_only());
        assert_eq!(order.venue_order_id(), initial.venue_order_id());
        assert_eq!(order.price(), initial.price());
        assert_eq!(order.quantity(), initial.quantity());
        assert_eq!(order.filled_qty(), initial.filled_qty());
        assert_eq!(order.leaves_qty(), initial.leaves_qty());
    }
    assert_eq!(
        state.ledger.client_reservation(id),
        Some("0.75".parse().unwrap())
    );
    let balance = state.ledger.balance().unwrap();
    assert_eq!(
        [balance.total, balance.locked, balance.free],
        ["100", "0.75", "99.25"].map(piece6_money)
    );
}

#[rstest]
#[case::cancel_bucket(429, "too_many_requests", false, false, true)]
#[case::cancel_route_failure(429, "too_many_requests", false, true, false)]
#[case::cancel_unknown_429(429, "unknown_quota", false, false, true)]
#[case::cancel_server_failure(503, "too_many_requests", false, false, false)]
#[case::amend_bucket(429, "too_many_requests", true, false, true)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn individual_change_quota_outcome_preserves_command_authority(
    #[case] status: u16,
    #[case] code: &'static str,
    #[case] amend: bool,
    #[case] close_receiver: bool,
    #[case] rejected: bool,
) {
    use nautilus_model::events::OrderEventType::{CancelRejected, ModifyRejected};

    use super::super::{stream::PrivateStreamCommand, submit::RATE_LIMITED_REASON};

    let peer = ProofPeer::open().await;
    let http = FaultgateHttp::open(FaultgateHttpMode::ChangeResponse(status, code)).await;
    let mut desk = FaultgateDesk::open_at(&peer, Some(http.base.clone()));
    let order = faultgate_seed_maker(&mut desk);
    let (refresh, mut requests) = tokio::sync::mpsc::unbounded_channel();
    desk.client.refresh = Some(refresh);
    if close_receiver {
        desk.events.close();
    }

    let command = faultgate_change(&order, amend);
    let mutation = desk.client.prepare_change(&command, &order).unwrap();
    mutation.run().await;

    assert_eq!(desk.events.len(), usize::from(rejected));
    let events = desk.drain();
    if rejected {
        let event = &events[0];
        assert_eq!(
            event.event_type(),
            if amend {
                ModifyRejected
            } else {
                CancelRejected
            }
        );
        let event = event.clone().into_boxed();
        assert_eq!(event.trader_id(), order.trader_id());
        assert_eq!(event.strategy_id(), order.strategy_id());
        assert_eq!(event.instrument_id(), order.instrument_id());
        assert_eq!(event.client_order_id(), order.client_order_id());
        assert_eq!(event.venue_order_id(), order.venue_order_id());
        assert_eq!(event.account_id(), Some(desk.account_id));
        assert_eq!(event.causation_id(), Some(command.id()));
        assert_eq!(event.reason().unwrap().as_str(), RATE_LIMITED_REASON);
    } else {
        assert!(events.is_empty());
        assert!(matches!(
            requests.try_recv(),
            Ok(PrivateStreamCommand::Refresh)
        ));
    }
    assert!(matches!(
        requests.try_recv(),
        Err(tokio::sync::mpsc::error::TryRecvError::Empty)
    ));
    assert!(!desk.client.ready.load(Ordering::Acquire));
    {
        let state = desk.client.private.lock().unwrap();
        let pending = state.mutations.get(&order.client_order_id());
        if rejected {
            assert!(pending.is_none());
        } else {
            let pending = pending.expect("original claim remains outstanding");
            assert_eq!(pending.command_id, command.id());
            assert!(pending.dispatched);
            assert!(pending.acknowledgement.is_none());
        }
        assert!(state.mutations_dispatched.contains(&command.id()));
    }
    assert_faultgate_maker(&desk, &order);
    peer.shutdown().await;
}

#[rstest]
#[case::partial_fill(Some("0.25"))]
#[case::complete_fill(Some("1.25"))]
#[case::newer_claim(None)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn late_mutation_429_preserves_fills_and_newer_claims(#[case] filled: Option<&str>) {
    use nautilus_common::testing::wait_until_async;
    use nautilus_model::events::OrderUpdated;

    use super::super::submit::RATE_LIMITED_REASON;

    let peer = ProofPeer::open().await;
    let http = FaultgateHttp::open(FaultgateHttpMode::ParkChangeRateLimit).await;
    let mut desk = FaultgateDesk::open_at(&peer, Some(http.base.clone()));
    let order = faultgate_seed_maker(&mut desk);
    let id = order.client_order_id();
    let (refresh, mut requests) = tokio::sync::mpsc::unbounded_channel();
    desk.client.refresh = Some(refresh);
    let command = faultgate_change(&order, true);
    let mutation = desk.client.prepare_change(&command, &order).unwrap();
    let task = tokio::spawn(mutation.run());
    wait_until_async(
        || async { http.parked.load(Ordering::Acquire) },
        Duration::from_secs(5),
    )
    .await;

    let now = get_atomic_clock_realtime().get_time_ns();
    if let Some(qty) = filled {
        block6_cache_fill(&desk.cache, id, TradeId::from("fill-before-429"), qty, now);
    } else {
        let update = OrderUpdated::new(
            order.trader_id(),
            order.strategy_id(),
            order.instrument_id(),
            id,
            Quantity::from("1.00"),
            UUID4::new(),
            now,
            now,
            false,
            order.venue_order_id(),
            order.account_id(),
            Some(Price::from("0.58")),
            None,
            None,
            false,
        );
        desk.cache
            .borrow_mut()
            .update_order(&OrderEventAny::Updated(update))
            .unwrap();
    }

    let current = desk.cache.borrow().order_owned(&id).unwrap();
    desk.client.private.lock().unwrap().restore(current.clone());
    let newer = filled.is_none().then(|| {
        assert_eq!(current.price(), Some(Price::from("0.58")));
        assert_eq!(current.quantity(), Quantity::from("1.00"));
        let command = faultgate_change(&current, true);
        desk.client.prepare_change(&command, &current).unwrap()
    });

    http.release();
    task.await.unwrap();

    let events = desk.drain();
    if filled == Some("0.25") {
        let [OrderEventAny::ModifyRejected(event)] = events.as_slice() else {
            panic!("expected the matching amendment rejection: {events:?}");
        };
        assert_eq!(event.causation_id, Some(command.id()));
    } else {
        assert!(events.is_empty());
    }
    assert!(matches!(
        requests.try_recv(),
        Err(tokio::sync::mpsc::error::TryRecvError::Empty)
    ));
    {
        let state = desk.client.private.lock().unwrap();
        let pending = state.mutations.get(&id);
        assert_eq!(
            pending.map(|pending| pending.command_id),
            newer.as_ref().map(|mutation| mutation.command.id())
        );
        if let Some(pending) = pending {
            assert!(!pending.dispatched);
            assert!(pending.acknowledgement.is_none());
            assert!(pending.terms.is_none());
        }
        assert!(state.mutations_dispatched.contains(&command.id()));
        let cached = desk.cache.borrow().order_owned(&id).unwrap();
        for result in [&cached, &state.orders[&id].order] {
            assert_eq!(result.status(), current.status());
            assert_eq!(result.price(), current.price());
            assert_eq!(result.quantity(), current.quantity());
            assert_eq!(result.filled_qty(), current.filled_qty());
            assert_eq!(result.leaves_qty(), current.leaves_qty());
            assert_eq!(result.trade_ids(), current.trade_ids());
        }
    }
    let amend_path = "/portfolio/events/orders/faultgate-maker-venue/amend";
    assert_eq!(
        faultgate_path_count(&http.targets.lock().unwrap(), "POST", amend_path),
        1
    );

    if let Some(newer) = newer {
        let command_id = newer.command.id();
        newer.run().await;

        let events = desk.drain();
        let [OrderEventAny::ModifyRejected(event)] = events.as_slice() else {
            panic!("expected the newer amendment rejection: {events:?}");
        };
        assert_eq!(event.client_order_id, id);
        assert_eq!(event.causation_id, Some(command_id));
        assert_eq!(event.reason.as_str(), RATE_LIMITED_REASON);
        let state = desk.client.private.lock().unwrap();
        assert!(!state.mutations.contains_key(&id));
        assert_eq!(
            faultgate_path_count(&http.targets.lock().unwrap(), "POST", amend_path),
            2
        );
    }
    peer.shutdown().await;
}

#[rstest]
#[case::create_admission(true, false)]
#[case::amend_admission(false, false)]
#[case::amend_post_quota(false, true)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn prepared_command_revalidates_transport_before_write(
    #[case] create: bool,
    #[case] post_quota: bool,
) {
    use nautilus_common::{messages::execution::SubmitOrder, testing::wait_until_async};

    let peer = ProofPeer::open().await;
    let http = FaultgateHttp::open(FaultgateHttpMode::ParkLimits).await;
    let mut desk = FaultgateDesk::open_at(&peer, Some(http.base.clone()));
    let maker = faultgate_seed_maker(&mut desk);
    let ws = &peer.ws;
    let stop_socket = |epoch| async move {
        assert_eq!(ws.connection_epoch(), Some(epoch));
        ws.stop().await.unwrap();
        assert_ne!(ws.connection_epoch(), Some(epoch));
    };

    if create {
        let order = desk.order("faultgate-unsent-create");
        desk.cache_order(&order);
        let command = SubmitOrder::from_order(
            &order,
            desk.trader_id,
            Some(desk.client_id),
            None,
            UUID4::new(),
            UnixNanos::default(),
        );
        let submission = desk.client.submission(order, &command).unwrap().unwrap();
        stop_socket(submission.epoch).await;
        submission.run().await;
        let events = desk.drain();
        let [OrderEventAny::Denied(event)] = events.as_slice() else {
            panic!("expected one local create denial: {events:?}");
        };
        assert_eq!(event.client_order_id, command.client_order_id);
        assert_eq!(event.trader_id, command.trader_id);
        assert_eq!(event.strategy_id, command.strategy_id);
        assert_eq!(event.instrument_id, command.instrument_id);
        assert_eq!(event.causation_id, None);
        assert!(event.reason.contains("active execution connection"));
        assert!(desk.hold(&command.client_order_id).is_none());
    } else {
        let command = faultgate_change(&maker, true);
        let mutation = desk.client.prepare_change(&command, &maker).unwrap();
        let epoch = mutation.epoch;
        if post_quota {
            let task = tokio::spawn(mutation.run());
            wait_until_async(
                || async { http.parked.load(Ordering::Acquire) },
                Duration::from_secs(5),
            )
            .await;
            stop_socket(epoch).await;
            http.release();
            task.await.unwrap();
        } else {
            stop_socket(epoch).await;
            mutation.run().await;
        }
        let events = desk.drain();
        let [OrderEventAny::ModifyDenied(event)] = events.as_slice() else {
            panic!("expected one local amend denial: {events:?}");
        };
        assert_eq!(event.client_order_id, maker.client_order_id());
        assert_eq!(event.venue_order_id, maker.venue_order_id());
        assert_eq!(event.account_id, Some(desk.account_id));
        assert_eq!(event.causation_id, Some(command.id()));
    }
    assert!(
        http.targets
            .lock()
            .unwrap()
            .iter()
            .all(|target| target.starts_with("GET "))
    );
    assert_faultgate_maker(&desk, &maker);
    peer.shutdown().await;
}

fn faultgate_seed_long(desk: &FaultgateDesk, strategy: &str) {
    use nautilus_model::{
        enums::{LiquiditySide, OmsType},
        events::OrderFilled,
        identifiers::{PositionId, VenueOrderId},
        instruments::InstrumentAny,
        position::Position,
    };

    let position_id = PositionId::new(format!("{}-{strategy}", desk.instrument_id));
    let opening = OrderFilled::new(
        desk.trader_id,
        StrategyId::from(strategy),
        desk.instrument_id,
        ClientOrderId::from(format!("faultgate-open-{strategy}")),
        VenueOrderId::from(format!("faultgate-open-venue-{strategy}")),
        desk.account_id,
        TradeId::from(format!("faultgate-open-fill-{strategy}")),
        OrderSide::Buy,
        OrderType::Limit,
        Quantity::from("1.00"),
        Price::from("0.600000"),
        Currency::USD(),
        LiquiditySide::Taker,
        UUID4::new(),
        UnixNanos::from(1),
        UnixNanos::from(2),
        false,
        Some(position_id),
        Some(piece6_money("0.0001")),
        None,
    );
    let position = Position::new(
        &InstrumentAny::BinaryOption(desk.definition.clone()),
        opening,
    );
    desk.cache
        .borrow_mut()
        .add_position_without_order(&position, OmsType::Netting)
        .expect("canonical position");
    desk.client
        .private
        .lock()
        .expect("private state")
        .positions
        .insert(desk.instrument_id, Decimal::ONE);
}

fn faultgate_latch(registry: &mut FillRegistry, instrument: InstrumentId) -> UUID4 {
    use super::super::fill_registry::{CacheLookup, HARD_TRADE_FAULT_CAUSE};

    let event_id = UUID4::new();
    let client = ClientOrderId::from("faultgate-parked-fill");
    let trade = TradeId::from("faultgate-parked-trade");
    let venue = VenueOrderId::from("faultgate-parked-venue");
    registry.observe_bound(
        client,
        trade,
        UnixNanos::from(4),
        true,
        Some(venue),
        Some(instrument),
    );
    assert!(
        registry
            .offer(client, trade, event_id, None, || Ok(()))
            .unwrap()
    );

    assert!(registry.record_decline(
        client,
        trade,
        event_id,
        CacheLookup::Missing,
        UnixNanos::from(4),
        Some(venue),
        Some(instrument),
    ));
    let fault = registry
        .hard_trade_fault()
        .expect("verified decline latches");
    assert_eq!(fault.client, client);
    assert_eq!(fault.trade, trade);
    assert_eq!(fault.event, event_id);
    assert_eq!(fault.cause, HARD_TRADE_FAULT_CAUSE);
    event_id
}

/// F5. An admitted reduce-only create is already `OrderSubmitted` when quota
/// discovery is still parked. The live post-quota check sees the fault.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn faultgate_post_quota_check_refuses_the_admitted_write() {
    use nautilus_model::enums::TimeInForce;

    let peer = ProofPeer::open().await;
    let http = FaultgateHttp::open(FaultgateHttpMode::ParkLimits).await;
    let mut desk = FaultgateDesk::open_at(&peer, Some(http.base.clone()));
    faultgate_seed_long(&desk, "REDUCE-001");
    let reduce = OrderTestBuilder::new(OrderType::Limit)
        .trader_id(desk.trader_id)
        .strategy_id(StrategyId::from("REDUCE-001"))
        .instrument_id(desk.instrument_id)
        .client_order_id(ClientOrderId::from("faultgate-parked-reduce"))
        .side(OrderSide::Sell)
        .quantity(Quantity::from("0.10"))
        .price(Price::from("0.600000"))
        .time_in_force(TimeInForce::Ioc)
        .reduce_only(true)
        .build();
    desk.submit(&reduce).expect("admitted reduce-only");
    desk.until(|desk, events| {
        http.parked.load(Ordering::Acquire)
            && events.iter().any(|event| {
                matches!(event, OrderEventAny::Submitted(submitted)
                    if submitted.client_order_id == ClientOrderId::from("faultgate-parked-reduce"))
            })
            && desk
                .hold(&ClientOrderId::from("faultgate-parked-reduce"))
                .is_some()
    })
    .await;
    {
        let registry = desk.registry();
        let mut registry = registry.lock().expect("registry");
        faultgate_latch(&mut registry, desk.instrument_id);
    }
    http.release();
    let rejected = desk
        .until(|_, events| {
            events.iter().any(|event| {
                matches!(event, OrderEventAny::Rejected(rejected)
                    if rejected.client_order_id == ClientOrderId::from("faultgate-parked-reduce")
                        && rejected.reason.as_str() == "Order was not sent")
            })
        })
        .await;
    assert!(
        rejected.iter().any(|event| {
            matches!(event, OrderEventAny::Rejected(rejected)
                if rejected.reason.as_str() == "Order was not sent")
        }),
        "{rejected:?}"
    );
    assert!(
        desk.hold(&ClientOrderId::from("faultgate-parked-reduce"))
            .is_none()
    );
    let targets = http.targets.lock().expect("targets").clone();
    assert_eq!(
        faultgate_path_count(&targets, "POST", "/portfolio/events/orders"),
        0,
        "the parked write does not reach the peer: {targets:?}"
    );
    drop(reduce);
    drop(desk);
    peer.shutdown().await;
}

/// F5. Chunk one is received and acknowledged. The fault lands before that
/// acknowledgement, so chunk two is a local unsent rejection.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn faultgate_second_chunk_stops_after_the_fault() {
    use nautilus_common::clients::ExecutionClient;
    use nautilus_model::{enums::TimeInForce, orders::OrderList};

    let peer = ProofPeer::open().await;
    let http = FaultgateHttp::open(FaultgateHttpMode::ParkBatch).await;
    let mut desk = FaultgateDesk::open_at(&peer, Some(http.base.clone()));
    let build = |id: &str, qty: &str| {
        OrderTestBuilder::new(OrderType::Limit)
            .trader_id(desk.trader_id)
            .strategy_id(StrategyId::from("FAULT-001"))
            .instrument_id(desk.instrument_id)
            .client_order_id(ClientOrderId::from(id))
            .side(OrderSide::Buy)
            .quantity(Quantity::from(qty))
            .price(Price::from("0.600000"))
            .time_in_force(TimeInForce::Gtc)
            .build()
    };
    let first = build("faultgate-chunk-a", "0.10");
    let second = build("faultgate-chunk-b", "0.20");
    desk.cache_order(&first);
    desk.cache_order(&second);
    let list = OrderList::new(
        nautilus_model::identifiers::OrderListId::new("FAULT-CHUNKS"),
        desk.instrument_id,
        StrategyId::from("FAULT-001"),
        vec![first.client_order_id(), second.client_order_id()],
        UnixNanos::from(1),
    );
    ExecutionClient::submit_order_list(
        &desk.client,
        nautilus_common::messages::execution::SubmitOrderList::new(
            desk.trader_id,
            Some(desk.client_id),
            StrategyId::from("FAULT-001"),
            list,
            vec![
                nautilus_model::events::OrderInitialized::from(&first),
                nautilus_model::events::OrderInitialized::from(&second),
            ],
            None,
            None,
            None,
            UUID4::new(),
            UnixNanos::from(1),
            None,
        ),
    )
    .expect("two-chunk list");
    desk.until(|desk, _| {
        http.parked.load(Ordering::Acquire)
            && desk
                .hold(&ClientOrderId::from("faultgate-chunk-a"))
                .is_some()
            && desk
                .hold(&ClientOrderId::from("faultgate-chunk-b"))
                .is_some()
    })
    .await;
    {
        let registry = desk.registry();
        let mut registry = registry.lock().expect("registry");
        faultgate_latch(&mut registry, desk.instrument_id);
    }
    http.release();
    desk.until(|_, events| {
        events.iter().any(|event| {
            matches!(event, OrderEventAny::Rejected(rejected)
                if rejected.client_order_id == ClientOrderId::from("faultgate-chunk-b")
                    && rejected.reason.as_str() == "Order was not sent")
        })
    })
    .await;
    let targets = http.targets.lock().expect("targets").clone();
    assert_eq!(
        faultgate_path_count(&targets, "POST", "/portfolio/events/orders/batched"),
        1,
        "only the first chunk was sent: {targets:?}"
    );
    let kept = desk
        .hold(&ClientOrderId::from("faultgate-chunk-a"))
        .expect("sent chunk keeps its hold");
    assert_eq!(kept.normalize(), Decimal::new(6, 2).normalize());
    assert!(
        desk.hold(&ClientOrderId::from("faultgate-chunk-b"))
            .is_none()
    );
    drop(desk);
    peer.shutdown().await;
}

/// F7. A classified venue balance rejection reaches the peer once and releases
/// only that order. It does not latch a trade fault.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn faultgate_insufficient_balance_rejects_once_without_a_trade_fault() {
    let peer = ProofPeer::open().await;
    let http = FaultgateHttp::open(FaultgateHttpMode::RejectBalance).await;
    let mut desk = FaultgateDesk::open_at(&peer, Some(http.base.clone()));
    let order = desk.order("faultgate-underfunded");
    desk.submit(&order).expect("the venue sees the order");
    desk.until(|_, events| {
        events.iter().any(|event| {
            matches!(event, OrderEventAny::Rejected(rejected)
                if rejected.client_order_id == ClientOrderId::from("faultgate-underfunded")
                    && rejected.reason.as_str() == "Insufficient balance")
        })
    })
    .await;
    let targets = http.targets.lock().expect("targets").clone();
    assert_eq!(
        faultgate_path_count(&targets, "POST", "/portfolio/events/orders"),
        1,
        "one venue rejection: {targets:?}"
    );
    assert!(
        desk.hold(&ClientOrderId::from("faultgate-underfunded"))
            .is_none()
    );
    assert!(
        desk.registry()
            .lock()
            .expect("registry")
            .hard_trade_fault()
            .is_none()
    );
    let balance = desk
        .client
        .private
        .lock()
        .expect("private state")
        .ledger
        .balance()
        .expect("balance");
    assert!(balance.free.as_decimal() >= Decimal::ZERO);
    assert!(balance.locked.as_decimal() <= balance.total.as_decimal());
    drop(desk);
    peer.shutdown().await;
}

fn block6_cache_fill(
    cache: &RefCell<Cache>,
    client: ClientOrderId,
    trade: TradeId,
    qty: &str,
    ts: UnixNanos,
) -> OrderFilled {
    let mut cache = cache.borrow_mut();
    let order = cache.order_owned(&client).unwrap();
    let fill = OrderFilled::new(
        order.trader_id(),
        order.strategy_id(),
        order.instrument_id(),
        client,
        order.venue_order_id().unwrap(),
        order.account_id().unwrap(),
        trade,
        order.order_side(),
        OrderType::Limit,
        Quantity::from(qty),
        Price::from("0.600000"),
        Currency::USD(),
        nautilus_model::enums::LiquiditySide::Maker,
        UUID4::new(),
        ts,
        ts,
        false,
        None,
        Some(piece6_money("0.0001")),
        None,
    );
    cache
        .update_order(&OrderEventAny::Filled(fill.clone()))
        .unwrap();
    fill
}

fn block6_pending(registry: &Mutex<FillRegistry>, fill: &OrderFilled) {
    let mut registry = registry.lock().unwrap();
    let client = fill.client_order_id;
    let trade = fill.trade_id;
    registry.observe_bound(
        client,
        trade,
        fill.ts_event,
        true,
        Some(fill.venue_order_id),
        Some(fill.instrument_id),
    );
    let terms = super::super::FillTerms::from_event(fill).unwrap();
    registry.observe_candidate(client, trade, terms);
    assert!(
        registry
            .offer(client, trade, fill.event_id, None, || Ok(()))
            .unwrap()
    );
}

#[rstest]
#[case::amend(Some(true))]
#[case::cancel(Some(false))]
#[case::query(None)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn block6_individual_command_isolates_receipts(#[case] amend: Option<bool>) {
    use nautilus_common::{clients::ExecutionClient, messages::execution::QueryOrder};

    let peer = ProofPeer::open().await;
    let http = FaultgateHttp::open(FaultgateHttpMode::ParkLimits).await;
    http.release();
    let mut desk = FaultgateDesk::open_at(&peer, Some(http.base.clone()));
    let maker = faultgate_seed_maker(&mut desk);
    let sibling = restore_sibling(&peer, "block6-b", "block6-venue-b", "2.00");
    let order = peer.private.state.lock().unwrap().orders[&sibling]
        .order
        .clone();
    desk.cache_order(&order);
    let registry = desk.registry();
    let mut state = desk.client.private.lock().unwrap();
    state.restore(order);
    state.ledger.reserve(sibling, Decimal::new(120, 2)).unwrap();
    state.epoch = Some((3, 4));
    drop(state);
    faultgate_seed_long(&desk, "FAULT-001");
    let (session, positions, base) = {
        let state = desk.client.private.lock().unwrap();
        (
            state.session.clone(),
            state.positions.clone(),
            state.accounting_base(),
        )
    };
    let trade = TradeId::from("block6-b-trade");
    let fill = block6_cache_fill(&desk.cache, sibling, trade, "0.50", UnixNanos::from(8));
    block6_pending(&registry, &fill);
    let hold = desk.hold(&sibling);
    let visits = registry.lock().unwrap().hydrated_clients().len();
    let (refresh, mut requests) = tokio::sync::mpsc::unbounded_channel();
    desk.client.refresh = Some(refresh);

    if let Some(amend) = amend {
        let command = faultgate_change(&maker, amend);
        desk.client.mutate(&command).unwrap();
        tokio::select! {
            request = requests.recv() => assert!(matches!(request, Some(PrivateStreamCommand::Refresh))),
            event = desk.events.recv() => panic!("change refused: {event:?}"),
        }
        let target = if amend {
            "POST /portfolio/events/orders/faultgate-maker-venue/amend"
        } else {
            "DELETE /portfolio/events/orders/faultgate-maker-venue"
        };
        let requests = http.targets.lock().unwrap();
        let writes: Vec<_> = requests
            .iter()
            .filter(|request| !request.starts_with("GET "))
            .map(|request| request.split('?').next().unwrap())
            .collect();
        assert_eq!(writes, [target]);
        let state = desk.client.private.lock().unwrap();
        let pending = &state.mutations[&maker.client_order_id()];
        assert_eq!(pending.command_id, command.id());
        assert!(pending.dispatched && pending.acknowledgement.is_some());
    } else {
        desk.client
            .query_order(QueryOrder::new(
                maker.trader_id(),
                Some(desk.client_id),
                maker.strategy_id(),
                maker.instrument_id(),
                maker.client_order_id(),
                maker.venue_order_id(),
                UUID4::new(),
                UnixNanos::default(),
                None,
                None,
            ))
            .unwrap();
        let state = desk.client.private.lock().unwrap();
        assert_ne!(state.session, session);
        assert_eq!(state.epoch, None);
        assert_eq!(state.accounting_base(), base.wrapping_add(1));
        assert!(matches!(
            requests.try_recv(),
            Ok(PrivateStreamCommand::Refresh)
        ));
        assert!(requests.try_recv().is_err());
        assert!(http.targets.lock().unwrap().is_empty());
    }

    assert_eq!(desk.hold(&sibling), hold);
    assert_eq!(desk.client.private.lock().unwrap().positions, positions);
    {
        let registry = registry.lock().unwrap();
        assert_eq!(registry.hydrated_clients().len(), visits);
        assert_eq!(
            registry.state(sibling, trade),
            Some(ApplicationState::Pending)
        );
        assert_eq!(registry.attempt_id(sibling, trade), Some(fill.event_id));
    }
    desk.client.observe_settlement();
    assert_eq!(
        piece6_row(&registry, sibling, trade).proof,
        Some(ProofSource::CacheReceipt)
    );
    assert_eq!(desk.hold(&sibling), hold);
    peer.shutdown().await;
}

#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn block6_timer_visits_only_unresolved_orders() {
    let (peer, desk, client, instant) = piece6_bind_unfilled().await;
    let registry = piece6_registry(&peer);
    for (id, venue, trade) in [
        ("block6-b", "block6-venue-b", "block6-trade-b"),
        ("block6-c", "block6-venue-c", "block6-trade-c"),
    ] {
        piece6_accept_sibling(&desk, &client, &peer, id, venue, "1.00");
        block6_cache_fill(&desk.cache, id.into(), trade.into(), "1.00", instant);
    }
    client.restore_cache().unwrap();

    let trades = [peer.trade_id, TradeId::from("block6-second")];
    for trade in trades {
        let fill = block6_cache_fill(&desk.cache, peer.client_id, trade, "1.00", instant);
        block6_pending(&registry, &fill);
    }
    let visits = piece6_hydrated(&peer).len();
    let timer = Piece6Timer::install();
    client.start_settlement_timer();
    let tick = || assert!(timer.rx.recv().unwrap().dispatch());
    {
        let _unavailable = desk.cache.borrow_mut();
        tick();
    }
    for trade in trades {
        assert_eq!(
            piece6_row(&registry, peer.client_id, trade).state,
            Some(ApplicationState::Pending)
        );
    }
    assert_eq!(piece6_hydrated(&peer).len(), visits);

    tick();
    assert_eq!(&piece6_hydrated(&peer)[visits..], &[peer.client_id]);
    for trade in trades {
        assert_eq!(
            piece6_row(&registry, peer.client_id, trade).proof,
            Some(ProofSource::CacheReceipt)
        );
    }
    let observations = registry.lock().unwrap().occurrence();
    tick();
    assert_eq!(piece6_hydrated(&peer).len(), visits + 1);
    assert_eq!(registry.lock().unwrap().occurrence(), observations);
    assert_eq!(desk.manager_total(), 0, "the timer emitted a fill");
    client.cancel_settlement_timer();
    peer.shutdown().await;
}

#[rstest]
#[case::exact_first(false)]
#[case::contrary_first(true)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn block6_owner_report_reuses_parent_evidence(#[case] contrary: bool) {
    use nautilus_common::clients::ExecutionClient;

    let (peer, desk, client) = piece6_flat_fixture().await;
    let first = piece6_ns("2026-10-17T03:31:30Z");
    let second = UnixNanos::from(first.as_u64() + 2);
    let other = TradeId::from("block6-parent-second");
    let registry = piece6_registry(&peer);
    let venue_client = client.client.borrow();
    registry.lock().unwrap().observe_bound(
        peer.client_id,
        other,
        second,
        true,
        Some(VENUE_ORDER.into()),
        Some(peer.instrument_id),
    );
    peer.push_fill(TRADE, "1.00", &piece6_iso(first));
    peer.push_fill(other.as_str(), "1.00", &piece6_iso(second));
    piece6_set_fee(&peer, other.as_str(), "0.0002");
    piece6_cover(&desk, &peer, peer.trade_id, "1.00", first, "0.0001");
    let mut all = fill_reports_command(&peer);
    all.venue_order_id = None;
    let verify = |reports: &[FillReport]| {
        for (trade, ts, fee) in [(peer.trade_id, first, "0.0001"), (other, second, "0.0002")] {
            let row = reports.iter().find(|row| row.trade_id == trade).unwrap();
            assert_eq!(row.client_order_id, Some(peer.client_id));
            assert_eq!(row.venue_order_id, VenueOrderId::from(VENUE_ORDER));
            assert_eq!(row.ts_event, ts);
            assert_eq!(row.last_qty, Quantity::from("1.00"));
            assert_eq!(row.commission, piece6_money(fee));
        }
    };
    if contrary {
        peer.books.lock().unwrap().fills["fills"]
            .as_array_mut()
            .unwrap()
            .reverse();
    }
    let reports = venue_client
        .generate_fill_reports(all.clone())
        .await
        .unwrap();
    verify(&reports);
    if contrary {
        peer.push_fill(
            other.as_str(),
            "1.00",
            &piece6_iso(UnixNanos::from(second.as_u64() + 1)),
        );
        piece6_set_fee(&peer, other.as_str(), "0.0002");
        peer.books.lock().unwrap().fills["fills"]
            .as_array_mut()
            .unwrap()
            .retain(|row| row["trade_id"] != TRADE);
        let sibling = venue_client
            .generate_fill_reports(all.clone())
            .await
            .unwrap();
        assert_eq!(sibling.len(), 1);
        assert_eq!(sibling[0].trade_id, TradeId::from("trade-b"));
        assert!(venue_client.generate_mass_status(None).await.is_err());
        let held = piece6_row(&registry, peer.client_id, other);
        assert!(held.verification && held.proof.is_none());
        assert!(held.floor.is_some_and(|time| time <= second));
        let terms = registry
            .lock()
            .unwrap()
            .expectation(peer.client_id, other)
            .unwrap();
        assert_eq!(terms.ts_event, second);
        peer.push_fill(TRADE, "1.00", &piece6_iso(first));
        piece6_set_fee(&peer, TRADE, "0.0001");
        peer.push_fill(other.as_str(), "1.00", &piece6_iso(second));
        piece6_set_fee(&peer, other.as_str(), "0.0002");
    }
    assert_eq!(desk.manager(other), 0);
    piece6_cover(&desk, &peer, other, "1.00", second, "0.0002");
    let mass = venue_client
        .generate_mass_status(None)
        .await
        .unwrap()
        .unwrap();
    verify(&mass.fill_reports()[&VenueOrderId::from(VENUE_ORDER)]);
    let locked = piece6_locked(&peer);

    piece6_cancel_and_purge(&desk, &peer);
    let mut state = peer.private.state.lock().unwrap();
    state.orders.remove(&peer.client_id);
    drop(state);
    verify(&venue_client.generate_fill_reports(all).await.unwrap());
    assert_eq!(piece6_locked(&peer), locked);
    for trade in [peer.trade_id, other] {
        assert_eq!(desk.manager(trade), 1);
        assert_eq!(desk.positives(trade), 1);
        assert_eq!(
            piece6_row(&registry, peer.client_id, trade).state,
            Some(ApplicationState::Accepted)
        );
    }
    drop(venue_client);
    drop(client);
    drop(desk);
    peer.shutdown().await;
}

#[rstest]
#[case::buy_receipt_first(false)]
#[case::sell_receipt_first(true)]
#[tokio::test]
async fn block8_original_pending_close_releases_on_last_receipt(#[case] reverse: bool) {
    use super::super::settlement::{Registration, publish_close};

    let peer = ProofPeer::open_book_scoped("1.00", "1.00", "0.00", true, true, true).await;
    let (mut peer, desk, client) = piece6_bind_flat(peer, "1.00").await;
    let id = peer.instrument_id;

    let settled = "2026-10-24T00:00:00Z";
    let ts = piece6_ns(settled);
    let expiry = InstrumentCloseType::ContractExpired;
    let close = InstrumentClose::new(id, Price::from("0.000000"), expiry, ts, ts);
    let barrier = Arc::clone(&peer.private.state.lock().unwrap().barrier);
    let registry = piece6_registry(&peer);
    let (sender, mut closes) = tokio::sync::mpsc::unbounded_channel();
    let sender = EventSender::from(sender);
    let _registration = Registration::new(sender.clone(), &barrier, &registry);
    assert!(!publish_close(&sender, close).unwrap());

    {
        let mut books = peer.books.lock().unwrap();
        books.market_reply["market"]["status"] = "determined".into();
        books.market_reply["market"]["settlement_value_dollars"] = "0.000000".into();
        books.market_reply["market"]["settlement_ts"] = settled.into();
        books.orders["orders"][0]["status"] = "executed".into();
        books.orders["orders"][1]["status"] = "executed".into();
    }

    peer.private.invalidate();
    let requested = [(id, Decimal::ZERO, ts)];
    assert!(!is_complete(&peer.recover_result().await.unwrap()));
    assert!(!barrier.lock().unwrap().sealed(id));
    assert!(closes.is_empty());
    assert_eq!(barrier.lock().unwrap().requested(), requested);
    peer.books.lock().unwrap().finalized_at = Some(settled.into());

    send_socket_fill(&peer, fill_frame(&peer, TRADE, 1_792_207_890)).await;
    let mut sell_notice: serde_json::Value =
        serde_json::from_str(&fill_frame(&peer, "trade-b", 1_792_207_891)).unwrap();
    sell_notice["msg"]["order_id"] = "order-b".into();
    send_socket_fill(&peer, sell_notice.to_string()).await;
    let position = serde_json::json!({
        "type": "market_position",
        "msg": {"market_ticker": id.symbol.as_str(), "volume_fp": "2.00", "position_fp": "0.00",
            "realized_pnl_dollars": "0.00", "fees_paid_dollars": "0.00", "subaccount": 0}
    });
    send_socket_fill(&peer, position.to_string()).await;
    let outcome = peer
        .private
        .recover(&mut peer.ws_events, &mut peer.requests, &peer.refresh_again)
        .await
        .unwrap();
    assert!(!is_complete(&outcome));
    let emitted = piece6_split(piece6_take(&mut peer));
    for event in emitted.updates.iter().chain(&emitted.cancels) {
        desk.process(event);
    }
    let reads = http_len(&peer);
    assert!(!peer.private.state.lock().unwrap().owner_account_ready());
    let cash = piece6_open_cash(&mut peer, &desk.portfolio, &emitted.account.unwrap(), reads);
    assert!(!is_complete(&cash));
    let [buy, sell] = emitted.fills.try_into().expect("two fills");
    let (first, last) = if reverse { (sell, buy) } else { (buy, sell) };
    desk.process(&first);
    client.observe_settlement();
    assert_eq!(desk.manager_total(), 1);
    assert!(!publish_close(&sender, close).unwrap());
    assert!(closes.is_empty());

    desk.process(&last);
    client.observe_settlement();
    let finish = finish_socket(&mut peer);
    assert!(is_complete(&finish));
    assert_eq!(desk.manager_total(), 2);
    {
        let cache = desk.cache.borrow();
        let open = cache.positions_open(None, Some(&id), None, None, None);
        assert!(open.is_empty());
        for (client, trade) in [
            (peer.client_id, peer.trade_id),
            ("client-b".into(), "trade-b".into()),
        ] {
            assert_eq!(cache.order_ref(&client).unwrap().trade_ids(), vec![&trade]);
        }
    }
    assert_eq!(barrier.lock().unwrap().requested(), requested);
    assert!(publish_close(&sender, close).unwrap());
    assert!(
        matches!(closes.try_recv().unwrap(), DataEvent::Data(Data::InstrumentClose(actual)) if actual == close)
    );
    assert!(closes.is_empty());
    assert!(barrier.lock().unwrap().requested().is_empty());
    peer.shutdown().await;
}

fn run_private_worker(peer: &mut ProofPeer) -> (CancellationToken, tokio::task::JoinHandle<()>) {
    let stream = PrivateStream {
        config: peer.private.config.clone(),
        http: peer.private.http.clone(),
        emitter: peer.private.emitter.clone(),
        data_sender: peer.private.data_sender.clone(),
        state: Arc::clone(&peer.private.state),
        definitions: Arc::clone(&peer.private.definitions),
        instrument_ids: Arc::clone(&peer.private.instrument_ids),
        instruments: peer.private.instruments.clone(),
        ready: Arc::clone(&peer.private.ready),
        ws_client: peer.ws.clone(),
    };
    install_worker_wake(peer);
    let (_, spare) = tokio::sync::mpsc::unbounded_channel();
    let events = std::mem::replace(&mut peer.ws_events, spare);
    let (_, spare) = tokio::sync::mpsc::unbounded_channel();
    let requests = std::mem::replace(&mut peer.requests, spare);
    let (startup, _) = tokio::sync::oneshot::channel();
    let cancellation = CancellationToken::new();
    let worker = tokio::spawn(stream.run(events, requests, cancellation.clone(), startup));
    (cancellation, worker)
}

#[tokio::test]
async fn block9_pending_close_wakes_and_releases_on_last_receipt() {
    use super::super::settlement::{Registration, publish_close};

    tokio::time::timeout(Duration::from_secs(18), async {
        for cash_first in [true, false] {
            let peer = ProofPeer::open_book_scoped("1.00", "1.00", "0.00", true, true, true).await;
            let (mut peer, desk, client) = piece6_bind_flat(peer, "1.00").await;
            let id = peer.instrument_id;
            let settlement = "2026-10-24T00:00:00Z";
            let ts = piece6_ns(settlement);
            let close = InstrumentClose::new(
                id,
                Price::from("0.000000"),
                InstrumentCloseType::ContractExpired,
                ts,
                ts,
            );
            {
                let mut books = peer.books.lock().unwrap();
                books.market_reply["market"]["status"] = "determined".into();
                books.market_reply["market"]["settlement_value_dollars"] = "0.000000".into();
                books.market_reply["market"]["settlement_ts"] = settlement.into();
                books.orders["orders"][0]["status"] = "executed".into();
                books.orders["orders"][1]["status"] = "executed".into();
            }
            let barrier = Arc::clone(&peer.private.state.lock().unwrap().barrier);
            let (sender, mut closes) = tokio::sync::mpsc::unbounded_channel();
            let sender = EventSender::from(sender);
            let _registration =
                Registration::new(sender.clone(), &barrier, &piece6_registry(&peer));
            let before = block5a_targets(&peer, "/historical/cutoff");
            assert!(!publish_close(&sender, close).unwrap());
            let (cancel, worker) = run_private_worker(&mut peer);
            let mut fills = Vec::new();
            let mut cash = None;
            while cash.is_none() {
                match peer.emitted.recv().await.unwrap() {
                    nautilus_common::messages::ExecutionEvent::Order(event @ OrderEventAny::Filled(_)) => fills.push(event),
                    nautilus_common::messages::ExecutionEvent::Order(event) => desk.process(&event),
                    nautilus_common::messages::ExecutionEvent::Account(account) => cash = Some(account),
                    _ => {}
                }
            }
            assert!(block5a_targets(&peer, "/historical/cutoff") > before);
            assert!(!barrier.lock().unwrap().sealed(id));
            peer.private.invalidate();
            assert_eq!(barrier.lock().unwrap().requested(), [(id, Decimal::ZERO, ts)]);
            assert!(closes.is_empty());
            peer.books.lock().unwrap().finalized_at = Some(settlement.into());
            let determined_cash = cash.take().unwrap();
            loop {
                let prepared = {
                    let state = peer.private.state.lock().unwrap();
                    (state.barrier.lock().unwrap().sealed(id), peer.emitted.is_empty())
                };
                if fills.len() == 2 && cash.is_some() && prepared == (true, true) {
                    break;
                }
                match peer.emitted.recv().await.unwrap() {
                    nautilus_common::messages::ExecutionEvent::Order(
                        event @ OrderEventAny::Filled(_),
                    ) => {
                        fills.push(event);
                    }
                    nautilus_common::messages::ExecutionEvent::Order(event) => desk.process(&event),
                    nautilus_common::messages::ExecutionEvent::Account(account) => {
                        cash = Some(account)
                    }
                    _ => {}
                }
            }
            let cash = cash.unwrap();
            assert_ne!(cash.event_id, determined_cash.event_id);
            let reads = block5a_targets(&peer, "/historical/cutoff");
            if cash_first {
                desk.portfolio.borrow_mut().update_account(&cash);
            }
            let mut seen = HashSet::new();
            for (index, event) in fills.iter().enumerate() {
                let OrderEventAny::Filled(fill) = event else {
                    panic!("expected an offsetting execution");
                };
                assert_eq!(fill.last_qty, Quantity::from("1.00"));
                seen.insert(fill.order_side);
                desk.process(event);
                client.observe_settlement();
                let net: Decimal = desk.cache.borrow()
                    .positions_open(None, Some(&id), None, Some(&peer.account_id), None)
                    .iter().map(|position| position.signed_decimal_qty()).sum();
                let expected = if index == 1 { Decimal::ZERO } else if fill.order_side == OrderSide::Buy {
                    Decimal::ONE
                } else {
                    Decimal::NEGATIVE_ONE
                };
                assert_eq!(net, expected);
                if index == 0 {
                    assert!(!publish_close(&sender, close).unwrap());
                }
            }
            assert_eq!(seen, HashSet::from([OrderSide::Buy, OrderSide::Sell]));
            if !cash_first {
                desk.portfolio.borrow_mut().update_account(&determined_cash);
                client.observe_settlement();
                assert!(!publish_close(&sender, close).unwrap());
                desk.portfolio.borrow_mut().update_account(&cash);
                client.observe_settlement();
            }
            assert_eq!(desk.manager_total(), 2);
            assert!(publish_close(&sender, close).unwrap());
            assert!(matches!(
                closes.try_recv().unwrap(),
                DataEvent::Data(Data::InstrumentClose(actual)) if actual == close
            ));
            assert!(closes.is_empty());
            assert!(barrier.lock().unwrap().requested().is_empty());
            assert_eq!(block5a_targets(&peer, "/historical/cutoff"), reads);
            cancel.cancel();
            worker.await.unwrap();
            peer.shutdown().await;
        }
    })
    .await
    .unwrap();
}
