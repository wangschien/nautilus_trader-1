// Piece 6 proofs. Each schedule is one populated collection on the production
// client: real fill and account watches, `ExecutionEngine::process`,
// `OrderManager::handle_event`, and `finish_retained` on the same receiver.
// A reading is `RecoveryOutcome` plus the registry row plus the raw manager
// count for that same pass. One fill belongs to one order.

use std::cell::RefMut;

use nautilus_model::events::{OrderCanceled, OrderFilled};
use nautilus_model::reports::FillReport;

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
        assert!(
            slot.borrow().is_none(),
            "a decline borrow is already held"
        );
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

struct Piece6FenceGuard;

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
    order_included: bool,
    net_included: bool,
    lookback: Option<UnixNanos>,
    retry: bool,
    floor: Option<UnixNanos>,
}

fn piece6_row(registry: &Arc<Mutex<FillRegistry>>, client: ClientOrderId, trade: TradeId) -> Piece6Row {
    let registry = registry.lock().expect("fill registry");
    Piece6Row {
        state: registry.state(client, trade),
        attempt: registry.attempt_id(client, trade),
        proof: registry.proof_of(client, trade),
        verification: registry.verification_is_due(client, trade),
        deferred: registry.deferred_rejection_of(client, trade),
        order_included: registry.is_order_included(client, trade),
        net_included: registry.is_net_included(client, trade),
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

fn piece6_cache(cache: &Rc<RefCell<Cache>>, client: &ClientOrderId, trade: TradeId, instrument: &InstrumentId) -> Piece6Cache {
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
        quantity: order.as_ref().map(|order| order.quantity().as_decimal()).unwrap_or(Decimal::ZERO),
        filled: order.as_ref().map(|order| order.filled_qty().as_decimal()).unwrap_or(Decimal::ZERO),
        leaves: order.as_ref().map(|order| order.leaves_qty().as_decimal()).unwrap_or(Decimal::ZERO),
        fee,
        trades,
        position,
        ts_event,
        ts_init,
    }
}

fn piece6_count(fills: &[TradeId], trade: TradeId) -> usize {
    fills.iter().filter(|id| **id == trade).count()
}

struct Piece6Desk {
    clock: Rc<RefCell<VirtualClock>>,
    engine: Rc<RefCell<ExecutionEngine>>,
    cache: Rc<RefCell<Cache>>,
    _manager: Rc<RefCell<OrderManager>>,
    strategy: TypedHandler<OrderEventAny>,
    strategy_topic: String,
    instrument: TypedHandler<OrderEventAny>,
    instrument_topic: String,
    declines: TypedHandler<OrderEventAny>,
    contender: TypedHandler<OrderEventAny>,
    contend: Arc<AtomicBool>,
    manager_fills: Arc<Mutex<Vec<TradeId>>>,
    instrument_fills: Arc<Mutex<Vec<TradeId>>>,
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
        let manager = Rc::new(RefCell::new(OrderManager::new(
            Rc::clone(&clock) as Rc<RefCell<dyn Clock>>,
            Rc::clone(&cache),
            false,
        )));
        let manager_fills = Arc::new(Mutex::new(Vec::new()));
        let instrument_fills = Arc::new(Mutex::new(Vec::new()));
        let decline_ids = Arc::new(Mutex::new(Vec::new()));
        let contend = Arc::new(AtomicBool::new(false));
        let manager_for_handler = Rc::clone(&manager);
        let manager_count = Arc::clone(&manager_fills);
        let strategy = TypedHandler::from(move |event: &OrderEventAny| {
            if let OrderEventAny::Filled(fill) = event {
                manager_count.lock().expect("manager fills").push(fill.trade_id);
            }
            manager_for_handler.borrow_mut().handle_event(event);
        });
        let instrument_count = Arc::clone(&instrument_fills);
        let instrument = TypedHandler::from(move |event: &OrderEventAny| {
            if let OrderEventAny::Filled(fill) = event {
                instrument_count
                    .lock()
                    .expect("instrument fills")
                    .push(fill.trade_id);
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
        msgbus::subscribe_order_events(strategy_topic.clone().into(), strategy.clone(), None);
        msgbus::subscribe_order_events(instrument_topic.clone().into(), instrument.clone(), None);
        msgbus::subscribe_order_events("events.order_fill_declined.*".into(), declines.clone(), None);
        msgbus::subscribe_order_events(
            "events.order_fill_declined.*".into(),
            contender.clone(),
            Some(10),
        );
        Self {
            clock,
            engine,
            cache,
            _manager: manager,
            strategy,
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

    fn manager(&self, trade: TradeId) -> usize {
        piece6_count(&self.manager_fills.lock().expect("manager fills"), trade)
    }

    fn positives(&self, trade: TradeId) -> usize {
        piece6_count(&self.instrument_fills.lock().expect("instrument fills"), trade)
    }

    fn decline_count(&self) -> usize {
        self.decline_ids.lock().expect("declines").len()
    }
}

impl Drop for Piece6Desk {
    fn drop(&mut self) {
        piece6_release_cache();
        msgbus::unsubscribe_order_events(self.strategy_topic.as_str().into(), &self.strategy);
        msgbus::unsubscribe_order_events(self.instrument_topic.as_str().into(), &self.instrument);
        msgbus::unsubscribe_order_events("events.order_fill_declined.*".into(), &self.declines);
        msgbus::unsubscribe_order_events("events.order_fill_declined.*".into(), &self.contender);
    }
}

struct Piece6Watches(super::super::KalshiExecutionClient);

impl Drop for Piece6Watches {
    fn drop(&mut self) {
        self.0.release_fill_watch();
        self.0.release_account_watch();
        if let Some(timer) = self.0.settlement_timer.as_mut() {
            timer.cancel();
        }
    }
}

impl std::ops::Deref for Piece6Watches {
    type Target = super::super::KalshiExecutionClient;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl std::ops::DerefMut for Piece6Watches {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.0
    }
}

fn piece6_accept_through_engine(desk: &Piece6Desk, client_id: nautilus_model::identifiers::ClientId, peer: &ProofPeer, qty: &str) {
    let mut order = OrderTestBuilder::new(OrderType::Limit)
        .trader_id(peer.private.emitter.trader_id())
        .strategy_id(peer.strategy_id)
        .instrument_id(peer.instrument_id)
        .client_order_id(peer.client_id)
        .side(OrderSide::Buy)
        .quantity(Quantity::from(qty))
        .price(Price::from("0.600000"))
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
    order
        .apply(submitted)
        .expect("local submitted mirror");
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
    let cached = desk.cache.borrow().order(&peer.client_id).expect("accepted order").clone();
    assert_eq!(cached.venue_order_id().map(|id| id.to_string()), Some(VENUE_ORDER.to_string()));
    assert!(cached.is_open(), "setup leaves A open in Cache");
}

fn piece6_set_book(peer: &ProofPeer, initial: &str, fill_count: &str, remaining: &str, position: &str) {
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

struct Piece6Emitted {
    updates: Vec<OrderEventAny>,
    fills: Vec<OrderEventAny>,
    account: Option<AccountState>,
}

fn piece6_split(events: Vec<nautilus_common::messages::ExecutionEvent>) -> Piece6Emitted {
    let mut updates = Vec::new();
    let mut fills = Vec::new();
    let mut account = None;
    for event in events {
        match event {
            nautilus_common::messages::ExecutionEvent::Account(state) => account = Some(state),
            nautilus_common::messages::ExecutionEvent::Order(order) => match order {
                OrderEventAny::Updated(_) => updates.push(order),
                OrderEventAny::Filled(_) => fills.push(order),
                _ => {}
            },
            _ => {}
        }
    }
    Piece6Emitted {
        updates,
        fills,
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
    generation: u64,
    window: UnixNanos,
    targets: usize,
}

fn piece6_pass(peer: &ProofPeer, outcome: RecoveryOutcome) -> Piece6Pass {
    let state = peer.private.state.lock().expect("private state");
    Piece6Pass {
        outcome,
        session: state.session.clone(),
        epoch: state.epoch,
        generation: state.worker_generation(),
        window: state.start,
        targets: peer.http_targets.lock().expect("targets").len(),
    }
}

fn piece6_same_pass(peer: &ProofPeer, pass: &Piece6Pass) {
    let state = peer.private.state.lock().expect("private state");
    assert_eq!(state.session, pass.session, "session");
    assert_eq!(state.epoch, pass.epoch, "transport epoch");
    assert_eq!(state.worker_generation(), pass.generation, "worker generation");
}

fn piece6_routed_client(client: &super::super::KalshiExecutionClient) -> nautilus_model::identifiers::ClientId {
    use nautilus_common::clients::ExecutionClient;
    client.client_id()
}

fn piece6_spawn_recover(mut peer: ProofPeer) -> std::thread::JoinHandle<(ProofPeer, RecoveryOutcome)> {
    let handle = tokio::runtime::Handle::current();
    std::thread::spawn(move || {
        let outcome = handle.block_on(recover_socket(&mut peer));
        (peer, outcome)
    })
}

fn piece6_open_cash(
    peer: &mut ProofPeer,
    portfolio: &mut nautilus_portfolio::Portfolio,
    account: &AccountState,
    targets: usize,
) -> PassFinish {
    portfolio.update_account(account);
    let finish = finish_socket(peer);
    assert_eq!(
        peer.http_targets.lock().expect("targets").len(),
        targets,
        "the account wake does not start another collection"
    );
    finish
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
    assert!(piece6_norm(cache.filled) == piece6_norm(Decimal::from(2)), "filled {}", cache.filled);
    assert!(piece6_norm(cache.leaves) == piece6_norm(Decimal::ONE), "leaves {}", cache.leaves);
    assert!(piece6_norm(cache.quantity) == piece6_norm(Decimal::from(3)), "qty {}", cache.quantity);
    assert!(piece6_norm(cache.position) == piece6_norm(Decimal::from(2)), "net {}", cache.position);
    assert!(piece6_norm(cache.fee) == piece6_norm(piece6_money("0.0001").as_decimal()), "fee {}", cache.fee);
    assert_eq!(cache.trades.iter().filter(|id| **id == TradeId::from(TRADE)).count(), 1);
}

/// A. The venue size is still 1 in Cache when T is declined. Q copies T for
/// removal. The owner applies `OrderUpdated` and the same T before that copy
/// is installed. `ExecutionEngine::process`, `events.order_filled.*`,
/// `OrderManager::handle_event`.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn piece6_positive_during_rollback_keeps_t_and_opens() {
    let mut peer = ProofPeer::open_book("1.00", "0.00", "1.00").await;
    settle_socket(&mut peer).await;
    piece6_example_book(&peer);
    let desk = Piece6Desk::new(&peer);
    let mut client = Piece6Watches(admission_client(&peer, Rc::clone(&desk.cache)));
    piece6_accept_through_engine(&desk, piece6_routed_client(&client), &peer, "1.00");
    client.install_fill_watch();
    client.install_account_watch();
    let mut portfolio = portfolio_on(&desk.cache);
    let registry = piece6_registry(&peer);
    let ready = piece6_ready(&peer);

    let closed = recover_socket(&mut peer).await;
    let emitted = piece6_split(piece6_take(&mut peer));
    let pass_p = piece6_pass(&peer, closed);
    assert!(!is_complete(&pass_p.outcome), "P is closed before delivery: {:?}", pass_p.outcome);
    assert!(!ready.load(Ordering::Acquire));
    assert!(!passive_connected(&client));
    assert_eq!(emitted.fills.len(), 1, "one emitted T");
    assert_eq!(emitted.updates.len(), 1, "one emitted size update");
    let held = emitted.fills[0].clone();
    let update = emitted.updates[0].clone();
    let e1 = piece6_fill_id(&held);
    assert_eq!(piece6_trade(&held), TradeId::from(TRADE));
    let row = piece6_row(&registry, peer.client_id, peer.trade_id);
    assert_eq!(row.state, Some(ApplicationState::Pending));
    assert_eq!(row.attempt, Some(e1));
    assert!(row.order_included && row.net_included, "both provisional effects");
    assert!(row.proof.is_none());
    assert!(row.deferred.is_none());
    assert!(!row.verification);
    assert_eq!(desk.manager(peer.trade_id), 0);
    assert_eq!(desk.positives(peer.trade_id), 0);
    assert_eq!(desk.decline_count(), 0);
    let before = piece6_cache(&desk.cache, &peer.client_id, peer.trade_id, &peer.instrument_id);
    assert!(before.trades.is_empty(), "Cache has no T yet");
    assert!(piece6_norm(before.quantity) == piece6_norm(Decimal::ONE));

    desk.process(&held);
    let declined = piece6_row(&registry, peer.client_id, peer.trade_id);
    assert_eq!(declined.state, Some(ApplicationState::Declined), "overfill decline");
    assert!(!declined.verification, "no verification outstanding");
    assert!(declined.deferred.is_none());
    assert_eq!(declined.attempt, Some(e1));
    assert!(declined.order_included && declined.net_included);
    assert!(declined.lookback.is_some(), "the obligation stays pinned");
    assert_eq!(desk.manager(peer.trade_id), 0, "the decline is not a strategy fill");
    assert_eq!(desk.positives(peer.trade_id), 0);
    assert_eq!(desk.decline_count(), 1);
    assert_eq!(desk.decline_ids.lock().expect("declines")[0], e1);
    let after_decline = piece6_cache(&desk.cache, &peer.client_id, peer.trade_id, &peer.instrument_id);
    assert!(after_decline.trades.is_empty());
    assert!(piece6_norm(after_decline.position) == piece6_norm(Decimal::ZERO));
    assert!(piece6_norm(after_decline.fee) == piece6_norm(Decimal::ZERO));
    let window_after_decline = peer.private.state.lock().expect("private state").start;

    let (selected_tx, selected_rx) = std::sync::mpsc::channel::<Vec<(ClientOrderId, TradeId)>>();
    let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
    let gate = Arc::new((Mutex::new(Some(selected_tx)), Mutex::new(Some(release_rx))));
    {
        let gate = Arc::clone(&gate);
        peer.private.state.lock().expect("private state").set_rollback_gap(Some(Arc::new(
            move |selection| {
                let tx = gate.0.lock().expect("gate").take().expect("one selection");
                tx.send(selection.keys).expect("selection");
                let rx = gate.1.lock().expect("gate").take().expect("one release");
                rx.recv_timeout(std::time::Duration::from_secs(15))
                    .expect("owner released the rollback copy");
            },
        )));
    }
    let worker = piece6_spawn_recover(peer);
    let keys = selected_rx
        .recv_timeout(std::time::Duration::from_secs(15))
        .expect("worker selected T before installation");
    assert!(
        keys.iter().any(|(client, trade)| *client == ClientOrderId::from(CLIENT) && *trade == TradeId::from(TRADE)),
        "the copied key is A/T: {keys:?}"
    );
    assert!(!ready.load(Ordering::Acquire), "the owner cannot open admission");
    // The worker holds private state across this pause. The account watch locks
    // that same state when `OrderUpdated` publishes `AccountState`. Release it
    // for the owner steps and install it again before the Cash wake.
    client.release_account_watch();
    desk.process(&update);
    let sized = piece6_cache(&desk.cache, &ClientOrderId::from(CLIENT), TradeId::from(TRADE), &{
        // instrument id is inside the moved peer; read it from the cache order
        desk.cache.borrow().order(&ClientOrderId::from(CLIENT)).expect("order").instrument_id()
    });
    assert!(piece6_norm(sized.quantity) == piece6_norm(Decimal::from(3)), "OrderUpdated raised the size");
    desk.process(&held);
    let won = piece6_row(&registry, ClientOrderId::from(CLIENT), TradeId::from(TRADE));
    assert_eq!(won.state, Some(ApplicationState::Accepted));
    assert!(won.attempt.is_none(), "no outstanding attempt");
    assert_eq!(won.proof, Some(ProofSource::Publication));
    assert!(!won.verification);
    assert!(won.deferred.is_none());
    assert_eq!(desk.manager(TradeId::from(TRADE)), 1);
    assert_eq!(desk.positives(TradeId::from(TRADE)), 1);
    assert_eq!(desk.decline_count(), 1);
    let applied = piece6_cache(
        &desk.cache,
        &ClientOrderId::from(CLIENT),
        TradeId::from(TRADE),
        &desk.cache.borrow().order(&ClientOrderId::from(CLIENT)).expect("order").instrument_id(),
    );
    piece6_assert_example_cache(&applied);
    assert!(!ready.load(Ordering::Acquire), "the positive does not open admission");
    release_tx.send(()).expect("release rollback");
    let (mut peer, outcome_q) = worker.join().expect("rollback worker");
    let pass_q = piece6_pass(&peer, outcome_q);
    assert!(!is_complete(&pass_q.outcome), "Cash keeps Q closed: {:?}", pass_q.outcome);
    assert_ne!(pass_q.session, "", "Q has a session");
    assert!(pass_q.epoch.is_some(), "Q has a transport epoch");
    let snap = peer.private.state.lock().expect("private state").last_rollback().expect("rollback snapshot");
    assert!(!snap.installed, "the winning positive was not removed");
    let (filled, leaves) = snap
        .filled
        .iter()
        .zip(snap.leaves.iter())
        .find(|(filled, _)| filled.0 == peer.client_id)
        .map(|(filled, leaves)| (filled.1, leaves.1))
        .expect("A is in the snapshot");
    assert!(piece6_norm(filled) == piece6_norm(Decimal::from(2)), "private filled {filled}");
    assert!(piece6_norm(leaves) == piece6_norm(Decimal::ONE), "private leaves {leaves}");
    let net = snap.nets.iter().find(|(id, _)| *id == peer.instrument_id).expect("net").1;
    assert!(piece6_norm(net) == piece6_norm(Decimal::from(2)), "private net {net}");
    let hold = snap.holds.iter().find(|(id, _)| *id == peer.client_id).expect("hold").1;
    assert!(piece6_norm(hold) == piece6_norm(Decimal::new(6, 1)), "hold {hold}");
    let locked = snap.locked.expect("ledger total is known");
    assert!(piece6_norm(locked) == piece6_norm(Decimal::new(6, 1)), "locked {locked}");
    let flags = snap
        .inclusions
        .iter()
        .find(|(client, trade, _, _)| *client == peer.client_id && *trade == peer.trade_id)
        .expect("inclusion");
    assert!(flags.2 && flags.3, "both inclusion flags stay set");
    let queued = piece6_split(piece6_take(&mut peer));
    assert!(queued.fills.is_empty(), "Q does not emit a retry: {}", queued.fills.len());
    let account = queued.account.expect("Q's Cash mark");
    assert_eq!(account.account_id, peer.account_id);
    client.install_account_watch();
    let opened = piece6_open_cash(&mut peer, &mut portfolio, &account, pass_q.targets);
    piece6_same_pass(&peer, &pass_q);
    assert!(is_complete(&opened.outcome), "Q opens on its Cash wake: {opened:?}");
    assert_eq!(opened.continuation, PassContinuation::Settled);
    assert!(peer.private.ready.load(Ordering::Acquire));
    assert!(passive_connected(&client), "Open is this client's current admission");
    let end = piece6_row(&registry, peer.client_id, peer.trade_id);
    assert_eq!(end.state, Some(ApplicationState::Accepted));
    assert!(end.attempt.is_none());
    assert!(!end.verification);
    assert!(!end.retry);
    assert!(end.floor.is_none(), "no T debt on this covered history");
    assert_eq!(desk.manager(peer.trade_id), 1);
    assert_eq!(desk.positives(peer.trade_id), 1);
    assert_eq!(desk.decline_count(), 1);
    let final_cache = piece6_cache(&desk.cache, &peer.client_id, peer.trade_id, &peer.instrument_id);
    piece6_assert_example_cache(&final_cache);
    let window = peer.private.state.lock().expect("private state").start;
    assert_ne!(window, window_after_decline, "Q commits a distinguishable window");
    assert_ne!(window, pass_q.window);
    drop(portfolio);
    drop(client);
    drop(desk);
    peer.shutdown().await;
}

/// A, reverse. Rollback removes T once. The later positive is `record_positive`
/// before the retry reservation, so the plan projects T once and emits nothing.
/// An earlier partial S stays on A with its own fee.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn piece6_rollback_wins_then_positive_projects_once() {
    let mut peer = ProofPeer::open_book("2.00", "0.00", "2.00").await;
    // open_book always plants a fill row. A zero count is not a partial of A.
    piece6_clear_fills(&peer);
    settle_socket(&mut peer).await;
    peer.push_fill("fill-s", "1.00", "2026-10-17T03:31:20Z");
    piece6_set_fee(&peer, "fill-s", "0.0002");
    piece6_set_book(&peer, "2.00", "1.00", "1.00", "1.00");
    let desk = Piece6Desk::new(&peer);
    let mut client = Piece6Watches(admission_client(&peer, Rc::clone(&desk.cache)));
    piece6_accept_through_engine(&desk, piece6_routed_client(&client), &peer, "2.00");
    client.install_fill_watch();
    client.install_account_watch();
    let mut portfolio = portfolio_on(&desk.cache);
    let registry = piece6_registry(&peer);
    let partial = TradeId::from("fill-s");

    let first = recover_socket(&mut peer).await;
    let emitted = piece6_split(piece6_take(&mut peer));
    let first_pass = piece6_pass(&peer, first);
    assert!(!is_complete(&first_pass.outcome), "{:?}", first_pass.outcome);
    assert!(emitted.updates.is_empty(), "S does not resize A");
    assert_eq!(emitted.fills.len(), 1);
    assert_eq!(piece6_trade(&emitted.fills[0]), partial);
    desk.process(&emitted.fills[0]);
    let account = emitted.account.expect("first Cash mark");
    let opened = piece6_open_cash(&mut peer, &mut portfolio, &account, first_pass.targets);
    assert!(is_complete(&opened.outcome), "S opens: {opened:?}");
    let seeded = piece6_row(&registry, peer.client_id, partial);
    assert_eq!(seeded.state, Some(ApplicationState::Accepted));
    assert!(seeded.order_included && seeded.net_included);
    assert_eq!(desk.manager(partial), 1);
    assert_eq!(desk.manager(peer.trade_id), 0);
    let seeded_cache = piece6_cache(&desk.cache, &peer.client_id, partial, &peer.instrument_id);
    assert!(piece6_norm(seeded_cache.fee) == piece6_norm(piece6_money("0.0002").as_decimal()), "S fee {}", seeded_cache.fee);

    // S opened, so the window is that collection's clock. T is a later fill on
    // the same order and has to fall inside the window. An October stamp is
    // behind it, and once the declined quantity is installed the owned-order
    // backfill does not fetch T again.
    let window = peer.private.state.lock().expect("private state").start;
    let trade_at = UnixNanos::from(window.as_u64().saturating_add(2_000_000_000));
    let updated_at = UnixNanos::from(trade_at.as_u64().saturating_add(1_000_000_000));
    peer.push_fill(TRADE, "2.00", &piece6_iso(trade_at));
    piece6_set_fee(&peer, TRADE, "0.0001");
    piece6_set_book(&peer, "4.00", "3.00", "1.00", "3.00");
    piece6_set_times(&peer, &piece6_iso(updated_at));
    let second = recover_socket(&mut peer).await;
    let emitted = piece6_split(piece6_take(&mut peer));
    let pass_p = piece6_pass(&peer, second);
    assert!(!is_complete(&pass_p.outcome), "P stays closed: {:?}", pass_p.outcome);
    assert_eq!(emitted.fills.len(), 1);
    assert_eq!(emitted.updates.len(), 1);
    let held = emitted.fills[0].clone();
    let update = emitted.updates[0].clone();
    let e1 = piece6_fill_id(&held);
    desk.process(&held);
    let declined = piece6_row(&registry, peer.client_id, peer.trade_id);
    assert_eq!(declined.state, Some(ApplicationState::Declined));
    assert_eq!(declined.attempt, Some(e1));
    assert!(!declined.verification);
    assert_eq!(desk.manager(peer.trade_id), 0);
    assert_eq!(desk.manager(partial), 1, "S is not undone by T's decline");
    assert_eq!(desk.decline_count(), 1);

    let _fence = Piece6FenceGuard;
    super::super::context::arm_owner_first(&registry);
    let worker = piece6_spawn_recover(peer);
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while !super::super::context::send_fence_entered() {
        assert!(
            std::time::Instant::now() < deadline,
            "worker did not reach the owner-first send fence"
        );
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    client.release_account_watch();
    desk.process(&update);
    desk.process(&held);
    let won = piece6_row(&registry, ClientOrderId::from(CLIENT), peer_trade());
    assert_eq!(won.state, Some(ApplicationState::Accepted));
    assert_eq!(won.proof, Some(ProofSource::Publication));
    assert!(won.attempt.is_none());
    super::super::context::release_send_fence();
    let (mut peer, outcome_q) = worker.join().expect("retry worker");
    let pass_q = piece6_pass(&peer, outcome_q);
    assert!(!is_complete(&pass_q.outcome), "Cash keeps Q closed: {:?}", pass_q.outcome);
    let snap = peer
        .private
        .state
        .lock()
        .expect("private state")
        .last_rollback()
        .expect("rollback installed");
    assert!(snap.installed, "rollback removed T before the positive");
    let filled = snap.filled.iter().find(|(id, _)| *id == peer.client_id).expect("filled").1;
    let leaves = snap.leaves.iter().find(|(id, _)| *id == peer.client_id).expect("leaves").1;
    assert!(piece6_norm(filled) == piece6_norm(Decimal::ONE), "only S remains, filled {filled}");
    assert!(piece6_norm(leaves) == piece6_norm(Decimal::from(3)), "leaves {leaves}");
    let net = snap.nets.iter().find(|(id, _)| *id == peer.instrument_id).expect("net").1;
    assert!(piece6_norm(net) == piece6_norm(Decimal::ONE), "net {net}");
    let hold = snap.holds.iter().find(|(id, _)| *id == peer.client_id).expect("hold").1;
    assert!(piece6_norm(hold) == piece6_norm(Decimal::new(18, 1)), "hold {hold}");
    let locked = snap.locked.expect("locked");
    assert!(piece6_norm(locked) == piece6_norm(hold), "locked {locked}");
    let flags = snap
        .inclusions
        .iter()
        .find(|(client, trade, _, _)| *client == peer.client_id && *trade == peer.trade_id)
        .expect("T flags");
    assert!(!flags.2 && !flags.3, "T's effects were cleared once");
    let partial_flags = snap
        .inclusions
        .iter()
        .find(|(client, trade, _, _)| *client == peer.client_id && *trade == partial);
    assert!(
        partial_flags.is_some_and(|flags| flags.2 && flags.3),
        "S stays included"
    );
    let queued = piece6_split(piece6_take(&mut peer));
    assert!(queued.fills.is_empty(), "the positive suppresses the retry emission");
    let account = queued.account.expect("Q Cash");
    client.install_account_watch();
    let opened = piece6_open_cash(&mut peer, &mut portfolio, &account, pass_q.targets);
    piece6_same_pass(&peer, &pass_q);
    assert!(is_complete(&opened.outcome), "Q opens: {opened:?}");
    assert!(passive_connected(&client));
    assert_eq!(desk.manager(peer.trade_id), 1);
    assert_eq!(desk.manager(partial), 1);
    assert_eq!(desk.positives(peer.trade_id), 1);
    assert_eq!(desk.decline_count(), 1);
    let end = piece6_cache(&desk.cache, &peer.client_id, peer.trade_id, &peer.instrument_id);
    assert!(piece6_norm(end.filled) == piece6_norm(Decimal::from(3)), "filled {}", end.filled);
    assert!(piece6_norm(end.leaves) == piece6_norm(Decimal::ONE), "leaves {}", end.leaves);
    assert!(piece6_norm(end.position) == piece6_norm(Decimal::from(3)), "net {}", end.position);
    assert!(
        piece6_norm(end.fee) == piece6_norm(piece6_money("0.0003").as_decimal()),
        "S fee plus T fee {}",
        end.fee
    );
    assert!(end.trades.contains(&partial) && end.trades.contains(&peer.trade_id));
    let row = piece6_row(&registry, peer.client_id, peer.trade_id);
    assert_eq!(row.state, Some(ApplicationState::Accepted));
    assert!(row.attempt.is_none());
    drop(portfolio);
    drop(client);
    drop(desk);
    peer.shutdown().await;
}

fn peer_trade() -> TradeId {
    TradeId::from(TRADE)
}

/// A. One queued retry is the second emission. A later duplicate decline cannot
/// undo Accepted or add a manager fill. `ExecutionEngine::process`.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn piece6_queued_retry_survives_its_duplicate_decline() {
    let mut peer = ProofPeer::open_book("1.00", "0.00", "1.00").await;
    settle_socket(&mut peer).await;
    piece6_example_book(&peer);
    let desk = Piece6Desk::new(&peer);
    let mut client = Piece6Watches(admission_client(&peer, Rc::clone(&desk.cache)));
    piece6_accept_through_engine(&desk, piece6_routed_client(&client), &peer, "1.00");
    client.install_fill_watch();
    client.install_account_watch();
    let mut portfolio = portfolio_on(&desk.cache);
    let registry = piece6_registry(&peer);

    let closed = recover_socket(&mut peer).await;
    let emitted = piece6_split(piece6_take(&mut peer));
    let pass_p = piece6_pass(&peer, closed);
    assert!(!is_complete(&pass_p.outcome));
    assert_eq!(emitted.fills.len(), 1);
    let held_update = emitted.updates[0].clone();
    let declined_fill = emitted.fills[0].clone();
    let e1 = piece6_fill_id(&declined_fill);
    desk.process(&declined_fill);
    assert_eq!(piece6_row(&registry, peer.client_id, peer.trade_id).state, Some(ApplicationState::Declined));
    assert_eq!(desk.manager(peer.trade_id), 0);
    assert_eq!(desk.decline_count(), 1);

    let outcome_q = recover_socket(&mut peer).await;
    let emitted = piece6_split(piece6_take(&mut peer));
    let pass_q = piece6_pass(&peer, outcome_q);
    assert!(!is_complete(&pass_q.outcome), "Q is closed on the retry: {:?}", pass_q.outcome);
    assert_eq!(emitted.fills.len(), 1, "one queued retry");
    assert!(emitted.updates.is_empty(), "the size update is already in the private order");
    let retry = emitted.fills[0].clone();
    let e2 = piece6_fill_id(&retry);
    assert_ne!(e2, e1);
    let row = piece6_row(&registry, peer.client_id, peer.trade_id);
    assert_eq!(row.state, Some(ApplicationState::Pending));
    assert_eq!(row.attempt, Some(e2));
    assert!(!row.verification);
    assert!(row.order_included && row.net_included, "the retry is one provisional contribution");
    assert_eq!(desk.manager(peer.trade_id), 0);
    let snap = peer.private.state.lock().expect("private state").last_rollback().expect("snapshot");
    assert!(snap.installed);
    let filled = snap.filled.iter().find(|(id, _)| *id == peer.client_id).expect("filled").1;
    assert!(piece6_norm(filled) == piece6_norm(Decimal::ZERO), "rollback removed T, filled {filled}");
    let hold = snap.holds.iter().find(|(id, _)| *id == peer.client_id).expect("hold").1;
    assert!(piece6_norm(hold) == piece6_norm(Decimal::new(18, 1)), "hold before replan {hold}");

    desk.process(&held_update);
    desk.process(&retry);
    let won = piece6_row(&registry, peer.client_id, peer.trade_id);
    assert_eq!(won.state, Some(ApplicationState::Accepted));
    assert!(won.attempt.is_none());
    assert_eq!(desk.manager(peer.trade_id), 1);
    assert_eq!(desk.positives(peer.trade_id), 1);
    let applied = piece6_cache(&desk.cache, &peer.client_id, peer.trade_id, &peer.instrument_id);
    piece6_assert_example_cache(&applied);
    desk.process(&retry);
    let still = piece6_row(&registry, peer.client_id, peer.trade_id);
    assert_eq!(still.state, Some(ApplicationState::Accepted), "the duplicate decline does not undo Accepted");
    assert!(still.attempt.is_none());
    assert_eq!(desk.manager(peer.trade_id), 1, "the duplicate adds no manager fill");
    assert_eq!(desk.positives(peer.trade_id), 1);
    assert_eq!(desk.decline_count(), 2, "overfill plus the duplicate decline");
    let after = piece6_cache(&desk.cache, &peer.client_id, peer.trade_id, &peer.instrument_id);
    piece6_assert_example_cache(&after);

    let account = emitted.account.expect("Q Cash");
    let opened = piece6_open_cash(&mut peer, &mut portfolio, &account, pass_q.targets);
    piece6_same_pass(&peer, &pass_q);
    assert!(is_complete(&opened.outcome), "Q opens: {opened:?}");
    assert!(passive_connected(&client));
    assert_eq!(desk.manager(peer.trade_id), 1);
    assert_eq!(piece6_row(&registry, peer.client_id, peer.trade_id).state, Some(ApplicationState::Accepted));
    drop(portfolio);
    drop(client);
    drop(desk);
    peer.shutdown().await;
}

fn piece6_cancel_and_purge(desk: &Piece6Desk, peer: &ProofPeer) {
    let order = desk.cache.borrow().order(&peer.client_id).expect("A").clone();
    let venue = order.venue_order_id().expect("venue binding");
    let ts = UnixNanos::from(order.ts_last().as_u64().saturating_add(1_000));
    let canceled = OrderCanceled::new(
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
    );
    desk.process(&OrderEventAny::Canceled(canceled));
    assert!(desk.cache.borrow().order(&peer.client_id).expect("closed A").is_closed());
    desk.cache.borrow_mut().purge_order(peer.client_id, false).expect("Cache::purge_order");
    assert!(desk.cache.borrow().order(&peer.client_id).is_none(), "Cache.order(A) is absent");
    assert!(desk.cache.borrow().client_order_id(&venue).is_none(), "venue lookup is absent");
    let private = peer.private.state.lock().expect("private state");
    let retained = &private.orders.get(&peer.client_id).expect("adapter binding").order;
    assert!(!retained.is_closed(), "the adapter binding stays");
    assert_eq!(retained.venue_order_id(), Some(venue));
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
    let desk = Piece6Desk::new(&peer);
    let mut client = Piece6Watches(admission_client(&peer, Rc::clone(&desk.cache)));
    piece6_accept_through_engine(&desk, piece6_routed_client(&client), &peer, "1.00");
    client.install_fill_watch();
    client.install_account_watch();
    let mut portfolio = portfolio_on(&desk.cache);
    let registry = piece6_registry(&peer);
    if purged {
        piece6_cancel_and_purge(&desk, &peer);
    }

    let closed = recover_socket(&mut peer).await;
    let emitted = piece6_split(piece6_take(&mut peer));
    let pass_p = piece6_pass(&peer, closed);
    assert!(!is_complete(&pass_p.outcome), "P is closed: {:?}", pass_p.outcome);
    assert!(!peer.private.ready.load(Ordering::Acquire));
    assert!(!passive_connected(&client));
    assert_eq!(emitted.fills.len(), 1);
    let held = emitted.fills[0].clone();
    let e1 = piece6_fill_id(&held);
    let before = piece6_row(&registry, peer.client_id, peer.trade_id);
    assert_eq!(before.state, Some(ApplicationState::Pending));
    assert_eq!(before.attempt, Some(e1));
    assert!(!before.verification);
    assert!(before.proof.is_none());
    assert!(before.deferred.is_none());
    assert!(before.order_included && before.net_included);
    assert_eq!(desk.manager(peer.trade_id), 0);
    assert_eq!(desk.positives(peer.trade_id), 0);
    let cache_before = piece6_cache(&desk.cache, &peer.client_id, peer.trade_id, &peer.instrument_id);
    assert!(cache_before.trades.is_empty());
    let floor = before.floor;

    client.observe_settlement();
    let bare = piece6_row(&registry, peer.client_id, peer.trade_id);
    assert_eq!(bare.state, Some(ApplicationState::Pending), "a bare Pending key stays Pending");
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
    assert_eq!(unavailable.deferred, Some(e1), "the matching rejection is retained");
    assert!(unavailable.verification, "verification is due");
    assert!(unavailable.proof.is_none());
    assert!(unavailable.order_included && unavailable.net_included, "provisional effects stay");
    assert_eq!(unavailable.floor, floor, "the floor stays pinned");
    assert!(!peer.private.ready.load(Ordering::Acquire));
    assert_eq!(desk.manager(peer.trade_id), 0);
    assert_eq!(desk.positives(peer.trade_id), 0);
    assert_eq!(desk.decline_count(), 1);
    assert_eq!(*desk.decline_ids.lock().expect("declines").last().expect("decline"), e1);
    drop(_borrow);

    if purged {
        let timer = Piece6Timer::install();
        client.start_settlement_timer();
        let message = timer
            .rx
            .recv_timeout(std::time::Duration::from_secs(2))
            .expect("settlement timer message");
        assert!(message.dispatch(), "the timer runs on the owner thread");
        if let Some(timer) = client.settlement_timer.as_mut() {
            timer.cancel();
        }
    } else {
        client.observe_settlement();
    }
    let spent = piece6_row(&registry, peer.client_id, peer.trade_id);
    assert_eq!(spent.state, Some(ApplicationState::Declined));
    assert!(!spent.verification, "verification cleared");
    assert!(spent.deferred.is_none(), "the rejection was consumed once");
    assert_eq!(spent.attempt, Some(e1));
    assert!(spent.proof.is_none());
    assert!(spent.retry, "retry debt remains");
    assert_eq!(spent.lookback, before.lookback, "inclusive lookback remains");
    assert!(!peer.private.ready.load(Ordering::Acquire), "no owner grant");
    assert_eq!(desk.manager(peer.trade_id), 0);
    assert_eq!(desk.decline_count(), 1, "no second emission");
    let window = peer.private.state.lock().expect("private state").start;

    let outcome_q = recover_socket(&mut peer).await;
    let emitted = piece6_split(piece6_take(&mut peer));
    let pass_q = piece6_pass(&peer, outcome_q);
    assert!(!is_complete(&pass_q.outcome), "Q is closed: {:?}", pass_q.outcome);
    assert_eq!(emitted.fills.len(), 1, "one retry enqueue");
    let retry = emitted.fills[0].clone();
    let e2 = piece6_fill_id(&retry);
    assert_ne!(e2, e1);
    let row = piece6_row(&registry, peer.client_id, peer.trade_id);
    assert_eq!(row.state, Some(ApplicationState::Pending));
    assert_eq!(row.attempt, Some(e2));
    assert!(!row.verification);
    assert!(row.deferred.is_none());
    assert!(row.proof.is_none());
    assert!(row.order_included && row.net_included, "one provisional contribution");
    assert!(row.floor.is_some(), "floor stays pinned");
    assert_eq!(desk.manager(peer.trade_id), 0);
    assert_eq!(desk.positives(peer.trade_id), 0);
    let absent = piece6_cache(&desk.cache, &peer.client_id, peer.trade_id, &peer.instrument_id);
    assert!(absent.trades.iter().all(|id| *id != peer.trade_id), "Cache T is absent");
    let snap = peer.private.state.lock().expect("private state").last_rollback().expect("rollback");
    assert!(snap.installed, "rollback removed the installed effects");
    let hold = snap.holds.iter().find(|(id, _)| *id == peer.client_id).expect("hold").1;
    assert!(piece6_norm(hold) == piece6_norm(Decimal::new(18, 1)), "hold before replan {hold}");
    let account = emitted.account.expect("Q Cash");
    let still = piece6_open_cash(&mut peer, &mut portfolio, &account, pass_q.targets);
    piece6_same_pass(&peer, &pass_q);
    assert!(!is_complete(&still.outcome), "Pending E2 keeps Q closed through Cash: {still:?}");
    assert_eq!(peer.private.state.lock().expect("private state").start, window, "no successful window advance");
    assert!(!passive_connected(&client));
    client.observe_settlement();
    let recheck = piece6_row(&registry, peer.client_id, peer.trade_id);
    assert_eq!(recheck.state, Some(ApplicationState::Pending));
    assert_eq!(recheck.attempt, Some(e2), "the recheck does not consume E2");
    assert_eq!(desk.decline_count(), 1);
    if purged {
        let declines_before = desk.decline_count();
        desk.process(&held);
        assert!(desk.decline_count() > declines_before, "the obsolete E1 decline is published");
        let after_replay = piece6_row(&registry, peer.client_id, peer.trade_id);
        assert_eq!(after_replay.state, Some(ApplicationState::Pending));
        assert_eq!(after_replay.attempt, Some(e2), "E1 cannot consume E2");
        assert_eq!(desk.manager(peer.trade_id), 0);
        assert_eq!(desk.positives(peer.trade_id), 0);
        let _held_retry = retry;
    }
    drop(portfolio);
    drop(client);
    drop(desk);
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
    let desk = Piece6Desk::new(&peer);
    let mut client = Piece6Watches(admission_client(&peer, Rc::clone(&desk.cache)));
    piece6_accept_through_engine(&desk, piece6_routed_client(&client), &peer, "3.00");
    client.install_fill_watch();
    client.install_account_watch();
    let mut portfolio = portfolio_on(&desk.cache);
    piece6_position_cover(&desk, &peer, UnixNanos::from(retained_ts.as_u64().saturating_add(1_000_000_000)));
    let covered = piece6_cache(&desk.cache, &peer.client_id, peer.trade_id, &peer.instrument_id);
    let covered_net = covered.position;
    piece6_cover(&desk, &peer, peer.trade_id, "2.00", retained_ts, "0.0001");
    let historical = piece6_cache(&desk.cache, &peer.client_id, peer.trade_id, &peer.instrument_id);
    assert_eq!(historical.ts_event, Some(retained_ts), "the retained OrderFilled.ts_event");
    assert!(piece6_norm(historical.position) == piece6_norm(covered_net), "covered net stays");
    assert_eq!(desk.positives(peer.trade_id), 0, "snapshot coverage emits no instrument positive");
    assert_eq!(desk.manager(peer.trade_id), 1, "the strategy still receives the historical fill");
    let history = desk.manager(peer.trade_id);

    let closed = recover_socket(&mut peer).await;
    let emitted = piece6_split(piece6_take(&mut peer));
    let pass_p = piece6_pass(&peer, closed);
    assert!(!is_complete(&pass_p.outcome), "P is closed: {:?}", pass_p.outcome);
    assert_eq!(emitted.fills.len(), 1);
    let held = emitted.fills[0].clone();
    let OrderEventAny::Filled(fill) = &held else { panic!("fill") };
    assert_eq!(fill.ts_event, rest_ts, "the emitted event uses REST created_time");
    assert_ne!(fill.ts_event, historical.ts_event.unwrap());
    assert_ne!(fill.ts_init, historical.ts_init.unwrap(), "ts_init is not the venue instant");
    let e1 = fill.event_id;
    assert_eq!(desk.manager(peer.trade_id), history, "P adds no manager fill");
    let row = piece6_row(&registry_of(&peer), peer.client_id, peer.trade_id);
    assert_eq!(row.state, Some(ApplicationState::Pending));
    assert_eq!(row.attempt, Some(e1));
    let registry = registry_of(&peer);

    desk.process(&held);
    let conflict = piece6_row(&registry, peer.client_id, peer.trade_id);
    assert_eq!(conflict.state, Some(ApplicationState::Pending), "conflict does not decline");
    assert!(conflict.verification, "verification is due");
    assert!(conflict.proof.is_none());
    assert_eq!(conflict.attempt, Some(e1));
    assert!(conflict.deferred.is_none(), "conflict ends deferred absence authority");
    assert_eq!(desk.manager(peer.trade_id), history);
    assert_eq!(desk.positives(peer.trade_id), 0);
    assert_eq!(desk.decline_count(), 1);
    let account = emitted.account.expect("P Cash");
    let still = piece6_open_cash(&mut peer, &mut portfolio, &account, pass_p.targets);
    piece6_same_pass(&peer, &pass_p);
    assert!(!is_complete(&still.outcome), "the conflict keeps P closed through Cash: {still:?}");
    assert_eq!(still.continuation, PassContinuation::NeedsVenue);
    let end = piece6_row(&registry, peer.client_id, peer.trade_id);
    assert_eq!(end.state, Some(ApplicationState::Pending));
    assert_eq!(end.attempt, Some(e1), "the same unresolved attempt");
    assert!(end.verification);
    assert!(end.proof.is_none());
    assert!(end.floor.is_some(), "debt and floor stay");
    assert_eq!(desk.manager(peer.trade_id), history, "no additional raw callback");
    assert_eq!(desk.positives(peer.trade_id), 0);
    assert_eq!(desk.decline_count(), 1, "no additional emission");
    let cache = piece6_cache(&desk.cache, &peer.client_id, peer.trade_id, &peer.instrument_id);
    assert_eq!(cache.ts_event, Some(retained_ts));
    assert!(piece6_norm(cache.position) == piece6_norm(covered_net));
    assert!(piece6_norm(cache.filled) == piece6_norm(Decimal::from(2)));
    assert!(!passive_connected(&client));
    let cached_account = desk.cache.borrow().account(&peer.account_id).expect("account").last_event().expect("event").event_id;
    assert_eq!(cached_account, account.event_id, "this pass's Cash was delivered");
    drop(portfolio);
    drop(client);
    drop(desk);
    peer.shutdown().await;
}

fn registry_of(peer: &ProofPeer) -> Arc<Mutex<FillRegistry>> {
    piece6_registry(peer)
}

/// C. The rejection lookup is unavailable, then hydration sees the conflicting
/// receipt. A sibling fill on A with no contrary scoped row is credited. T is not.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn piece6_unavailable_conflict_does_not_credit_t() {
    let mut peer = ProofPeer::open_book("3.00", "0.00", "3.00").await;
    settle_socket(&mut peer).await;
    let retained_ts = piece6_ns("2026-10-17T03:31:30Z");
    let sibling_ts = piece6_ns("2026-10-17T03:31:20Z");
    let rest_time = "2026-10-17T03:31:30.000000001Z";
    peer.push_fill(TRADE, "2.00", rest_time);
    piece6_set_fee(&peer, TRADE, "0.0001");
    piece6_set_book(&peer, "3.00", "2.00", "1.00", "2.00");
    let desk = Piece6Desk::new(&peer);
    let mut client = Piece6Watches(admission_client(&peer, Rc::clone(&desk.cache)));
    piece6_accept_through_engine(&desk, piece6_routed_client(&client), &peer, "3.00");
    client.install_fill_watch();
    client.install_account_watch();
    let mut portfolio = portfolio_on(&desk.cache);
    let sibling = TradeId::from("fill-s");
    piece6_position_cover(&desk, &peer, UnixNanos::from(retained_ts.as_u64().saturating_add(1_000_000_000)));
    piece6_cover(&desk, &peer, sibling, "1.00", sibling_ts, "0.0002");
    piece6_cover(&desk, &peer, peer.trade_id, "2.00", retained_ts, "0.0001");
    assert_eq!(desk.manager(sibling), 1);
    assert_eq!(desk.manager(peer.trade_id), 1);
    assert_eq!(desk.positives(peer.trade_id), 0);
    assert_eq!(desk.positives(sibling), 0);

    let closed = recover_socket(&mut peer).await;
    let emitted = piece6_split(piece6_take(&mut peer));
    let pass_p = piece6_pass(&peer, closed);
    assert!(!is_complete(&pass_p.outcome));
    assert_eq!(emitted.fills.len(), 1);
    assert_eq!(piece6_trade(&emitted.fills[0]), peer.trade_id);
    let held = emitted.fills[0].clone();
    let e1 = piece6_fill_id(&held);
    let registry = piece6_registry(&peer);
    assert!(piece6_row(&registry, peer.client_id, sibling).state.is_none(), "S is not bound by REST");

    desk.contend.store(true, Ordering::SeqCst);
    let _borrow = Piece6BorrowGuard;
    desk.process(&held);
    desk.contend.store(false, Ordering::SeqCst);
    let unavailable = piece6_row(&registry, peer.client_id, peer.trade_id);
    assert_eq!(unavailable.deferred, Some(e1));
    assert!(unavailable.verification);
    assert_eq!(unavailable.state, Some(ApplicationState::Pending));
    drop(_borrow);

    client.observe_settlement();
    let resolved = piece6_row(&registry, peer.client_id, peer.trade_id);
    assert_eq!(resolved.state, Some(ApplicationState::Pending), "conflict is not a negative");
    assert!(resolved.verification);
    assert!(resolved.deferred.is_none());
    assert!(resolved.proof.is_none());
    assert_eq!(resolved.attempt, Some(e1));
    let sibling_row = piece6_row(&registry, peer.client_id, sibling);
    assert_eq!(sibling_row.state, Some(ApplicationState::Accepted), "hydration examined A and credited S");
    assert_eq!(sibling_row.proof, Some(ProofSource::CacheReceipt));
    assert_eq!(desk.manager(peer.trade_id), 1);
    assert_eq!(desk.positives(peer.trade_id), 0);
    let account = emitted.account.expect("P Cash");
    let still = piece6_open_cash(&mut peer, &mut portfolio, &account, pass_p.targets);
    piece6_same_pass(&peer, &pass_p);
    assert!(!is_complete(&still.outcome), "T keeps this pass closed: {still:?}");
    let end = piece6_row(&registry, peer.client_id, peer.trade_id);
    assert_ne!(end.state, Some(ApplicationState::Accepted));
    assert!(end.proof.is_none());
    assert_eq!(desk.manager(peer.trade_id), 1);
    drop(portfolio);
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
    let desk = Piece6Desk::new(&peer);
    let mut client = Piece6Watches(admission_client(&peer, Rc::clone(&desk.cache)));
    piece6_accept_through_engine(&desk, piece6_routed_client(&client), &peer, "3.00");
    client.install_fill_watch();
    client.install_account_watch();
    let mut portfolio = portfolio_on(&desk.cache);
    piece6_position_cover(&desk, &peer, UnixNanos::from(venue_ts.as_u64().saturating_add(1_000_000_000)));
    piece6_cover(&desk, &peer, peer.trade_id, "2.00", venue_ts, "0.0001");
    let retained = piece6_cache(&desk.cache, &peer.client_id, peer.trade_id, &peer.instrument_id);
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
        .set_wake(Arc::new(move |application| {
            let command = if application {
                PrivateStreamCommand::Application
            } else {
                PrivateStreamCommand::Refresh
            };
            let _ = wake.send(command);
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
    assert!(!is_complete(&pass_p.outcome), "P is closed while E1 is held: {:?}", pass_p.outcome);
    assert_eq!(emitted.fills.len(), 1);
    let held = emitted.fills[0].clone();
    let OrderEventAny::Filled(fill) = &held else { panic!("fill") };
    assert_eq!(fill.ts_event, retained.ts_event.expect("retained ts_event"));
    assert_ne!(fill.ts_init, retained.ts_init.expect("retained ts_init"));
    assert_eq!(desk.manager(peer.trade_id), 1);
    let registry = piece6_registry(&peer);
    let e1 = fill.event_id;
    assert_eq!(piece6_row(&registry, peer.client_id, peer.trade_id).attempt, Some(e1));
    let account = emitted.account.expect("P Cash");
    while peer.requests.try_recv().is_ok() {}

    let private = &peer.private;
    let requests = &mut peer.requests;
    let events = &mut peer.ws_events;
    let finished = std::thread::scope(|scope| {
        let worker = scope.spawn(|| drive_wakes(private, requests, events, 2));
        portfolio.update_account(&account);
        let mid = piece6_row(&registry, peer.client_id, peer.trade_id);
        assert_eq!(mid.state, Some(ApplicationState::Pending), "Cash does not accept the held copy");
        assert!(!peer.private.ready.load(Ordering::Acquire));
        pause.store(true, Ordering::SeqCst);
        desk.process(&held);
        worker.join().expect("application driver")
    });
    assert!(!is_complete(&finished[0].outcome), "the Cash wake stays closed: {:?}", finished[0]);
    assert!(is_complete(&finished[1].outcome), "the exact receipt opens this P: {:?}", finished[1]);
    piece6_same_pass(&peer, &pass_p);
    assert_eq!(peer.http_targets.lock().expect("targets").len(), pass_p.targets, "no further collection");
    assert!(peer.private.ready.load(Ordering::Acquire));
    assert!(passive_connected(&client));
    let end = piece6_row(&registry, peer.client_id, peer.trade_id);
    assert_eq!(end.state, Some(ApplicationState::Accepted));
    assert_eq!(end.proof, Some(ProofSource::CacheReceipt));
    assert!(end.attempt.is_none());
    assert!(!end.verification);
    assert!(end.deferred.is_none());
    assert_eq!(desk.manager(peer.trade_id), 1, "no additional manager delivery");
    assert_eq!(desk.positives(peer.trade_id), 0, "the duplicate is not an instrument positive");
    assert_eq!(desk.decline_count(), 1);
    assert!(peer.private.state.lock().expect("private state").last_rollback().is_none(), "no rollback");
    let cache = piece6_cache(&desk.cache, &peer.client_id, peer.trade_id, &peer.instrument_id);
    assert_eq!(cache.trades.iter().filter(|id| **id == peer.trade_id).count(), 1);
    assert!(piece6_norm(cache.fee) == piece6_norm(piece6_money("0.0001").as_decimal()));
    drop(portfolio);
    drop(client);
    drop(desk);
    peer.shutdown().await;
}
