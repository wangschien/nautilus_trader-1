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

use nautilus_common::{clock::Clock, messages::execution::CancelOrder};
use nautilus_model::{
    events::{
        OrderPendingCancel,
        order::spec::{OrderCancelDeniedSpec, OrderPendingCancelSpec, OrderTriggeredSpec},
    },
    instruments::stubs::binary_option,
    orders::OrderError,
    types::fixed::FIXED_PRECISION,
};

use super::*;
use crate::matching_engine::{
    config::L2QueuePolicy::{self, F, P, T},
    l2_queue::QueueDiagnosticEvent,
};

const START_MS: u64 = 1_700_000_000_000;
const LIMIT: &str = "0.500";
const BID: OrderSide = OrderSide::Buy;
const ASK: OrderSide = OrderSide::Sell;

struct Replay {
    engine: OrderMatchingEngine,
    clock: Rc<RefCell<VirtualClock>>,
    events: Rc<RefCell<Vec<OrderEventAny>>>,
    sequence: u64,
    receive_ms: u64,
}

impl Replay {
    fn new(policy: L2QueuePolicy) -> Self {
        Self::with_policy(Some(policy), true)
    }

    fn with_policy(policy: Option<L2QueuePolicy>, diagnostics: bool) -> Self {
        let instrument = InstrumentAny::BinaryOption(binary_option());
        let clock = Rc::new(RefCell::new(VirtualClock::new()));
        let cache = Rc::new(RefCell::new(Cache::default()));
        let events = Rc::new(RefCell::new(Vec::new()));
        let mut engine = OrderMatchingEngine::new(
            instrument,
            1,
            FillModelHandle::default(),
            FeeModelAny::MakerTaker(MakerTakerFeeModel::zero()).into(),
            BookType::L2_MBP,
            OmsType::Netting,
            AccountType::Margin,
            clock.clone(),
            cache.clone(),
            OrderMatchingEngineConfig::builder()
                .queue_position(true)
                .maybe_l2_queue_policy(policy)
                .order_priority_reset_policy(OrderPriorityResetPolicy::PriceOrQuantityIncrease)
                .build(),
        );
        let saved_events = events.clone();
        engine.set_event_handler(Rc::new(move |event| {
            match &event {
                OrderEventAny::ModifyRejected(_) | OrderEventAny::CancelRejected(_) => {}
                OrderEventAny::Triggered(triggered) => {
                    let cache = cache.borrow();
                    let order = cache.order(&triggered.client_order_id).unwrap();
                    assert_eq!(order.is_triggered(), Some(true));
                }
                _ => {
                    cache.borrow_mut().update_order(&event).unwrap();
                }
            }
            saved_events.borrow_mut().push(event);
        }));
        if diagnostics {
            engine.enable_queue_diagnostics();
        }

        Self {
            engine,
            clock,
            events,
            sequence: 0,
            receive_ms: START_MS,
        }
    }

    fn receive(&mut self) -> UnixNanos {
        self.receive_ms += 1;
        let t = UnixNanos::from(self.receive_ms * 1_000_000);
        self.clock.borrow_mut().advance_time(t, true);
        t
    }

    fn delta(
        &mut self,
        ms: u64,
        action: BookAction,
        side: OrderSide,
        price: &str,
        size: &str,
        flags: u8,
    ) -> OrderBookDelta {
        self.sequence += 1;
        let ts_init = self.receive();
        OrderBookDelta::new(
            self.engine.instrument.id(),
            action,
            BookOrder::new(side, Price::from(price), Quantity::from(size), 1),
            flags,
            self.sequence,
            Self::ts(ms),
            ts_init,
        )
    }

    fn ts(ms: u64) -> UnixNanos {
        UnixNanos::from((START_MS + ms) * 1_000_000)
    }

    fn snapshot(&mut self, ms: u64, bid: &str, ask: &str) {
        self.sequence += 1;
        let ts_init = self.receive();
        let iid = self.engine.instrument.id();
        let clear = OrderBookDelta::clear(iid, self.sequence, Self::ts(ms), ts_init);
        let buy = self.delta(
            ms,
            BookAction::Add,
            BID,
            LIMIT,
            bid,
            RecordFlag::F_SNAPSHOT as u8,
        );
        let sell = self.delta(
            ms,
            BookAction::Add,
            ASK,
            "0.510",
            ask,
            RecordFlag::F_SNAPSHOT as u8 | RecordFlag::F_LAST as u8,
        );
        self.engine
            .process_order_book_deltas(&OrderBookDeltas::new(iid, vec![clear, buy, sell]))
            .unwrap();
    }

    fn set(&mut self, ms: u64, side: OrderSide, price: &str, size: &str) {
        let delta = self.delta(
            ms,
            BookAction::Update,
            side,
            price,
            size,
            RecordFlag::F_LAST as u8,
        );
        self.engine.process_order_book_delta(&delta).unwrap();
    }

    fn delete(&mut self, ms: u64, side: OrderSide, price: &str) {
        let delta = self.delta(
            ms,
            BookAction::Delete,
            side,
            price,
            "0.00",
            RecordFlag::F_LAST as u8,
        );
        self.engine.process_order_book_delta(&delta).unwrap();
    }

    fn print(&mut self, ms: u64, price: &str, qty: &str, aggressor: AggressorSide, id: &str) {
        let ts_init = self.receive();
        self.engine.process_trade_tick(&TradeTick::new(
            self.engine.instrument.id(),
            Price::from(price),
            Quantity::from(qty),
            aggressor,
            TradeId::from(id),
            Self::ts(ms),
            ts_init,
        ));
    }

    fn close_ms(&mut self, ms: u64) {
        self.set(ms, BID, "0.450", "12.34");
        self.print(
            ms,
            "0.550",
            "1.00",
            AggressorSide::Sell,
            &format!("WATERMARK-{ms}"),
        );
    }

    fn submit(&mut self, id: &str, side: OrderSide, price: &str, qty: &str, tif: TimeInForce) {
        let mut order = OrderTestBuilder::new(OrderType::Limit)
            .instrument_id(self.engine.instrument.id())
            .client_order_id(ClientOrderId::from(id))
            .side(side)
            .price(Price::from(price))
            .quantity(Quantity::from(qty))
            .time_in_force(tif)
            .post_only(tif != TimeInForce::Ioc)
            .submit(true)
            .build();
        process_cached_order(&mut self.engine, &mut order, AccountId::from("SIM-001"));
    }

    fn amend(&mut self, id: &str, qty: Option<&str>, price: Option<&str>) {
        let order = self.order(id);
        let ts = self.clock.borrow().timestamp_ns();
        let command = ModifyOrder::new(
            order.trader_id(),
            None,
            order.strategy_id(),
            order.instrument_id(),
            order.client_order_id(),
            order.venue_order_id(),
            qty.map(Quantity::from),
            price.map(Price::from),
            None,
            UUID4::new(),
            ts,
            None,
            None,
        );
        self.engine
            .process_modify(&command, AccountId::from("SIM-001"));
    }

    fn cancel(&mut self, id: &str) {
        let order = self.order(id);
        let ts = self.clock.borrow().timestamp_ns();
        let command = CancelOrder::new(
            order.trader_id(),
            None,
            order.strategy_id(),
            order.instrument_id(),
            order.client_order_id(),
            order.venue_order_id(),
            UUID4::new(),
            ts,
            None,
            None,
        );
        self.engine
            .process_cancel(&command, AccountId::from("SIM-001"));
    }

    fn order(&self, id: &str) -> OrderAny {
        self.engine
            .cache
            .borrow()
            .order(&ClientOrderId::from(id))
            .unwrap()
            .clone()
    }

    fn ahead(&self, id: &str) -> Option<QuantityRaw> {
        self.engine
            .queue_ahead_total
            .get(&ClientOrderId::from(id))
            .map(|p| p.1)
    }

    fn assert_order(&self, id: &str, ahead: Option<&str>, filled: &str) {
        assert_eq!(
            self.ahead(id),
            ahead.map(|q| Quantity::from(q).raw()),
            "{id} ahead"
        );
        assert_eq!(
            self.order(id).filled_qty(),
            Quantity::from(filled),
            "{id} filled"
        );
    }

    fn assert_leaves(&self, id: &str, total: &str, leaves: &str) {
        let order = self.order(id);
        assert_eq!(order.quantity(), Quantity::from(total));
        assert_eq!(order.leaves_qty(), Quantity::from(leaves));
    }

    fn observations(&self, kind: &str) -> Vec<&QueueDiagnosticEvent> {
        self.engine
            .queue_diagnostics()
            .unwrap()
            .events
            .iter()
            .filter(|e| e.kind == kind)
            .collect()
    }

    fn count(&self, label: &str) -> u128 {
        self.engine
            .queue_diagnostics()
            .unwrap()
            .counters
            .get(label)
            .copied()
            .unwrap_or_default()
    }
}

#[rstest]
fn l2_queue_pairs_print_and_decrease_in_either_order(
    #[values(T, P, F)] policy: L2QueuePolicy,
    #[values(false, true)] depth_first: bool,
) {
    let mut r = Replay::new(policy);
    r.snapshot(1, "100.00", "100.00");
    r.submit("BID", BID, LIMIT, "1.00", TimeInForce::Gtc);
    if depth_first {
        r.set(2, BID, LIMIT, "30.00");
    }
    r.print(2, LIMIT, "70.00", AggressorSide::Sell, "SELL-70");
    if !depth_first {
        r.set(2, BID, LIMIT, "30.00");
    }
    r.assert_order("BID", Some("30.00"), "0.00");
    r.print(3, LIMIT, "30.00", AggressorSide::Sell, "SELL-30");
    r.delete(3, BID, LIMIT);
    r.close_ms(4);
    r.assert_order("BID", Some("0.00"), "0.00");
    assert_eq!(r.count("cancellation_credit"), 0);
    assert_eq!(
        r.count("matched_drop_quantity"),
        u128::from(Quantity::from("100.00").raw())
    );
}

#[rstest]
#[case(T, "40.00")]
#[case(P, "16.00")]
#[case(F, "0.00")]
fn l2_queue_credits_only_resolved_cancellations(
    #[case] policy: L2QueuePolicy,
    #[case] expected: &str,
) {
    let mut r = Replay::new(policy);
    r.snapshot(1, "40.00", "20.00");
    r.submit("BID", BID, LIMIT, "1.00", TimeInForce::Gtc);
    r.set(2, BID, LIMIT, "100.00");
    r.set(3, BID, LIMIT, "40.00");
    r.assert_order("BID", Some("40.00"), "0.00");
    r.close_ms(4);
    r.assert_order("BID", Some(expected), "0.00");
    r.set(5, ASK, "0.490", "10.00");
    r.assert_order("BID", Some(expected), "0.00");
    r.print(5, LIMIT, "1.00", AggressorSide::Sell, "ELIGIBLE");
    match policy {
        T => r.assert_order("BID", Some("39.00"), "0.00"),
        P => r.assert_order("BID", Some("15.00"), "0.00"),
        F => r.assert_order("BID", None, "1.00"),
    }
}

#[rstest]
#[case(T, "10.00", "5.65", false)]
#[case(P, "6.67", "2.32", false)]
#[case(F, "4.00", "0.00", false)]
#[case(F, "4.00", "0.00", true)]
fn l2_queue_worked_example(
    #[case] policy: L2QueuePolicy,
    #[case] credited: &str,
    #[case] burned: &str,
    #[case] repost: bool,
) {
    let mut r = Replay::new(policy);
    r.snapshot(1, "10.00", "12.00");
    r.submit("BID", BID, LIMIT, "1.00", TimeInForce::Gtc);
    r.set(2, BID, LIMIT, "18.00");
    r.set(3, BID, LIMIT, "12.00");
    r.close_ms(4);
    r.assert_order("BID", Some(credited), "0.00");
    r.print(5, LIMIT, "4.35", AggressorSide::Sell, "FIRST");
    let partial = if policy == F { "0.35" } else { "0.00" };
    r.assert_order("BID", Some(burned), partial);
    r.set(5, BID, LIMIT, "7.65");
    r.close_ms(6);
    r.assert_order("BID", Some(burned), partial);
    if repost {
        r.assert_leaves("BID", "1.00", "0.65");
        r.cancel("BID");
        r.set(7, BID, LIMIT, "9.00");
        r.submit("REPOST", BID, LIMIT, "0.65", TimeInForce::Gtc);
        r.assert_order("REPOST", Some("9.00"), "0.00");
        r.print(8, LIMIT, "0.65", AggressorSide::Sell, "SECOND");
        r.assert_order("REPOST", Some("8.35"), "0.00");
        r.assert_order("BID", None, "0.35");
        return;
    }
    r.print(7, LIMIT, "0.65", AggressorSide::Sell, "SECOND");
    match policy {
        T => r.assert_order("BID", Some("5.00"), "0.00"),
        P => r.assert_order("BID", Some("1.67"), "0.00"),
        F => r.assert_order("BID", None, "1.00"),
    }
}

#[rstest]
fn l2_queue_resets_only_on_successful_reprice_increase_and_repost() {
    let mut r = Replay::new(F);
    r.snapshot(1, "1.00", "10.00");
    r.submit("BID", BID, LIMIT, "1.00", TimeInForce::Gtc);
    r.print(2, LIMIT, "1.40", AggressorSide::Sell, "PARTIAL");
    r.set(2, BID, LIMIT, "3.00");
    r.assert_order("BID", Some("0.00"), "0.40");
    let interval = r.observations("snapshot")[0].interval.id;
    r.amend("BID", Some("0.80"), None);
    r.assert_order("BID", Some("0.00"), "0.40");
    r.assert_leaves("BID", "0.80", "0.40");
    r.amend("BID", Some("0.80"), Some(LIMIT));
    r.assert_leaves("BID", "0.80", "0.40");
    assert_eq!(r.count("snapshot"), 1);
    r.amend("BID", None, Some("0.510"));
    r.assert_order("BID", Some("0.00"), "0.40");
    r.assert_leaves("BID", "0.80", "0.40");
    assert_eq!(r.order("BID").price(), Some(Price::from(LIMIT)));
    assert_eq!(r.count("snapshot"), 1);
    assert_eq!(
        r.engine.queue_state.as_ref().unwrap().intervals[&ClientOrderId::from("BID")].id,
        interval
    );
    assert!(
        r.events
            .borrow()
            .iter()
            .any(|e| matches!(e, OrderEventAny::ModifyRejected(_)))
    );
    r.amend("BID", Some("0.90"), None);
    r.assert_order("BID", Some("3.00"), "0.40");
    r.assert_leaves("BID", "0.90", "0.50");
    assert_eq!(
        r.observations("snapshot")[1].quantity,
        Quantity::from("0.50").raw()
    );
    r.set(3, BID, "0.490", "0.70");
    r.amend("BID", None, Some("0.490"));
    r.assert_order("BID", Some("0.70"), "0.40");
    r.assert_leaves("BID", "0.90", "0.50");
    assert_eq!(
        r.observations("snapshot")[2].quantity,
        Quantity::from("0.50").raw()
    );
    r.cancel("BID");
    r.assert_order("BID", None, "0.40");
    r.submit("REPOST", BID, "0.490", "0.50", TimeInForce::Gtc);
    r.assert_order("REPOST", Some("0.70"), "0.00");
    r.print(4, "0.490", "1.20", AggressorSide::Sell, "COMPLETE");
    r.assert_order("REPOST", None, "0.50");
    r.amend("REPOST", Some("0.60"), None);
    r.cancel("REPOST");
    r.assert_order("REPOST", None, "0.50");
    assert_eq!(r.count("snapshot"), 4);
}

#[rstest]
fn l2_queue_uses_effective_ordinal_and_keeps_attribution_across_insertions() {
    let mut r = Replay::new(F);
    r.snapshot(1, "10.00", "10.00");

    // The first market event at the effective time precedes the command.
    r.set(9, BID, LIMIT, "3.00");
    r.submit("AFTER-DROP", BID, LIMIT, "1.00", TimeInForce::Gtc);
    r.print(9, LIMIT, "7.00", AggressorSide::Sell, "DROP-THEN-TRADE");
    r.print(9, LIMIT, "7.00", AggressorSide::Sell, "DROP-THEN-TRADE");
    r.assert_order("AFTER-DROP", Some("3.00"), "0.00");
    r.print(9, LIMIT, "4.00", AggressorSide::Sell, "TIED-DISTINCT");
    r.assert_order("AFTER-DROP", None, "1.00");
    r.cancel("AFTER-DROP");
    assert_eq!(r.order("AFTER-DROP").status(), OrderStatus::Filled);

    r.submit("AFTER-PRINT", BID, LIMIT, "1.00", TimeInForce::Gtc);
    r.delete(9, BID, LIMIT);
    r.close_ms(10);
    r.assert_order("AFTER-PRINT", Some("0.00"), "0.00");
    r.print(
        9,
        LIMIT,
        "10.00",
        AggressorSide::Sell,
        "LATE-TO-CLOSED-GROUP",
    );
    r.assert_order("AFTER-PRINT", Some("0.00"), "0.00");
    assert_eq!(r.count("late_prints"), 1);
    assert_eq!(r.count("duplicate_prints"), 1);
    assert_eq!(r.count("stale_execution"), 1);
}

#[rstest]
fn l2_queue_quarantines_unknown_and_gates_cross_and_strict_throughs() {
    let mut r = Replay::new(F);
    r.snapshot(1, "2.00", "10.00");
    r.submit("BID", BID, LIMIT, "1.00", TimeInForce::Gtc);
    r.snapshot(2, "1.00", "10.00");
    r.assert_order("BID", Some("2.00"), "0.00");
    r.print(3, LIMIT, "5.00", AggressorSide::Buy, "OPPOSITE");
    r.set(3, BID, LIMIT, "1.50");
    r.set(4, BID, LIMIT, "0.50");
    r.print(4, LIMIT, "1.00", AggressorSide::NoAggressor, "UNKNOWN");
    r.close_ms(5);
    r.assert_order("BID", Some("2.00"), "0.00");
    r.print(6, "0.495", "10.00", AggressorSide::Sell, "BLOCKED-THROUGH");
    r.assert_order("BID", Some("2.00"), "0.00");
    let vetoes = r.observations("blocked_through");
    assert_eq!(vetoes.len(), 1);
    assert_eq!(vetoes[0].interval.side, BID);
    assert_eq!(vetoes[0].quantity, Quantity::from("1.00").raw());
    r.delete(7, BID, LIMIT);
    r.close_ms(8);
    r.assert_order("BID", Some("1.50"), "0.00");
    r.print(9, LIMIT, "1.50", AggressorSide::Sell, "EXACTLY-AHEAD");
    r.set(9, ASK, "0.490", "1.00");
    r.assert_order("BID", Some("0.00"), "0.00");
    r.print(
        9,
        LIMIT,
        "1.00",
        AggressorSide::NoAggressor,
        "UNKNOWN-AT-ZERO",
    );
    r.print(9, LIMIT, "1.00", AggressorSide::Buy, "OPPOSITE-AT-ZERO");
    r.assert_order("BID", Some("0.00"), "0.00");
    r.print(10, "0.495", "1.00", AggressorSide::Sell, "THROUGH-AT-ZERO");
    r.assert_order("BID", None, "1.00");
    let fills: Vec<_> = r
        .events
        .borrow()
        .iter()
        .filter_map(|e| {
            if let OrderEventAny::Filled(fill) = e {
                Some(fill.last_px)
            } else {
                None
            }
        })
        .collect();
    assert_eq!(fills, [Price::from(LIMIT)]);
}

#[rstest]
fn audit_opposite_side_depth_loss(#[values(T, P, F)] policy: L2QueuePolicy) {
    let mut r = Replay::new(policy);
    r.snapshot(1, "2.00", "1.00");
    r.submit("B", BID, LIMIT, "1.00", TimeInForce::Gtc);
    r.set(2, ASK, LIMIT, "3.00");
    r.set(2, ASK, LIMIT, "1.00");
    r.close_ms(3);
    r.assert_order("B", Some("2.00"), "0.00");
    assert_eq!(r.count("cancellation_credit"), 0);
    assert_eq!(r.count("resolved_drop_count"), 1);
    assert_eq!(r.count("unknown_aggressor_prints"), 0);
}

#[rstest]
fn l2_queue_exit_reprices_and_ioc_consumes_only_available_depth() {
    let mut r = Replay::new(P);
    r.snapshot(1, "0.35", "10.00");
    r.submit("ENTRY", BID, LIMIT, "1.00", TimeInForce::Gtc);
    r.print(2, LIMIT, "1.35", AggressorSide::Sell, "ENTRY-FILL");
    r.assert_order("ENTRY", None, "1.00");
    r.submit("EXIT", ASK, "0.510", "1.00", TimeInForce::Gtc);
    r.set(3, ASK, "0.505", "2.00");
    r.amend("EXIT", None, Some("0.505"));
    r.assert_order("EXIT", Some("2.00"), "0.00");
    r.cancel("EXIT");
    r.submit("FLATTEN", ASK, LIMIT, "1.00", TimeInForce::Ioc);
    assert_eq!(r.order("FLATTEN").status(), OrderStatus::Canceled);
    r.assert_order("FLATTEN", None, "0.35");
    r.delete(4, BID, LIMIT);
    r.submit("EMPTY", ASK, LIMIT, "0.65", TimeInForce::Ioc);
    assert_eq!(r.order("EMPTY").status(), OrderStatus::Canceled);
    r.assert_order("EMPTY", None, "0.00");
    let residual = r.order("ENTRY").filled_qty() - r.order("FLATTEN").filled_qty();
    assert_eq!(residual, Quantity::from("0.65"));
    let snapshots = r.observations("snapshot");
    assert_eq!(snapshots.len(), 3);
    for (event, (price, rank)) in snapshots[1..]
        .iter()
        .zip([("0.510", "10.00"), ("0.505", "2.00")])
    {
        assert_eq!(event.interval.order_id, ClientOrderId::from("EXIT"));
        assert_eq!(event.interval.side, ASK);
        assert_eq!(event.interval.price, Price::from(price).raw());
        assert_eq!(event.ahead, Some(Quantity::from(rank).raw()));
        assert_eq!(event.quantity, Quantity::from("1.00").raw());
    }
}

#[rstest]
fn l2_queue_pairs_split_volume_and_withholds_ambiguous_residuals() {
    let mut r = Replay::new(F);
    r.snapshot(1, "20.00", "20.00");
    r.submit("BID", BID, LIMIT, "1.00", TimeInForce::Gtc);
    let first = r.delta(2, BookAction::Update, BID, LIMIT, "17.00", 0);
    let last = r.delta(
        2,
        BookAction::Update,
        BID,
        LIMIT,
        "12.00",
        RecordFlag::F_LAST as u8,
    );
    r.engine
        .process_order_book_deltas(&OrderBookDeltas::new(
            r.engine.instrument.id(),
            vec![first, last],
        ))
        .unwrap();
    r.print(2, LIMIT, "8.00", AggressorSide::Sell, "COMBINED");
    r.close_ms(3);
    r.assert_order("BID", Some("12.00"), "0.00");
    assert_eq!(r.count("matched_pair_count"), 2);
    assert_eq!(r.count("matched_drop_count"), 2);
    assert_eq!(
        r.count("matched_drop_quantity"),
        u128::from(Quantity::from("8.00").raw())
    );

    r.set(4, BID, LIMIT, "8.00");
    r.set(4, BID, LIMIT, "2.00");
    r.print(4, LIMIT, "2.00", AggressorSide::Sell, "AMBIGUOUS-1");
    r.print(4, LIMIT, "3.00", AggressorSide::Sell, "AMBIGUOUS-2");
    r.close_ms(5);
    r.assert_order("BID", Some("7.00"), "0.00");
    assert_eq!(r.count("ambiguous_partitions"), 1);
    assert_eq!(
        r.count("quarantined_drop_quantity"),
        u128::from(Quantity::from("10.00").raw())
    );
}

#[rstest]
fn l2_queue_proportional_carry_applies_exact_whole_increments() {
    let mut r = Replay::new(P);
    r.snapshot(1, "0.01", "1.00");
    r.submit("BID", BID, LIMIT, "1.00", TimeInForce::Gtc);
    for (ms, expected) in [(2, "0.01"), (4, "0.01"), (6, "0.00")] {
        r.set(ms, BID, LIMIT, "0.03");
        r.set(ms, BID, LIMIT, "0.02");
        r.close_ms(ms + 1);
        r.assert_order("BID", Some(expected), "0.00");
    }
}

#[rstest]
fn l2_queue_uses_receive_order_for_delayed_open_group_prints() {
    let mut r = Replay::new(T);
    r.snapshot(1, "1.00", "10.00");
    r.close_ms(2);
    r.set(4, BID, "0.490", "3.00");
    r.submit("BID", BID, LIMIT, "1.00", TimeInForce::Gtc);
    r.print(3, LIMIT, "1.40", AggressorSide::Sell, "DELAYED-OPEN-GROUP");
    r.assert_order("BID", Some("0.00"), "0.40");
}
#[rstest]
#[case(false)]
#[case(true)]
fn audit_native_diagnostics(#[case] on: bool) {
    let mut r = Replay::with_policy(None, on);
    r.snapshot(1, "1.00", "1.00");
    r.submit("B", BID, LIMIT, "1.00", TimeInForce::Gtc);
    if on {
        assert_eq!(r.count("snapshot"), 1);
    }
    let mut i = binary_option();
    i.price_increment = Price::from("0.005");
    r.engine
        .update_instrument(InstrumentAny::BinaryOption(i))
        .unwrap();
    if on {
        assert_eq!(r.count("remove"), 1);
        assert!(r.engine.queue_state.as_ref().unwrap().intervals.is_empty());
    }
    r.snapshot(2, "1.00", "1.00");
    r.print(3, LIMIT, "1.00", AggressorSide::Sell, "N");
    r.assert_order("B", None, "1.00");
    assert_eq!(r.order("B").status(), OrderStatus::Filled);
    assert!(matches!(
        r.events.borrow().as_slice(),
        [OrderEventAny::Accepted(_), OrderEventAny::Filled(fill)]
            if fill.last_qty == Quantity::from("1.00") && fill.last_px == Price::from(LIMIT)
                && fill.liquidity_side == LiquiditySide::Maker
    ));
    if on {
        let state = r.engine.queue_state.as_ref().unwrap();
        assert!(state.intervals.is_empty());
        assert_eq!(r.count("maker_fill"), 0);
        let diag = r.engine.queue_diagnostics().unwrap();
        let [observed] = diag.unranked_maker_fills else {
            panic!("Expected one unranked Maker fill");
        };
        assert_eq!(observed.order_id, ClientOrderId::from("B"));
        assert_eq!(observed.side, BID);
        assert_eq!(observed.price, Price::from(LIMIT).raw());
        assert_eq!(observed.quantity, Quantity::from("1.00").raw());
        assert_eq!(observed.reason, "missing_queue_rank");
    }
}

#[test]
fn audit_native_retired_rank_partial_fill_then_cancel() {
    let mut r = Replay::with_policy(None, true);
    r.snapshot(1, "1.00", "1.00");
    r.submit("B", BID, LIMIT, "1.00", TimeInForce::Gtc);
    let mut instrument = binary_option();
    instrument.price_increment = Price::from("0.005");
    r.engine
        .update_instrument(InstrumentAny::BinaryOption(instrument))
        .unwrap();
    r.snapshot(2, "1.00", "1.00");
    r.print(3, LIMIT, "0.40", AggressorSide::Sell, "PARTIAL");
    r.assert_order("B", None, "0.40");
    r.cancel("B");
    assert_eq!(r.order("B").status(), OrderStatus::Canceled);
    assert_eq!(r.count("snapshot"), 1);
    assert_eq!(r.count("remove"), 1);
    assert_eq!(r.count("maker_fill"), 0);
    assert!(r.engine.queue_state.as_ref().unwrap().intervals.is_empty());
    let events = r.events.borrow();
    let [
        OrderEventAny::Accepted(_),
        OrderEventAny::Filled(fill),
        OrderEventAny::Canceled(_),
    ] = events.as_slice()
    else {
        panic!("Expected acceptance, partial fill, and cancellation");
    };
    assert_eq!(fill.liquidity_side, LiquiditySide::Maker);
    let diag = r.engine.queue_diagnostics().unwrap();
    let [observed] = diag.unranked_maker_fills else {
        panic!("Expected one unranked Maker fill");
    };
    assert_eq!(observed.order_id, fill.client_order_id);
    assert_eq!(observed.ts_init, fill.ts_init);
    assert_eq!(observed.quantity, Quantity::from("0.40").raw());
}

#[test]
fn audit_native_diagnostics_reset_and_cancel() {
    let mut r = Replay::with_policy(None, true);
    r.snapshot(1, "1.00", "1.00");
    r.submit("CANCEL", BID, LIMIT, "1.00", TimeInForce::Gtc);
    r.cancel("CANCEL");
    assert_eq!(r.order("CANCEL").status(), OrderStatus::Canceled);
    assert_eq!(r.count("remove"), 1);
    assert!(r.engine.queue_state.as_ref().unwrap().intervals.is_empty());

    r.submit("RESET", BID, LIMIT, "1.00", TimeInForce::Gtc);
    assert_eq!(r.count("snapshot"), 2);
    r.engine.reset();
    assert!(r.engine.queue_state.as_ref().unwrap().intervals.is_empty());
    assert!(r.engine.queue_ahead_total.is_empty());
    assert_eq!(r.count("snapshot"), 0);
    r.snapshot(2, "2.00", "1.00");
    r.submit("NEW", BID, LIMIT, "1.00", TimeInForce::Gtc);
    assert_eq!(r.count("snapshot"), 1);
    r.assert_order("NEW", Some("2.00"), "0.00");
}

#[rstest]
#[case(false, false)]
#[case(false, true)]
#[case(true, false)]
#[case(true, true)]
fn audit_snapshot_counter(
    #[case] ask_first: bool,
    #[case] missing: bool,
    #[values(BID, ASK)] affected: OrderSide,
) {
    let mut r = Replay::new(T);
    r.snapshot(1, "2.00", "2.00");
    r.submit("B", BID, LIMIT, "1.00", TimeInForce::Gtc);
    r.submit("S", ASK, "0.510", "1.00", TimeInForce::Gtc);
    let iid = r.engine.instrument.id();
    r.sequence += 1;
    let ts_init = r.receive();
    r.engine
        .process_order_book_delta(&OrderBookDelta::clear(
            iid,
            r.sequence,
            Replay::ts(2),
            ts_init,
        ))
        .unwrap();
    assert_eq!(r.count("ahead_above_display_observations"), 0);
    let mut rows = [(BID, LIMIT, "2.00"), (ASK, "0.510", "2.00")];
    let row = rows.iter_mut().find(|row| row.0 == affected).unwrap();
    row.2 = "1.00";
    if missing {
        row.1 = if affected == BID { "0.490" } else { "0.520" };
    }
    if ask_first {
        rows.reverse();
    }
    for (i, (side, price, size)) in rows.into_iter().enumerate() {
        let flags =
            RecordFlag::F_SNAPSHOT as u8 | if i == 1 { RecordFlag::F_LAST as u8 } else { 0 };
        let delta = r.delta(2, BookAction::Add, side, price, size, flags);
        r.engine.process_order_book_delta(&delta).unwrap();
        assert_eq!(r.count("ahead_above_display_observations"), i as u128);
    }
    r.close_ms(3);
    r.assert_order("B", Some("2.00"), "0.00");
    r.assert_order("S", Some("2.00"), "0.00");
    assert_eq!(r.count("cancellation_credit"), 0);
    assert_eq!(r.count("ahead_above_display_observations"), 1);
}

#[test]
fn audit_amend_marketable() {
    let mut r = Replay::new(T);
    r.engine.fee_model =
        FeeModelAny::MakerTaker(MakerTakerFeeModel::new(Decimal::ZERO, Decimal::new(1, 1))).into();
    r.snapshot(1, "2.00", "0.35");
    let mut order = OrderTestBuilder::new(OrderType::Limit)
        .instrument_id(r.engine.instrument.id())
        .client_order_id(ClientOrderId::from("B"))
        .side(BID)
        .price(Price::from(LIMIT))
        .quantity(Quantity::from("1.00"))
        .time_in_force(TimeInForce::Gtc)
        .post_only(false)
        .submit(true)
        .build();
    process_cached_order(&mut r.engine, &mut order, AccountId::from("SIM-001"));
    r.amend("B", None, Some("0.510"));
    r.assert_order("B", Some("0.00"), "0.35");
    r.assert_leaves("B", "1.00", "0.65");
    let snapshots = r.observations("snapshot");
    assert_eq!(snapshots.len(), 2);
    assert_eq!(snapshots[1].interval.price, Price::from("0.510").raw());
    assert_eq!(snapshots[1].quantity, Quantity::from("0.65").raw());
    assert_eq!(snapshots[1].ahead, Some(0));
    assert_eq!(r.count("remove"), 1);
    r.print(2, "0.510", "0.65", AggressorSide::Sell, "AFTER");
    r.assert_order("B", None, "1.00");
    let actual: Vec<_> = r
        .events
        .borrow()
        .iter()
        .filter_map(|e| {
            if let OrderEventAny::Filled(f) = e {
                Some((
                    f.liquidity_side,
                    f.last_qty,
                    f.commission.unwrap().as_decimal(),
                ))
            } else {
                None
            }
        })
        .collect();
    assert_eq!(
        actual,
        [
            (
                LiquiditySide::Taker,
                Quantity::from("0.35"),
                Decimal::new(1785, 5)
            ),
            (LiquiditySide::Maker, Quantity::from("0.65"), Decimal::ZERO)
        ]
    );
    let maker = r.observations("maker_fill");
    assert_eq!(maker.len(), 1);
    assert_eq!(maker[0].quantity, Quantity::from("0.65").raw());
    assert_eq!(
        maker[0].interval.id,
        r.observations("snapshot")[1].interval.id
    );
}

#[rstest]
#[case(false)]
#[case(true)]
fn audit_stale_at_confirmation(#[case] advance_book: bool) {
    let mut r = Replay::new(T);
    r.snapshot(1, "2.00", "1.00");
    r.print(2, LIMIT, "2.00", AggressorSide::Sell, "BEFORE");
    r.submit("B", BID, LIMIT, "1.00", TimeInForce::Gtc);
    r.delete(2, BID, LIMIT);
    r.assert_order("B", Some("0.00"), "0.00");
    let corrections = r.observations("stale_execution");
    assert_eq!(corrections.len(), 1);
    assert_eq!(corrections[0].quantity, Quantity::from("2.00").raw());
    assert_eq!(corrections[0].delay_ns, Some(0));
    if advance_book {
        r.set(3, ASK, "0.510", "2.00");
    }
    r.print(3, LIMIT, "0.40", AggressorSide::Sell, "AFTER");
    r.close_ms(4);
    r.assert_order("B", Some("0.00"), "0.40");
    assert_eq!(r.count("stale_execution"), 1);
    assert_eq!(r.count("matched_pair_count"), 1);
    assert_eq!(r.count("cancellation_credit"), 0);
}

#[rstest]
fn audit_stale_exact_across_continuous_replacement(
    #[values(T, P, F)] policy: L2QueuePolicy,
    #[values(false, true)] replacement_after_print: bool,
    #[values(1, 2)] snapshot_ms: u64,
) {
    let mut r = Replay::new(policy);
    r.snapshot(1, "2.00", "1.00");
    if !replacement_after_print {
        r.snapshot(snapshot_ms, "2.00", "1.00");
    }
    r.print(2, LIMIT, "2.00", AggressorSide::Sell, "BEFORE");
    if replacement_after_print {
        r.snapshot(snapshot_ms, "2.00", "1.00");
    }
    r.submit("B", BID, LIMIT, "1.00", TimeInForce::Gtc);
    r.assert_order("B", Some("2.00"), "0.00");
    r.delete(2, BID, LIMIT);
    r.assert_order("B", Some("0.00"), "0.00");
    let corrections = r.observations("stale_execution");
    assert_eq!(corrections.len(), 1);
    assert_eq!(corrections[0].quantity, Quantity::from("2.00").raw());
    assert_eq!(corrections[0].delay_ns, Some(0));
    r.print(3, LIMIT, "0.40", AggressorSide::Sell, "AFTER");
    r.assert_order("B", Some("0.00"), "0.40");
    assert!(matches!(
        r.events.borrow().as_slice(),
        [OrderEventAny::Accepted(_), OrderEventAny::Filled(fill)]
            if fill.liquidity_side == LiquiditySide::Maker
                && fill.last_qty == Quantity::from("0.40")
                && fill.last_px == Price::from(LIMIT)
    ));
    r.close_ms(4);
    assert_eq!(r.count("stale_execution"), 1);
    assert_eq!(r.count("matched_pair_count"), 1);
    assert_eq!(r.count("cancellation_credit"), 0);
}

#[test]
fn audit_stale_exact_cannot_cross_book_invalidation() {
    let mut r = Replay::new(F);
    r.snapshot(1, "2.00", "1.00");
    r.print(2, LIMIT, "2.00", AggressorSide::Sell, "BEFORE");
    let clear = r.delta(2, BookAction::Clear, BID, LIMIT, "0.00", 0);
    r.engine.process_order_book_delta(&clear).unwrap();
    r.snapshot(2, "2.00", "1.00");
    r.submit("B", BID, LIMIT, "1.00", TimeInForce::Gtc);
    r.delete(2, BID, LIMIT);
    r.assert_order("B", Some("2.00"), "0.00");
    r.print(3, LIMIT, "0.40", AggressorSide::Sell, "AFTER");
    r.close_ms(4);
    r.assert_order("B", Some("1.60"), "0.00");
    assert_eq!(r.count("matched_pair_count"), 1);
    assert_eq!(r.count("stale_execution"), 0);
    assert_eq!(r.count("cancellation_credit"), 0);
}

#[test]
fn audit_stale_confirmation_reset_and_unknown_side() {
    let mut r = Replay::new(P);
    r.snapshot(1, "2.00", "1.00");
    r.print(2, LIMIT, "2.00", AggressorSide::Sell, "BEFORE");
    r.submit("B", BID, LIMIT, "0.75", TimeInForce::Gtc);
    r.delete(2, BID, LIMIT);
    r.assert_order("B", Some("0.00"), "0.00");
    r.set(2, BID, LIMIT, "3.00");
    r.amend("B", Some("1.00"), None);
    r.close_ms(3);
    r.assert_order("B", Some("3.00"), "0.00");
    assert_eq!(r.count("stale_execution"), 1);
    assert_eq!(r.count("matched_pair_count"), 1);
    assert_eq!(r.count("censored_drop_count"), 0);

    let mut r = Replay::new(F);
    r.snapshot(1, "2.00", "1.00");
    r.print(2, LIMIT, "2.00", AggressorSide::NoAggressor, "UNKNOWN");
    r.submit("B", BID, LIMIT, "1.00", TimeInForce::Gtc);
    r.delete(2, BID, LIMIT);
    r.assert_order("B", Some("2.00"), "0.00");
    r.close_ms(3);
    r.assert_order("B", Some("2.00"), "0.00");
    assert_eq!(r.count("stale_execution"), 0);
    assert_eq!(r.count("cancellation_credit"), 0);
}

#[test]
fn audit_late_exact() {
    let mut r = Replay::new(T);
    r.snapshot(1, "5.00", "1.00");
    r.set(2, BID, LIMIT, "2.00");
    r.submit("B", BID, LIMIT, "1.00", TimeInForce::Gtc);
    r.set(2, BID, LIMIT, "5.00");
    r.print(2, LIMIT, "4.00", AggressorSide::Sell, "LATER-EXACT");
    r.set(2, BID, LIMIT, "1.00");
    r.close_ms(3);
    eprintln!(
        "late exact: {:?}",
        r.engine.queue_diagnostics().unwrap().counters
    );
    r.assert_order("B", Some("1.00"), "0.00");
}

#[test]
fn audit_mixed_residual() {
    let mut r = Replay::new(P);
    r.snapshot(1, "20.00", "10.00");
    r.submit("B", BID, LIMIT, "1.00", TimeInForce::Gtc);
    r.set(2, BID, LIMIT, "8.00");
    r.print(2, LIMIT, "8.00", AggressorSide::Sell, "PART");
    r.assert_order("B", Some("12.00"), "0.00");
    r.close_ms(3);
    r.assert_order("B", Some("9.60"), "0.00");
}

#[test]
fn audit_effective_leaves_and_reset() {
    let mut r = Replay::new(P);
    r.snapshot(1, "1.00", "10.00");
    r.submit("B", BID, LIMIT, "1.00", TimeInForce::Gtc);
    r.print(2, LIMIT, "1.40", AggressorSide::Sell, "P");
    r.set(2, BID, LIMIT, "3.00");
    r.amend("B", Some("0.80"), None);
    assert_eq!(r.order("B").leaves_qty(), Quantity::from("0.40"));
    r.set(3, BID, LIMIT, "1.00");
    r.amend("B", Some("0.90"), None);
    r.close_ms(4);
    r.assert_order("B", Some("1.00"), "0.40");
    r.assert_leaves("B", "0.90", "0.50");
    assert_eq!(r.count("censored_drop_count"), 1);
    assert_eq!(r.count("cancellation_credit"), 0);
    assert_eq!(
        r.engine
            .queue_diagnostics()
            .unwrap()
            .events
            .iter()
            .filter(|e| e.kind == "snapshot")
            .last()
            .unwrap()
            .quantity,
        Quantity::from("0.50").raw()
    );
    r.set(5, BID, LIMIT, "9.00");
    r.cancel("B");
    r.submit("B2", BID, LIMIT, "0.50", TimeInForce::Gtc);
    r.assert_order("B2", Some("9.00"), "0.00");
}

#[test]
fn audit_strict_budget() {
    let mut r = Replay::new(T);
    r.snapshot(1, "2.00", "1.00");
    r.submit("B", BID, LIMIT, "1.00", TimeInForce::Gtc);
    r.print(2, "0.490", "0.30", AggressorSide::Sell, "BLOCK");
    assert_eq!(
        r.engine
            .queue_diagnostics()
            .unwrap()
            .events
            .last()
            .unwrap()
            .quantity,
        Quantity::from("0.30").raw()
    );
    r.print(3, LIMIT, "2.00", AggressorSide::Sell, "EVEN");
    r.print(4, "0.490", "0.20", AggressorSide::Sell, "THROUGH");
    r.assert_order("B", Some("0.00"), "0.20");
    r.print(5, "0.490", "1.60", AggressorSide::Sell, "THROUGH2");
    r.assert_order("B", None, "1.00");
    let veto = r.observations("blocked_through")[0];
    assert_eq!(veto.interval.side, BID);
    assert_eq!(veto.trade_price, Some(Price::from("0.490").raw()));
    let maker = r.observations("maker_fill");
    assert_eq!(maker.len(), 2);
    for (event, quantity) in maker.iter().zip(["0.20", "0.80"]) {
        assert_eq!(event.interval.side, BID);
        assert_eq!(event.interval.price, Price::from(LIMIT).raw());
        assert_eq!(event.trade_price, Some(Price::from("0.490").raw()));
        assert_eq!(event.quantity, Quantity::from(quantity).raw());
    }
}

#[test]
fn audit_unknown_init() {
    let mut r = Replay::new(F);
    r.set(1, ASK, "0.510", "1.00");
    r.submit("B", BID, LIMIT, "1.00", TimeInForce::Gtc);
    assert_eq!(r.count("unknown_insertion_depth"), 1);
    r.snapshot(2, "1.00", "1.00");
    r.print(3, LIMIT, "4.00", AggressorSide::Sell, "SKIP");
    assert_eq!(r.order("B").filled_qty(), Quantity::from("0.00"));
    r.cancel("B");
    r.submit("B2", BID, LIMIT, "1.00", TimeInForce::Gtc);
    r.print(4, LIMIT, "2.00", AggressorSide::Sell, "OK");
    r.assert_order("B2", None, "1.00");
}

#[test]
fn audit_pre_drop_tie() {
    let mut r = Replay::new(F);
    r.snapshot(1, "6.00", "1.00");
    r.set(2, BID, LIMIT, "3.00");
    r.submit("B", BID, LIMIT, "1.00", TimeInForce::Gtc);
    r.delete(2, BID, LIMIT);
    r.print(2, LIMIT, "3.00", AggressorSide::Sell, "FIRST");
    r.assert_order("B", Some("3.00"), "0.00");
    r.print(2, LIMIT, "3.00", AggressorSide::Sell, "SECOND");
    r.assert_order("B", Some("0.00"), "0.00");
    r.close_ms(3);
    assert_eq!(r.count("matched_pair_count"), 2);
    assert_eq!(r.count("cancellation_credit"), 0);
}

#[test]
fn audit_equal_prints_across_insertion() {
    let mut r = Replay::new(T);
    r.snapshot(1, "4.00", "1.00");
    r.print(2, LIMIT, "2.00", AggressorSide::Sell, "FIRST");
    r.submit("B", BID, LIMIT, "1.00", TimeInForce::Gtc);
    r.print(2, LIMIT, "2.00", AggressorSide::Sell, "SECOND");
    r.assert_order("B", Some("2.00"), "0.00");
    r.set(2, BID, LIMIT, "2.00");
    r.assert_order("B", Some("0.00"), "0.00");
    r.delete(2, BID, LIMIT);
    r.assert_order("B", Some("0.00"), "0.00");
    r.print(3, LIMIT, "0.40", AggressorSide::Sell, "THIRD");
    r.close_ms(4);
    r.assert_order("B", Some("0.00"), "0.40");
    assert_eq!(r.count("matched_pair_count"), 2);
    assert_eq!(r.count("stale_execution"), 1);
    assert_eq!(r.count("cancellation_credit"), 0);
}

#[test]
fn audit_mixed_pre_drop() {
    let mut r = Replay::new(F);
    r.snapshot(1, "6.00", "1.00");
    r.set(2, BID, LIMIT, "3.00");
    r.submit("B", BID, LIMIT, "1.00", TimeInForce::Gtc);
    r.set(2, BID, LIMIT, "1.00");
    r.print(2, LIMIT, "5.00", AggressorSide::Sell, "COMBO");
    r.assert_order("B", Some("1.00"), "0.00");
    r.close_ms(3);
    r.assert_order("B", Some("1.00"), "0.00");
    assert_eq!(r.count("matched_pair_count"), 2);
    assert_eq!(r.count("cancellation_credit"), 0);
}

#[test]
fn audit_other_instrument_direct() {
    let mut r = Replay::new(T);
    r.snapshot(1, "1.00", "1.00");
    r.submit("B", BID, LIMIT, "1.00", TimeInForce::Gtc);
    let before = r.engine.queue_state.as_ref().unwrap().ordinal;
    let ts = r.receive();
    r.engine.process_trade_tick(&TradeTick::new(
        nautilus_model::identifiers::InstrumentId::from("DIFFERENT.POLYMARKET"),
        Price::from(LIMIT),
        Quantity::from("2.00"),
        AggressorSide::Sell,
        TradeId::from("FOREIGN"),
        Replay::ts(90),
        ts,
    ));
    r.assert_order("B", Some("1.00"), "0.00");
    assert_eq!(r.engine.queue_state.as_ref().unwrap().ordinal, before);
    assert_eq!(r.engine.get_core().last, None);
    assert_eq!(r.engine.queue_diagnostics().unwrap().pending_print_count, 0);
    r.print(2, LIMIT, "2.00", AggressorSide::Sell, "FOREIGN");
    r.assert_order("B", None, "1.00");
    assert_eq!(r.count("maker_fill"), 1);
    assert_eq!(r.count("duplicate_prints"), 0);
}

#[rstest]
#[case(T, "2.00", "0.00")]
#[case(P, "0.00", "2.00")]
fn audit_delete_versus_clear(
    #[case] policy: L2QueuePolicy,
    #[case] after_delete: &str,
    #[case] credit: &str,
) {
    let mut r = Replay::new(policy);
    r.snapshot(1, "2.00", "1.00");
    r.submit("B", BID, LIMIT, "1.00", TimeInForce::Gtc);
    r.snapshot(2, "2.00", "1.00");
    r.close_ms(3);
    r.assert_order("B", Some("2.00"), "0.00");
    assert_eq!(r.count("cancellation_credit"), 0);

    r.delete(4, BID, LIMIT);
    r.assert_order("B", Some("2.00"), "0.00");
    r.close_ms(5);
    r.assert_order("B", Some(after_delete), "0.00");
    assert_eq!(r.count("cancellation_credit"), 1);
    assert_eq!(
        r.observations("cancellation_credit")[0].quantity,
        Quantity::from(credit).raw()
    );
}

#[test]
fn audit_unknown_cross_snapshot() {
    let mut r = Replay::new(F);
    r.snapshot(1, "2.00", "1.00");
    r.submit("B", BID, LIMIT, "1.00", TimeInForce::Gtc);
    r.set(2, BID, LIMIT, "1.00");
    r.print(2, LIMIT, "1.00", AggressorSide::NoAggressor, "U");
    r.close_ms(3);
    r.assert_order("B", Some("2.00"), "0.00");
    let d = r.delta(
        1,
        BookAction::Update,
        BID,
        LIMIT,
        "0.50",
        RecordFlag::F_LAST as u8,
    );
    r.engine.process_order_book_delta(&d).unwrap();
    r.close_ms(4);
    r.assert_order("B", Some("2.00"), "0.00");
    assert_eq!(r.count("late_book_events"), 1);
}

fn split_losses(r: &mut Replay, aggressor: AggressorSide) {
    r.print(15, LIMIT, "2.00", aggressor, "PRE");
    r.submit("B", BID, LIMIT, "1.00", TimeInForce::Gtc);
    r.set(15, BID, LIMIT, "6.20");
    r.set(15, BID, LIMIT, "5.00");
    r.set(15, BID, LIMIT, "5.40");
    r.assert_order("B", Some("7.00"), "0.00");
    assert_eq!(r.count("stale_execution"), 0);
}

#[rstest]
fn audit_split_closes_with_continuous_snapshot(
    #[values(T, P, F)] policy: L2QueuePolicy,
    #[values(false, true)] book_closes: bool,
) {
    let mut r = Replay::new(policy);
    r.snapshot(14, "7.00", "1.00");
    split_losses(&mut r, AggressorSide::Sell);

    if !book_closes {
        r.snapshot(17, "5.40", "1.00");
    }
    r.assert_order("B", Some("7.00"), "0.00");
    r.print(16, "0.510", "0.10", AggressorSide::Buy, "ADVANCE");

    if book_closes {
        r.assert_order("B", Some("7.00"), "0.00");
        r.snapshot(17, "5.40", "1.00");
    }
    r.assert_order("B", Some("5.00"), "0.00");
    assert_eq!(r.count("matched_pair_count"), 2);
    assert_eq!(
        r.count("matched_print_quantity"),
        Quantity::from("2.00").raw() as u128
    );
    assert_eq!(
        r.count("matched_drop_quantity"),
        r.count("matched_print_quantity")
    );
    assert_eq!(r.count("unmatched_drop_quantity"), 0);
    assert_eq!(r.count("cancellation_credit"), 0);
    assert_eq!(r.count("stale_execution"), 2);

    r.print(18, LIMIT, "5.40", AggressorSide::Sell, "AFTER");
    r.assert_order("B", Some("0.00"), "0.40");
    assert!(matches!(
        r.events.borrow().as_slice(),
        [OrderEventAny::Accepted(_), OrderEventAny::Filled(fill)]
            if fill.liquidity_side == LiquiditySide::Maker
                && fill.last_qty == Quantity::from("0.40")
                && fill.last_px == Price::from(LIMIT)
    ));
}

#[rstest]
fn audit_confirmed_split_clears_before_the_next_sale(
    #[values(T, P, F)] policy: L2QueuePolicy,
    #[values(false, true)] earlier_snapshot_receipt: bool,
    #[values(false, true)] split: bool,
    #[values(false, true)] unrelated_update: bool,
) {
    let mut r = Replay::new(policy);
    if earlier_snapshot_receipt {
        r.snapshot(14, "8.00", "1.00");
    }
    r.print(15, LIMIT, "2.00", AggressorSide::Sell, "PRE");
    if !earlier_snapshot_receipt {
        r.snapshot(14, "8.00", "1.00");
    }
    r.submit("B", BID, LIMIT, "1.00", TimeInForce::Gtc);
    r.set(16, BID, LIMIT, "7.00");
    if split {
        r.set(15, BID, LIMIT, "6.20");
    }
    r.set(15, BID, LIMIT, "5.00");
    r.set(16, BID, LIMIT, "5.40");
    r.assert_order("B", Some(if split { "8.00" } else { "6.00" }), "0.00");

    r.print(16, LIMIT, "1.00", AggressorSide::Sell, "EXACT");
    r.assert_order("B", Some("5.00"), "0.00");
    if unrelated_update {
        r.set(17, ASK, "0.900", "1.00");
    }
    r.print(17, LIMIT, "5.40", AggressorSide::Sell, "FRESH");
    r.delete(17, BID, LIMIT);
    r.close_ms(18);
    r.assert_order("B", Some("0.00"), "0.40");
    assert_eq!(r.count("stale_execution"), if split { 2 } else { 1 });
    assert_eq!(r.count("cancellation_credit"), 0);
    assert!(matches!(
        r.events.borrow().as_slice(),
        [OrderEventAny::Accepted(_), OrderEventAny::Filled(fill)]
            if fill.liquidity_side == LiquiditySide::Maker
                && fill.last_qty == Quantity::from("0.40")
                && fill.last_px == Price::from(LIMIT)
    ));
}

#[rstest]
#[case(T, "6.00")]
#[case(P, "4.50")]
#[case(F, "4.00")]
fn audit_confirmed_execution_leaves_residuals_in_receipt_order(
    #[case] policy: L2QueuePolicy,
    #[case] ahead: &str,
    #[values(false, true)] unrelated_update: bool,
    #[values("ordinary", "book_first", "trade_first", "interrupted")] closure: &str,
) {
    let mut r = Replay::new(policy);
    r.snapshot(14, "8.00", "1.00");
    r.print(15, LIMIT, "2.00", AggressorSide::Sell, "PRE");
    r.submit("B", BID, LIMIT, "1.00", TimeInForce::Gtc);
    r.set(16, BID, LIMIT, "7.00");
    r.set(15, BID, LIMIT, "4.00");

    match closure {
        "ordinary" => {
            r.set(16, BID, LIMIT, "5.40");
            r.print(16, "0.510", "0.10", AggressorSide::Buy, "ADVANCE");
        }
        "book_first" => {
            r.snapshot(16, "5.40", "1.00");
            r.print(16, "0.510", "0.10", AggressorSide::Buy, "ADVANCE");
        }
        "trade_first" => {
            r.print(16, "0.510", "0.10", AggressorSide::Buy, "ADVANCE");
            r.snapshot(16, "5.40", "1.00");
        }
        "interrupted" => {
            let clear = r.delta(
                16,
                BookAction::Clear,
                BID,
                LIMIT,
                "0.00",
                RecordFlag::F_SNAPSHOT as u8,
            );
            r.engine.process_order_book_delta(&clear).unwrap();
            r.print(17, LIMIT, "6.40", AggressorSide::Sell, "DURING");
            r.assert_order("B", Some("8.00"), "0.00");
            let bid = r.delta(
                16,
                BookAction::Add,
                BID,
                LIMIT,
                "5.40",
                RecordFlag::F_SNAPSHOT as u8,
            );
            let ask = r.delta(
                16,
                BookAction::Add,
                ASK,
                "0.510",
                "1.00",
                RecordFlag::F_SNAPSHOT as u8 | RecordFlag::F_LAST as u8,
            );
            let id = r.engine.instrument.id();
            r.engine
                .process_order_book_deltas(&OrderBookDeltas::new(id, vec![bid, ask]))
                .unwrap();
            assert_eq!(r.count("incomplete_depth_veto_prints"), 1);
        }
        _ => unreachable!(),
    }
    r.assert_order("B", Some("6.00"), "0.00");
    assert_eq!(r.count("stale_execution"), 1);
    assert_eq!(r.count("cancellation_credit"), 0);

    if unrelated_update {
        r.set(17, ASK, "0.900", "1.00");
    }
    r.close_ms(17);
    r.assert_order("B", Some(ahead), "0.00");
    let residuals = r.observations("cancellation_credit");
    assert_eq!(residuals.len(), 2);
    assert_eq!(residuals[0].displayed, Some(Quantity::from("8.00").raw()));
    assert_eq!(residuals[1].displayed, Some(Quantity::from("7.00").raw()));
    assert_eq!(r.count("stale_execution"), 1);
}

#[rstest]
#[case(false, false, false)]
#[case(true, false, false)]
#[case(false, true, false)]
#[case(false, false, true)]
fn audit_split_during_incomplete_replacement(
    #[case] reset_priority: bool,
    #[case] bare_clear: bool,
    #[case] top_only: bool,
) {
    let mut r = Replay::new(F);
    r.snapshot(14, "7.00", "1.00");
    split_losses(&mut r, AggressorSide::Sell);
    r.print(16, "0.510", "0.10", AggressorSide::Buy, "ADVANCE");

    let clear = r.delta(
        17,
        BookAction::Clear,
        BID,
        LIMIT,
        "0.00",
        RecordFlag::F_SNAPSHOT as u8,
    );
    r.engine.process_order_book_delta(&clear).unwrap();
    r.assert_order("B", Some("7.00"), "0.00");

    if bare_clear {
        let clear = r.delta(17, BookAction::Clear, BID, LIMIT, "0.00", 0);
        r.engine.process_order_book_delta(&clear).unwrap();
        r.snapshot(17, "5.40", "1.00");
    } else {
        let bid = r.delta(
            17,
            BookAction::Add,
            BID,
            LIMIT,
            "5.40",
            RecordFlag::F_SNAPSHOT as u8,
        );
        r.engine.process_order_book_delta(&bid).unwrap();

        if reset_priority {
            r.amend("B", Some("1.20"), None);
        }

        r.print(15, LIMIT, "0.10", AggressorSide::Sell, "LATE");
        r.print(18, LIMIT, "5.40", AggressorSide::Sell, "DURING");
        r.assert_order(
            "B",
            Some(if reset_priority { "5.40" } else { "7.00" }),
            "0.00",
        );
        assert_eq!(r.count("late_prints"), 1);
        assert_eq!(r.count("incomplete_depth_veto_prints"), 1);

        let mut flags = RecordFlag::F_SNAPSHOT as u8 | RecordFlag::F_LAST as u8;
        if top_only {
            flags |= RecordFlag::F_TOB as u8;
        }
        let ask = r.delta(17, BookAction::Add, ASK, "0.510", "1.00", flags);
        r.engine.process_order_book_delta(&ask).unwrap();

        if top_only {
            r.snapshot(18, "5.40", "1.00");
        }
    }

    assert_eq!(r.count("matched_pair_count"), 2);
    if reset_priority || bare_clear || top_only {
        r.assert_order(
            "B",
            Some(if reset_priority { "5.40" } else { "7.00" }),
            "0.00",
        );
        assert_eq!(r.count("stale_execution"), 0);
    } else {
        r.assert_order("B", Some("5.00"), "0.00");
        r.print(19, LIMIT, "5.40", AggressorSide::Sell, "FRESH");
        r.assert_order("B", Some("0.00"), "0.40");
    }
}

#[rstest]
fn audit_rejected_rebuild_row_cannot_create_known_empty_depth(
    #[values(T, P, F)] policy: L2QueuePolicy,
) {
    let mut r = Replay::new(policy);
    r.snapshot(1, "7.00", "1.00");
    let snapshot = RecordFlag::F_SNAPSHOT as u8;
    let clear = r.delta(2, BookAction::Clear, BID, LIMIT, "0.00", snapshot);
    let bid = r.delta(2, BookAction::Add, BID, "0.505", "0.20", snapshot);
    let mut invalid = r.delta(2, BookAction::Add, BID, LIMIT, "7.00", snapshot);
    invalid.order.side = None;
    invalid.order.order_id = 0;
    let iid = r.engine.instrument.id();
    assert!(
        r.engine
            .process_order_book_deltas(&OrderBookDeltas::new(iid, vec![clear, bid, invalid]))
            .is_err()
    );
    let ask = r.delta(
        2,
        BookAction::Add,
        ASK,
        "0.510",
        "1.00",
        snapshot | RecordFlag::F_LAST as u8,
    );
    r.engine.process_order_book_delta(&ask).unwrap();
    r.submit("B", BID, LIMIT, "1.00", TimeInForce::Gtc);
    assert_eq!(r.observations("snapshot")[0].ahead, None);
    r.snapshot(3, "7.00", "1.00");
    r.print(4, LIMIT, "0.40", AggressorSide::Sell, "FRESH");
    r.assert_order("B", Some("0.00"), "0.00");
    assert_eq!(r.count("incomplete_depth_veto_prints"), 1);
}

#[rstest]
fn rejected_replacement_row_stays_invalid_until_new_clear(
    #[values(T, P, F)] policy: L2QueuePolicy,
    #[values("price", "size", "side")] cause: &str,
    #[values(false, true)] batch: bool,
    #[values(false, true)] restart: bool,
) {
    let mut r = Replay::new(policy);
    r.snapshot(1, "7.00", "1.00");
    let snapshot = RecordFlag::F_SNAPSHOT as u8;
    let last = RecordFlag::F_LAST as u8;
    let iid = r.engine.instrument.id();
    let clear = r.delta(2, BookAction::Clear, BID, LIMIT, "0.00", snapshot);
    r.engine.process_order_book_delta(&clear).unwrap();
    r.set(2, ASK, "0.900", "1.00");
    let mut row = r.delta(2, BookAction::Add, BID, LIMIT, "7.00", snapshot);
    match cause {
        "price" => row.order.price = Price::from("0.5000"),
        "size" => row.order.size = Quantity::from("7.000"),
        "side" => {
            row.order.side = None;
            row.order.order_id = 0;
        }
        _ => unreachable!(),
    }
    // The rejection is proven even though the next accepted sequence is contiguous.
    r.sequence -= 1;
    let rejected = if batch {
        r.engine
            .process_order_book_deltas(&OrderBookDeltas::new(iid, vec![row]))
    } else {
        r.engine.process_order_book_delta(&row)
    };
    assert!(rejected.is_err());

    if restart {
        let clear = r.delta(3, BookAction::Clear, BID, LIMIT, "0.00", snapshot);
        r.engine.process_order_book_delta(&clear).unwrap();
    }
    let ask = r.delta(3, BookAction::Add, ASK, "0.510", "1.00", snapshot | last);
    r.engine.process_order_book_delta(&ask).unwrap();
    r.submit("B", BID, LIMIT, "1.00", TimeInForce::Gtc);
    assert_eq!(r.observations("snapshot")[0].ahead, restart.then_some(0));
    r.snapshot(4, "7.00", "1.00");
    r.print(5, LIMIT, "0.40", AggressorSide::Sell, "FRESH");
    let expected = if restart { "0.40" } else { "0.00" };
    r.assert_order("B", Some("0.00"), expected);
}

#[rstest]
fn rejected_loss_can_reserve_delayed_execution_without_reducing_ahead(
    #[values(T, P, F)] policy: L2QueuePolicy,
    #[values(BID, ASK)] side: OrderSide,
    #[values(false, true)] batch: bool,
    #[values(false, true)] split: bool,
) {
    let mut r = Replay::new(policy);
    let (limit, rejected_price, aggressor, restored_bid, restored_ask) = if side == BID {
        (LIMIT, "0.5000", AggressorSide::Sell, "5.00", "7.00")
    } else {
        ("0.510", "0.5100", AggressorSide::Buy, "7.00", "5.00")
    };
    r.snapshot(1, "7.00", "7.00");
    let last = RecordFlag::F_LAST as u8;
    let mut delta = r.delta(2, BookAction::Update, side, limit, "5.00", last);
    delta.order.price = Price::from(rejected_price);
    let rejected = if batch {
        let iid = r.engine.instrument.id();
        r.engine
            .process_order_book_deltas(&OrderBookDeltas::new(iid, vec![delta]))
    } else {
        r.engine.process_order_book_delta(&delta)
    };
    assert!(rejected.is_err());
    r.snapshot(3, restored_bid, restored_ask);
    r.submit("B", side, limit, "1.00", TimeInForce::Gtc);
    if split {
        r.print(2, limit, "0.80", aggressor, "FIRST");
        r.print(2, limit, "1.20", aggressor, "SECOND");
    } else {
        r.print(2, limit, "2.00", aggressor, "EXACT");
    }
    r.assert_order("B", Some("5.00"), "0.00");
    assert_eq!(r.observations("trade_depletion").len(), 0);
    assert_eq!(
        r.count("pre_insertion_volume_withheld"),
        Quantity::from("2.00").raw() as u128
    );
    assert_eq!(r.count("cancellation_credit"), 0);
    assert_eq!(r.count("stale_execution"), 0);
    r.print(4, limit, "5.40", aggressor, "FRESH");
    r.assert_order("B", Some("0.00"), "0.40");
}

#[rstest]
#[case(14, AggressorSide::NoAggressor, false, 0)]
#[case(14, AggressorSide::Sell, true, 0)]
#[case(16, AggressorSide::Sell, false, 2)]
fn audit_split_withholds_unproven_stale_volume(
    #[case] snapshot_ms: u64,
    #[case] aggressor: AggressorSide,
    #[case] ambiguous: bool,
    #[case] pairs: u128,
) {
    let mut r = Replay::new(F);
    r.snapshot(10, "7.00", "1.00");
    r.print(15, LIMIT, "2.00", aggressor, "PRE");
    if ambiguous {
        r.print(15, LIMIT, "0.50", AggressorSide::Sell, "AMBIGUOUS");
    }
    r.snapshot(snapshot_ms, "7.00", "1.00");
    r.submit("B", BID, LIMIT, "1.00", TimeInForce::Gtc);
    r.set(15, BID, LIMIT, "6.20");
    r.set(15, BID, LIMIT, "5.00");
    r.close_ms(17);
    r.assert_order("B", Some("7.00"), "0.00");
    assert_eq!(r.count("matched_pair_count"), pairs);
    assert_eq!(r.count("ambiguous_partitions"), u128::from(ambiguous));
    assert_eq!(r.count("stale_execution"), 0);
    assert_eq!(r.count("cancellation_credit"), 0);
}

#[rstest]
fn audit_split_spends_pre_insertion_decreases(#[values(T, P, F)] policy: L2QueuePolicy) {
    let mut r = Replay::new(policy);
    r.snapshot(14, "7.00", "1.00");
    r.set(15, BID, LIMIT, "6.20");
    r.set(15, BID, LIMIT, "5.00");
    r.snapshot(15, "5.00", "1.00");
    r.submit("B", BID, LIMIT, "1.00", TimeInForce::Gtc);
    r.print(15, LIMIT, "2.00", AggressorSide::Sell, "DELAYED");
    r.close_ms(16);
    r.assert_order("B", Some("5.00"), "0.00");
    assert_eq!(r.count("matched_pair_count"), 2);
    assert_eq!(
        r.count("pre_insertion_volume_withheld"),
        Quantity::from("2.00").raw() as u128
    );
    assert_eq!(r.count("stale_execution"), 0);
    assert_eq!(r.count("cancellation_credit"), 0);
    r.print(17, LIMIT, "5.40", AggressorSide::Sell, "FRESH");
    r.assert_order("B", Some("0.00"), "0.40");
}

#[rstest]
#[case("0.510", "0.510", "0.35", "0.65", "0.00")]
#[case(LIMIT, "0.490", "0.00", "1.00", "2.00")]
fn audit_conditional_ranks_only_activated_leaves(
    #[case] price: &str,
    #[case] activation_print: &str,
    #[case] taken: &str,
    #[case] leaves: &str,
    #[case] ahead: &str,
) {
    let mut r = Replay::new(P);
    r.snapshot(1, "2.00", "0.35");
    let mut order = OrderTestBuilder::new(OrderType::LimitIfTouched)
        .instrument_id(r.engine.instrument.id())
        .client_order_id(ClientOrderId::from("B"))
        .side(BID)
        .price(Price::from(price))
        .trigger_price(Price::from(activation_print))
        .trigger_type(TriggerType::LastPrice)
        .quantity(Quantity::from("0.50"))
        .time_in_force(TimeInForce::Gtc)
        .submit(true)
        .build();
    process_cached_order(&mut r.engine, &mut order, AccountId::from("SIM-001"));
    r.amend("B", Some("1.00"), None);
    r.assert_order("B", None, "0.00");
    assert_eq!(r.count("snapshot"), 0);

    r.print(2, activation_print, "1.00", AggressorSide::Buy, "TRIGGER");
    r.assert_order("B", Some(ahead), taken);
    assert_eq!(r.count("maker_fill"), 0);
    let snapshots = r.observations("snapshot");
    assert_eq!(snapshots.len(), 1);
    assert_eq!(snapshots[0].quantity, Quantity::from(leaves).raw());
    let qty = if taken == "0.35" { "0.65" } else { "3.00" };
    r.print(3, price, qty, AggressorSide::Sell, "AFTER");
    r.assert_order("B", None, "1.00");

    let fills: Vec<_> = r
        .events
        .borrow()
        .iter()
        .filter_map(|event| {
            if let OrderEventAny::Filled(fill) = event {
                Some((fill.liquidity_side, fill.last_qty))
            } else {
                None
            }
        })
        .collect();

    if taken == "0.35" {
        assert_eq!(
            fills,
            [
                (LiquiditySide::Taker, Quantity::from(taken)),
                (LiquiditySide::Maker, Quantity::from(leaves))
            ]
        );
    } else {
        assert_eq!(fills, [(LiquiditySide::Maker, Quantity::from(leaves))]);
    }
    assert_eq!(r.count("maker_fill"), 1);
}

#[rstest]
fn audit_conditional_take_does_not_spend_passive_print_budget(
    #[values(T, P, F)] policy: L2QueuePolicy,
    #[values(false, true)] consume_book: bool,
) {
    let mut r = Replay::new(policy);
    r.engine.config.liquidity_consumption = consume_book;
    r.snapshot(1, "2.00", "1.00");
    r.set(2, ASK, "0.520", "1.00");
    r.submit("S", ASK, "0.510", "1.00", TimeInForce::Gtc);
    let mut order = OrderTestBuilder::new(OrderType::LimitIfTouched)
        .instrument_id(r.engine.instrument.id())
        .client_order_id(ClientOrderId::from("B"))
        .side(BID)
        .price(Price::from("0.520"))
        .trigger_price(Price::from("0.510"))
        .trigger_type(TriggerType::LastPrice)
        .quantity(Quantity::from("1.00"))
        .time_in_force(TimeInForce::Gtc)
        .submit(true)
        .build();
    process_cached_order(&mut r.engine, &mut order, AccountId::from("SIM-001"));
    r.assert_order("B", None, "0.00");

    r.print(3, "0.510", "1.40", AggressorSide::Buy, "TRIGGER");
    r.assert_order("B", None, "1.00");
    r.assert_order("S", Some("0.00"), "0.40");
    let fills: Vec<_> = r
        .events
        .borrow()
        .iter()
        .filter_map(|event| {
            if let OrderEventAny::Filled(fill) = event {
                Some((fill.liquidity_side, fill.last_px, fill.last_qty))
            } else {
                None
            }
        })
        .collect();
    assert_eq!(
        fills,
        [
            (
                LiquiditySide::Taker,
                Price::from(if consume_book { "0.520" } else { "0.510" }),
                Quantity::from("1.00")
            ),
            (
                LiquiditySide::Maker,
                Price::from("0.510"),
                Quantity::from("0.40")
            ),
        ]
    );
    assert_eq!(r.count("snapshot"), 1);
}

#[rstest]
fn audit_snapshot_matches_only_the_completed_book() {
    let mut r = Replay::new(P);
    r.snapshot(1, "2.00", "1.00");
    let mut order = OrderTestBuilder::new(OrderType::LimitIfTouched)
        .instrument_id(r.engine.instrument.id())
        .client_order_id(ClientOrderId::from("B"))
        .side(BID)
        .price(Price::from(LIMIT))
        .trigger_price(Price::from("0.490"))
        .trigger_type(TriggerType::BidAsk)
        .quantity(Quantity::from("1.00"))
        .time_in_force(TimeInForce::Gtc)
        .submit(true)
        .build();
    process_cached_order(&mut r.engine, &mut order, AccountId::from("SIM-001"));

    let snapshot = RecordFlag::F_SNAPSHOT as u8;
    let clear = r.delta(2, BookAction::Clear, BID, LIMIT, "0.00", snapshot);
    let bid = r.delta(2, BookAction::Add, BID, LIMIT, "2.00", snapshot);
    let cross = r.delta(2, BookAction::Add, ASK, "0.490", "1.00", snapshot);
    let uncross = r.delta(2, BookAction::Delete, ASK, "0.490", "0.00", snapshot);
    let ask = r.delta(
        2,
        BookAction::Add,
        ASK,
        "0.510",
        "1.00",
        snapshot | RecordFlag::F_LAST as u8,
    );
    r.engine
        .process_order_book_deltas(&OrderBookDeltas::new(
            r.engine.instrument.id(),
            vec![clear, bid, cross, uncross, ask],
        ))
        .unwrap();

    assert_eq!(r.order("B").is_triggered(), Some(false));
    r.assert_order("B", None, "0.00");
    r.set(3, ASK, "0.490", "1.00");
    assert_eq!(r.order("B").is_triggered(), Some(true));
    r.assert_order("B", None, "1.00");
}

#[rstest]
fn rejected_batch_keeps_each_stated_loss_protected(
    #[values(T, P, F)] policy: L2QueuePolicy,
    #[values(BID, ASK)] side: OrderSide,
    #[values(
        "own",
        "bad_first",
        "bad_last",
        "missing_side_first",
        "missing_side_last",
        "valid",
        "separate"
    )]
    shape: &str,
    #[values(false, true)] split: bool,
    #[values(false, true)] observed: bool,
) {
    let mut r = Replay::with_policy(Some(policy), observed);
    let (limit, other, hit, bid, ask) = if side == BID {
        (LIMIT, "0.510", AggressorSide::Sell, "5.00", "7.00")
    } else {
        ("0.510", LIMIT, AggressorSide::Buy, "7.00", "5.00")
    };
    r.snapshot(1, "7.00", "7.00");
    let opposite = if side == BID { ASK } else { BID };
    let mut loss = r.delta(2, BookAction::Update, side, limit, "5.00", 0);
    let mut bad = r.delta(2, BookAction::Update, opposite, other, "8.00", 128);

    if shape == "own" {
        loss.order.size = Quantity::from("5.000");
    }

    if matches!(shape, "bad_first" | "bad_last" | "separate") {
        bad.order.size = Quantity::from("8.000");
    }

    if matches!(shape, "missing_side_first" | "missing_side_last") {
        bad.action = BookAction::Add;
        bad.order.side = None;
        bad.order.order_id = 0;
    }
    let bad_first = matches!(shape, "bad_first" | "missing_side_first");
    if bad_first {
        std::mem::swap(&mut loss.sequence, &mut bad.sequence);
        std::mem::swap(&mut loss.ts_init, &mut bad.ts_init);
        std::mem::swap(&mut loss.flags, &mut bad.flags);
    }
    let id = r.engine.instrument.id();
    if shape == "separate" {
        r.engine.process_order_book_delta(&loss).unwrap();
        assert!(r.engine.process_order_book_delta(&bad).is_err());
    } else {
        let rows = if bad_first {
            vec![bad, loss]
        } else {
            vec![loss, bad]
        };
        let result = r
            .engine
            .process_order_book_deltas(&OrderBookDeltas::new(id, rows));
        assert_eq!(result.is_ok(), shape == "valid");
    }
    r.snapshot(3, bid, ask);
    r.submit("REST", side, limit, "1.00", TimeInForce::Gtc);
    r.assert_order("REST", Some("5.00"), "0.00");
    if split {
        r.print(2, limit, "0.80", hit, "OLD1");
        r.print(2, limit, "1.20", hit, "OLD2");
    } else {
        r.print(2, limit, "2.00", hit, "OLD");
    }
    r.assert_order("REST", Some("5.00"), "0.00");
    assert_eq!(
        r.count("pre_insertion_volume_withheld"),
        2 * 10_u128.pow(u32::from(FIXED_PRECISION)),
    );
    r.set(4, side, limit, "5.40");
    r.print(4, limit, "3.40", hit, "FRESH");
    r.assert_order("REST", Some("1.60"), "0.00");
    r.close_ms(5);
    r.assert_order("REST", Some("1.60"), "0.00");
    assert!(r.observations("stale_execution").is_empty());
    assert!(r.observations("cancellation_credit").is_empty());
}

#[rstest]
fn independent_exact_print_survives_a_rejected_siblings_reservation(
    #[values(T, P, F)] policy: L2QueuePolicy,
    #[values(BID, ASK)] side: OrderSide,
    #[values(false, true)] invalid_first: bool,
    #[values(false, true)] old_first: bool,
    #[values(false, true)] split: bool,
) {
    let mut r = Replay::new(policy);
    r.snapshot(1, "2.00", "2.00");
    let (limit, other, opposite, hit) = if side == BID {
        (LIMIT, "0.510", ASK, AggressorSide::Sell)
    } else {
        ("0.510", LIMIT, BID, AggressorSide::Buy)
    };
    let loss = r.delta(2, BookAction::Delete, side, limit, "0.00", 0);
    let bad = r.delta(2, BookAction::Update, opposite, other, "8.000", 0);
    let rows = if invalid_first {
        let mut first = bad;
        let mut second = loss;
        std::mem::swap(&mut first.sequence, &mut second.sequence);
        std::mem::swap(&mut first.ts_init, &mut second.ts_init);
        vec![first, second]
    } else {
        vec![loss, bad]
    };
    let iid = r.engine.instrument.id();
    assert!(
        r.engine
            .process_order_book_deltas(&OrderBookDeltas::new(iid, rows))
            .is_err(),
    );
    let snapshot = RecordFlag::F_SNAPSHOT as u8;
    let clear = r.delta(2, BookAction::Clear, side, limit, "0.00", snapshot);
    let surviving = r.delta(
        2,
        BookAction::Add,
        opposite,
        other,
        "2.00",
        snapshot | RecordFlag::F_LAST as u8,
    );
    r.engine
        .process_order_book_deltas(&OrderBookDeltas::new(iid, vec![clear, surviving]))
        .unwrap();
    r.submit("REST", side, limit, "1.00", TimeInForce::Gtc);
    r.assert_order("REST", Some("0.00"), "0.00");
    let old_sale = |r: &mut Replay| {
        if split {
            r.print(2, limit, "0.80", hit, "OLD-FIRST-PART");
            r.print(2, limit, "1.20", hit, "OLD-SECOND-PART");
        } else {
            r.print(2, limit, "2.00", hit, "OLD");
        }
    };

    if old_first {
        old_sale(&mut r);
        r.assert_order("REST", Some("0.00"), "0.00");
    }
    r.set(2, side, limit, "0.40");
    r.delete(2, side, limit);
    r.print(2, limit, "0.40", hit, "NEW");
    r.assert_order("REST", Some("0.00"), "0.40");

    if !old_first {
        old_sale(&mut r);
    }
    r.close_ms(3);
    r.assert_order("REST", Some("0.00"), "0.40");
    assert_eq!(
        r.count("pre_insertion_volume_withheld"),
        2 * 10_u128.pow(u32::from(FIXED_PRECISION)),
    );
    assert!(r.observations("cancellation_credit").is_empty());
    assert!(r.observations("stale_execution").is_empty());
}

#[rstest]
fn pending_cancel_activation_is_scoped_to_the_selected_venue(
    #[values(None, Some(T), Some(P), Some(F))] policy: Option<L2QueuePolicy>,
    #[values(OrderType::StopLimit, OrderType::LimitIfTouched)] order_type: OrderType,
    #[values(BID, ASK)] side: OrderSide,
    #[values(false, true)] pending: bool,
) {
    let mut r = Replay::with_policy(policy, true);
    r.snapshot(1, "2.00", "2.00");
    let (opposite, start, trigger, limit) = match (order_type, side) {
        (OrderType::StopLimit, BID) => (ASK, "0.510", "0.520", "0.500"),
        (OrderType::StopLimit, ASK) => (BID, LIMIT, "0.490", "0.510"),
        (OrderType::LimitIfTouched, BID) => (ASK, "0.510", "0.505", "0.505"),
        (OrderType::LimitIfTouched, ASK) => (BID, LIMIT, "0.505", "0.505"),
        _ => unreachable!(),
    };
    let mut order = OrderTestBuilder::new(order_type)
        .instrument_id(r.engine.instrument.id())
        .client_order_id(ClientOrderId::from("REST"))
        .side(side)
        .price(Price::from(limit))
        .trigger_price(Price::from(trigger))
        .trigger_type(if order_type == OrderType::StopLimit {
            TriggerType::BidAsk
        } else {
            TriggerType::LastPrice
        })
        .quantity(Quantity::from("1.00"))
        .time_in_force(TimeInForce::Gtc)
        .submit(true)
        .build();
    let id = order.client_order_id();
    process_cached_order(&mut r.engine, &mut order, AccountId::from("SIM-001"));
    let cancel_id = UUID4::new();

    if pending {
        let event = OrderEventAny::PendingCancel(OrderPendingCancel {
            causation_id: Some(cancel_id),
            ..OrderPendingCancelSpec::builder()
                .instrument_id(order.instrument_id())
                .client_order_id(id)
                .build()
        });
        r.engine.cache.borrow_mut().update_order(&event).unwrap();
        let unmarked = OrderEventAny::Triggered(
            OrderTriggeredSpec::builder()
                .instrument_id(order.instrument_id())
                .client_order_id(id)
                .build(),
        );
        let count = r.order("REST").events().len();
        assert!(matches!(
            r.engine
                .cache
                .borrow_mut()
                .update_order(&unmarked)
                .unwrap_err()
                .downcast_ref(),
            Some(OrderError::InvalidStateTransition)
        ));
        assert_eq!(r.order("REST").events().len(), count);
    }

    // The fixture's handler checks selected pre-application. The unset
    // pending-cancel case instead dispatches a stock rejected event.
    if pending && policy.is_none() {
        let cache = r.engine.cache.clone();
        let events = r.events.clone();
        r.engine.set_event_handler(Rc::new(move |event| {
            assert!(matches!(event, OrderEventAny::Triggered(_)));
            assert!(cache.borrow_mut().update_order(&event).is_err());
            events.borrow_mut().push(event);
        }));
    }

    if order_type == OrderType::StopLimit {
        r.delete(2, opposite, start);
        r.set(2, opposite, trigger, "2.00");
    } else {
        let aggressor = if side == BID {
            AggressorSide::Buy
        } else {
            AggressorSide::Sell
        };
        r.print(2, trigger, "1.00", aggressor, "TRIGGER");
    }
    let triggered = !pending || policy.is_some();
    assert_eq!(r.order("REST").is_triggered(), Some(triggered));
    assert_eq!(r.order("REST").has_pending_cancel_command(), pending);
    let event = r
        .events
        .borrow()
        .iter()
        .find(|event| matches!(event, OrderEventAny::Triggered(_)))
        .unwrap()
        .clone();
    let count = r.order("REST").events().len();
    assert!(r.engine.cache.borrow_mut().update_order(&event).is_err());
    assert_eq!(r.order("REST").events().len(), count);

    if triggered {
        r.set(3, BID, "0.450", "2.00");
        assert_eq!(
            r.order("REST")
                .events()
                .iter()
                .filter(|event| matches!(event, OrderEventAny::Triggered(_)))
                .count(),
            1
        );
        assert_eq!(
            r.events
                .borrow()
                .iter()
                .filter(|event| matches!(event, OrderEventAny::Triggered(_)))
                .count(),
            1
        );
    }

    if pending {
        let deny = OrderEventAny::CancelDenied(
            OrderCancelDeniedSpec::builder()
                .instrument_id(order.instrument_id())
                .client_order_id(id)
                .causation_id(cancel_id)
                .build(),
        );
        r.engine.cache.borrow_mut().update_order(&deny).unwrap();
    }
    let order = r.order("REST");
    let expected = if triggered {
        OrderStatus::Triggered
    } else {
        OrderStatus::Accepted
    };
    assert_eq!(order.status(), expected);
    assert!(!order.has_pending_cancel_command());
    let replay = OrderAny::from_events(order.events().into_iter().cloned().collect()).unwrap();
    assert_eq!(replay.status(), expected);
    assert_eq!(replay.is_triggered(), Some(triggered));
}

#[rstest]
fn provisional_snapshot_quotes_cannot_activate_or_fill(
    #[values(T, P, F)] policy: L2QueuePolicy,
    #[values(BID, ASK)] side: OrderSide,
    #[values(false, true)] batch: bool,
    #[values(false, true)] pending: bool,
    #[values("withdraw", "supersede", "survive")] completion: &str,
) {
    let mut r = Replay::new(policy);
    r.snapshot(1, "2.00", "2.00");
    let opposite = if side == BID { ASK } else { BID };
    let (own, away) = if side == BID {
        (LIMIT, "0.510")
    } else {
        ("0.510", LIMIT)
    };
    let cross = "0.505";
    let mut order = OrderTestBuilder::new(OrderType::LimitIfTouched)
        .instrument_id(r.engine.instrument.id())
        .client_order_id(ClientOrderId::from("CONDITIONAL"))
        .side(side)
        .price(Price::from(cross))
        .trigger_price(Price::from(cross))
        .trigger_type(TriggerType::BidAsk)
        .quantity(Quantity::from("1.00"))
        .time_in_force(TimeInForce::Gtc)
        .submit(true)
        .build();
    process_cached_order(&mut r.engine, &mut order, AccountId::from("SIM-001"));

    if pending {
        let event = OrderEventAny::PendingCancel(
            OrderPendingCancelSpec::builder()
                .instrument_id(order.instrument_id())
                .client_order_id(order.client_order_id())
                .build(),
        );
        r.engine.cache.borrow_mut().update_order(&event).unwrap();
    }

    let snapshot = RecordFlag::F_SNAPSHOT as u8;
    let last = RecordFlag::F_LAST as u8;
    let iid = r.engine.instrument.id();
    let clear = r.delta(2, BookAction::Clear, side, own, "0.00", snapshot);
    let own_row = r.delta(2, BookAction::Add, side, own, "2.00", snapshot);
    let provisional = r.delta(2, BookAction::Add, opposite, cross, "1.00", snapshot);
    let apply = |r: &mut Replay, rows: Vec<OrderBookDelta>| {
        if batch {
            r.engine
                .process_order_book_deltas(&OrderBookDeltas::new(iid, rows))
                .unwrap();
        } else {
            for row in rows {
                r.engine.process_order_book_delta(&row).unwrap();
            }
        }
    };
    apply(&mut r, vec![clear, own_row, provisional]);
    assert_eq!(r.order("CONDITIONAL").is_triggered(), Some(false));
    assert_eq!(r.order("CONDITIONAL").has_pending_cancel_command(), pending);
    r.submit("IOC", side, cross, "1.00", TimeInForce::Ioc);
    assert_eq!(r.order("IOC").status(), OrderStatus::Canceled);
    r.assert_order("IOC", None, "0.00");

    let mut end = Vec::new();
    if completion == "supersede" {
        end.push(r.delta(3, BookAction::Clear, side, own, "0.00", snapshot));
        end.push(r.delta(3, BookAction::Add, side, own, "2.00", snapshot));
    } else if completion == "withdraw" {
        end.push(r.delta(2, BookAction::Delete, opposite, cross, "0.00", snapshot));
    }
    end.push(r.delta(3, BookAction::Add, opposite, away, "1.00", snapshot | last));
    apply(&mut r, end);
    let survived = completion == "survive";
    assert_eq!(r.order("CONDITIONAL").is_triggered(), Some(survived));
    assert_eq!(
        r.order("CONDITIONAL").has_pending_cancel_command(),
        pending && !survived,
    );
    r.assert_order("CONDITIONAL", None, if survived { "1.00" } else { "0.00" });
    r.assert_order("IOC", None, "0.00");
    assert_eq!(r.order("IOC").status(), OrderStatus::Canceled);

    let fill_count = r.events.borrow().iter().filter(|event| {
        matches!(event, OrderEventAny::Filled(fill) if fill.liquidity_side == LiquiditySide::Taker && fill.last_px == Price::from(cross))
    }).count();
    assert_eq!(fill_count, usize::from(survived));
}
