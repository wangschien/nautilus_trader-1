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
    cmp::Ordering,
    collections::{HashMap, HashSet},
    sync::{Arc, Mutex},
};

use anyhow::Context;
use nautilus_common::{
    cache::{Cache, fifo::FifoCache},
    messages::ExecutionReport,
};
use nautilus_core::{
    Params, UUID4, UnixNanos,
    datetime::{NANOSECONDS_IN_MILLISECOND, NANOSECONDS_IN_SECOND},
    time::get_atomic_clock_realtime,
};
use nautilus_live::{ExecutionEventEmitter, execution::context::OrderContext};
use nautilus_model::{
    enums::{AccountType, OrderSide, OrderStatus, OrderType, PositionSide, TimeInForce},
    events::{
        AccountState, OrderAccepted, OrderCanceled, OrderDenied, OrderEventAny, OrderFilled,
        OrderRejected, OrderSubmitted, OrderUpdated,
    },
    identifiers::{ClientOrderId, InstrumentId, StrategyId, TradeId, VenueOrderId},
    instruments::BinaryOption,
    orders::{LimitOrder, Order, OrderAny},
    reports::{FillReport, OrderStatusReport, PositionStatusReport},
    types::{Currency, Price, Quantity},
};
use rust_decimal::Decimal;
use serde::Deserialize;

use super::{
    KalshiExecutionSnapshot,
    account::AccountLedger,
    gap::{Coverage, FillGap, GapReason, PositionGaps, confirmed_fills, explains_position},
    mutation::{Command, PendingMutation},
    reports,
    settlement::SettlementBarrier,
    submit, timestamp,
};
use crate::{
    common::{enums::OrderType as VenueOrderType, parse::parse_instrument_id},
    http::models::{
        BookSide, Field, Fill, FixedPoint, MarketPosition, Order as VenueOrder,
        OrderStatus as VenueStatus, OutcomeSide,
    },
    websocket::messages::KalshiWsMessage,
};

/// Execution state the private stream uses to turn venue evidence into order events.
#[derive(Debug)]
pub struct PrivateState {
    pub(super) ledger: AccountLedger,
    pub(super) barrier: Arc<Mutex<SettlementBarrier>>,
    pub(super) orders: HashMap<ClientOrderId, PrivateOrder>,
    pub(super) session: String,
    pub(super) epoch: Option<(u64, u64)>,
    /// Set only when a recovery pass completes against the current
    /// connection epoch; cleared by any invalidation or explicit refresh,
    /// so a later pass can tell already-valid state from unvalidated
    /// state without re-reading the venue (#254).
    pub(super) recovery_valid: bool,
    pub(super) start: UnixNanos,
    pub(super) startup_cash: Option<StartupCash>,
    pub(super) submissions: HashSet<ClientOrderId>,
    pub(super) uncertain_quotes: HashSet<ClientOrderId>,
    pub(super) batches: HashSet<UUID4>,
    pub(super) mutations: HashMap<ClientOrderId, PendingMutation>,
    pub(super) mutations_dispatched: HashSet<UUID4>,
    bindings: HashMap<VenueOrderId, ClientOrderId>,
    fills: FifoCache<TradeId, 100_000>,
    // Retains accounted fill ownership for as long as the orders are tracked
    accounted_fills: HashMap<TradeId, ClientOrderId>,
    conflicting_fill_aliases: Option<FifoCache<(VenueOrderId, TradeId), 100_000>>,
    pub(super) positions: HashMap<InstrumentId, Decimal>,
    // Positions inferred only while unresolved recovery evidence can explain a mismatch
    pub(super) provisional_openings: HashSet<InstrumentId>,
    pub(super) external_leaves: HashMap<(InstrumentId, OrderSide), Decimal>,
    positions_ts: HashMap<InstrumentId, UnixNanos>,
    positions_initialized: bool,
    notices_fills: HashMap<TradeId, FillNotice>,
    covered_fills: HashMap<InstrumentId, UnixNanos>,
    notices_orders: HashMap<VenueOrderId, OrderNotice>,
    pub(super) notices_positions: HashMap<InstrumentId, PositionNotice>,
    notices_sequence: u64,
    notices_start: Option<UnixNanos>,
    pub(super) reports_admitted: bool,
}

pub(super) struct PreparedOpenings {
    pub(super) positions: HashMap<InstrumentId, Decimal>,
    pub(super) provisional: HashSet<InstrumentId>,
}

pub(super) struct NoticeCoverage {
    pub(super) covered: HashSet<u64>,
    pub(super) result: anyhow::Result<()>,
}

#[allow(
    clippy::missing_panics_doc,
    reason = "private state mutex poisoning is not expected"
)]
impl PrivateState {
    /// Creates empty private execution state.
    #[must_use]
    #[allow(
        clippy::new_without_default,
        reason = "construction records a session id and clock time, so Default would not be stable"
    )]
    pub fn new() -> Self {
        Self {
            ledger: AccountLedger::new(),
            barrier: Arc::new(Mutex::new(SettlementBarrier::default())),
            orders: HashMap::new(),
            session: UUID4::new().to_string(),
            epoch: None,
            recovery_valid: false,
            start: get_atomic_clock_realtime().get_time_ns(),
            startup_cash: None,
            submissions: HashSet::new(),
            uncertain_quotes: HashSet::new(),
            batches: HashSet::new(),
            mutations: HashMap::new(),
            mutations_dispatched: HashSet::new(),
            bindings: HashMap::new(),
            fills: FifoCache::new(),
            accounted_fills: HashMap::new(),
            conflicting_fill_aliases: None,
            positions: HashMap::new(),
            provisional_openings: HashSet::new(),
            external_leaves: HashMap::new(),
            positions_ts: HashMap::new(),
            positions_initialized: false,
            notices_fills: HashMap::new(),
            covered_fills: HashMap::new(),
            notices_orders: HashMap::new(),
            notices_positions: HashMap::new(),
            notices_sequence: 0,
            notices_start: None,
            reports_admitted: false,
        }
    }

    pub(super) fn requires_rebase(&self, order: &OrderAny) -> bool {
        !self.ledger.total_is_unknown()
            && !order.trade_ids().is_empty()
            && !self.orders.contains_key(&order.client_order_id())
    }

    pub(super) fn rebase(&mut self) {
        self.ledger.rebase();
        self.positions_initialized = false;
        self.invalidate();
    }

    /// Records opening position evidence once.
    ///
    /// Later calls keep the first seed until an accounting rebase. Each restored order receives a
    /// zero net when the seed omits its instrument.
    ///
    /// # Errors
    ///
    /// Returns an error if a supplied net overflows.
    pub fn seed_positions(
        &mut self,
        positions: impl IntoIterator<Item = (InstrumentId, Decimal, UnixNanos)>,
    ) -> anyhow::Result<()> {
        if self.positions_initialized {
            return Ok(());
        }

        let mut nets = HashMap::new();
        let mut timestamps = HashMap::new();

        for (id, qty, timestamp) in positions {
            let net: &mut Decimal = nets.entry(id).or_insert(Decimal::ZERO);
            *net = net
                .checked_add(qty)
                .context("cached account net overflow")?;
            timestamps
                .entry(id)
                .and_modify(|ts: &mut UnixNanos| *ts = (*ts).max(timestamp))
                .or_insert(timestamp);
        }

        for id in nets.keys() {
            self.barrier
                .lock()
                .expect("settlement barrier lock")
                .track(*id);
        }

        for context in self.orders.values() {
            nets.entry(context.order.instrument_id())
                .or_insert(Decimal::ZERO);
        }

        self.positions = nets;
        self.provisional_openings.clear();
        self.positions_ts = timestamps;
        self.positions_initialized = true;
        Ok(())
    }

    /// Inserts or replaces one cached order when the incoming record is not older.
    ///
    /// A new cached order that already has fills rebases private cash when the ledger has a known
    /// total.
    pub fn restore(&mut self, order: OrderAny) {
        if self.requires_rebase(&order) {
            self.rebase();
        }

        let id = order.client_order_id();
        let prior = self.orders.get(&id);
        if prior.is_some_and(|prior| {
            let cached_trades: HashSet<_> = order.trade_ids().into_iter().collect();
            prior.order.ts_last() > order.ts_last()
                || prior.order.venue_order_id().is_some() && order.venue_order_id().is_none()
                || prior.order.is_closed() && !order.is_closed()
                || prior
                    .order
                    .trade_ids()
                    .into_iter()
                    .any(|id| !cached_trades.contains(id))
        }) {
            return;
        }

        let emitted_venue_ts = prior.as_ref().and_then(|prior| prior.emitted_venue_ts);
        let source_ts = prior.map_or(order.ts_last(), |prior| {
            prior.source_ts.max(order.ts_last())
        });

        if self.ledger.total_is_unknown() {
            for trade_id in order.trade_ids() {
                self.fills.add(*trade_id);
                self.accounted_fills.entry(*trade_id).or_insert(id);
            }
        }

        self.barrier
            .lock()
            .expect("settlement barrier lock")
            .track(order.instrument_id());
        if prior.is_none() || !order.is_closed() {
            self.start = self.start.min(order.ts_init());
        }

        self.invalidate();
        self.orders.remove(&id);
        let venue_id = order.venue_order_id();

        let context = PrivateOrder {
            order,
            source_ts,
            emitted_venue_ts,
        };

        if let Some(venue_id) = venue_id {
            self.bindings.insert(venue_id, id);
        }

        self.orders.insert(id, context);
    }

    pub(super) fn submit(
        &mut self,
        order: &mut OrderAny,
        hold: Decimal,
        position_qty: Option<Decimal>,
        emitter: &ExecutionEventEmitter,
    ) -> anyhow::Result<()> {
        let id = order.client_order_id();
        anyhow::ensure!(
            !self.orders.contains_key(&id),
            "Kalshi order already tracked"
        );
        self.check_reduction(order, position_qty)?;
        let now = get_atomic_clock_realtime().get_time_ns();
        let event = OrderEventAny::Submitted(OrderSubmitted::new(
            order.trader_id(),
            order.strategy_id(),
            order.instrument_id(),
            id,
            emitter.account_id(),
            UUID4::new(),
            now,
            now,
        ));
        let mut next = order.clone();
        next.apply(event.clone())?;
        self.ledger.reserve(id, hold)?;
        if let Err(e) = self
            .publish_balance(emitter, now)
            .and_then(|()| emitter.try_send_order_event(event))
        {
            self.ledger.release(id);

            if let Err(e) = self.publish_balance(emitter, now) {
                log::warn!("Kalshi admission balance rollback could not be routed: {e}");
            }

            return Err(e);
        }

        self.start = self.start.min(order.ts_init());
        self.barrier
            .lock()
            .expect("settlement barrier lock")
            .track(order.instrument_id());
        self.orders.insert(
            id,
            PrivateOrder {
                source_ts: next.ts_last(),
                order: next.clone(),
                emitted_venue_ts: None,
            },
        );

        *order = next;
        Ok(())
    }

    pub(super) fn check_reduction(
        &self,
        order: &OrderAny,
        position_qty: Option<Decimal>,
    ) -> anyhow::Result<()> {
        if !order.is_reduce_only() {
            return self.check_position_flow(order);
        }

        let id = order.instrument_id();
        let side = order.order_side();
        let net = self.positions.get(&id).copied().unwrap_or(Decimal::ZERO);
        anyhow::ensure!(
            net > Decimal::ZERO && side == OrderSide::Sell
                || net < Decimal::ZERO && side == OrderSide::Buy,
            "Kalshi reduce-only side does not reduce the account net"
        );
        let mut available = net
            .abs()
            .checked_sub(
                self.external_leaves
                    .get(&(id, side))
                    .copied()
                    .unwrap_or(Decimal::ZERO),
            )
            .context("Kalshi reducible quantity overflow")?;

        for context in self.orders.values() {
            let pending = &context.order;
            if pending.client_order_id() != order.client_order_id()
                && !pending.is_closed()
                && pending.instrument_id() == id
                && pending.order_side() == side
            {
                available = available
                    .checked_sub(pending.leaves_qty().as_decimal())
                    .context("Kalshi reducible quantity overflow")?;
            }
        }

        anyhow::ensure!(
            order.quantity().as_decimal() <= available,
            "Kalshi reduce-only quantity exceeds the unreserved account net"
        );
        self.check_position_flow(order)?;
        let position_qty = position_qty
            .context("Kalshi reduce-only requires a strategy-owned canonical position")?;
        anyhow::ensure!(
            position_qty > Decimal::ZERO && side == OrderSide::Sell
                || position_qty < Decimal::ZERO && side == OrderSide::Buy,
            "Kalshi reduce-only side does not reduce the canonical position"
        );
        anyhow::ensure!(
            order.quantity().as_decimal() <= position_qty.abs(),
            "Kalshi reduce-only quantity exceeds the canonical position"
        );
        Ok(())
    }

    fn check_position_flow(&self, order: &OrderAny) -> anyhow::Result<()> {
        anyhow::ensure!(
            !self.orders.values().any(|context| {
                let pending = &context.order;
                pending.client_order_id() != order.client_order_id()
                    && !pending.is_closed()
                    && pending.instrument_id() == order.instrument_id()
                    && pending.strategy_id() == order.strategy_id()
                    && (order.is_reduce_only() || pending.is_reduce_only())
            }),
            "Kalshi reduce-only requires exclusive strategy-instrument order flow"
        );

        if order.is_reduce_only() {
            let id = order.instrument_id();
            let side = order.order_side();
            anyhow::ensure!(
                self.external_leaves
                    .get(&(id, side))
                    .is_none_or(Decimal::is_zero)
                    && !self.orders.values().any(|context| {
                        let pending = &context.order;
                        !pending.is_closed()
                            && pending.instrument_id() == id
                            && pending.order_side() == side
                            && pending.strategy_id().is_external()
                    }),
                "Kalshi reduce-only requires resolved external orders on its reducing side"
            );
        }

        Ok(())
    }

    pub(super) fn deny_submission(
        &mut self,
        order: &mut OrderAny,
        reason: &str,
        emitter: &ExecutionEventEmitter,
    ) -> anyhow::Result<()> {
        let id = order.client_order_id();
        if let Some(prior) = self.orders.get(&id)
            && prior.order.status() != OrderStatus::Initialized
        {
            *order = prior.order.clone();
            return Ok(());
        }

        let now = get_atomic_clock_realtime().get_time_ns();
        let event = OrderEventAny::Denied(OrderDenied::new(
            order.trader_id(),
            order.strategy_id(),
            order.instrument_id(),
            id,
            reason.into(),
            UUID4::new(),
            now,
            now,
        ));
        order.apply(event.clone())?;

        self.orders.insert(
            id,
            PrivateOrder {
                source_ts: order.ts_last(),
                order: order.clone(),
                emitted_venue_ts: None,
            },
        );

        emitter.try_send_order_event(event)
    }

    /// Returns whether the ACK reports fills not yet accounted locally
    /// (a gap that still requires authoritative recovery, #289).
    pub(super) fn acknowledge(
        &mut self,
        id: ClientOrderId,
        venue_id: VenueOrderId,
        ts_event: UnixNanos,
        filled: Decimal,
        emitter: &ExecutionEventEmitter,
    ) -> anyhow::Result<bool> {
        anyhow::ensure!(
            self.bindings
                .get(&venue_id)
                .is_none_or(|owner| *owner == id),
            "Kalshi acknowledgement venue identity mismatch"
        );
        let context = self
            .orders
            .get_mut(&id)
            .context("Kalshi submission context missing")?;
        anyhow::ensure!(
            context
                .order
                .venue_order_id()
                .is_none_or(|known| known == venue_id),
            "Kalshi acknowledgement order identity mismatch"
        );

        let order = &context.order;
        let already_resolved = order.venue_order_id().is_some() || order.is_closed();
        let uncovered_fill = filled > order.filled_qty().as_decimal();
        let started = order.ts_init();
        let instrument_id = order.instrument_id();

        if !already_resolved {
            let now = get_atomic_clock_realtime().get_time_ns();
            let event = OrderEventAny::Accepted(OrderAccepted::new(
                order.trader_id(),
                order.strategy_id(),
                order.instrument_id(),
                id,
                venue_id,
                emitter.account_id(),
                UUID4::new(),
                ts_event,
                now,
                false,
            ));
            let mut next = order.clone();
            next.apply(event.clone())?;
            emitter.try_send_order_event(event)?;
            context.order = next;
            self.bindings.insert(venue_id, id);
        }

        if uncovered_fill {
            let sequence = self.next_notice();
            let notice = self.notices_orders.entry(venue_id).or_default();
            notice.filled = notice.filled.max(filled);
            notice.instrument = Some(instrument_id);
            notice.sequence = sequence;
            self.rewind_recovery(started);
            self.invalidate();
        }

        Ok(uncovered_fill)
    }

    pub(super) fn resolve_mutation(
        &mut self,
        command: &Command,
        order: &OrderAny,
        reason: &str,
        denied: bool,
        emitter: &ExecutionEventEmitter,
    ) -> anyhow::Result<()> {
        let id = order.client_order_id();

        // A late definitive rejection for a superseded command must still
        // reach its own command (#276): the OrderManager owns the command
        // lifecycle and needs the outcome to release it. Build the event
        // from the superseded command's own order snapshot, send it, and
        // return WITHOUT removing the mutation and WITHOUT applying the
        // outcome to the bound order: the pending state belongs to the newer
        // command, and a rejected old amend must not clear it.
        if self
            .mutations
            .get(&id)
            .is_some_and(|pending| pending.command_id != command.id())
        {
            if let Some(context) = self.orders.get(&id)
                && !context.order.is_closed()
            {
                let event = command.outcome(order, reason, denied, emitter);
                emitter.try_send_order_event(event)?;
            }
            return Ok(());
        }

        if !self
            .mutations
            .get(&id)
            .is_some_and(|pending| pending.command_id == command.id())
        {
            return Ok(());
        }

        let Some(context) = self.orders.get_mut(&id) else {
            self.mutations.remove(&id);
            return Ok(());
        };

        if !context.order.is_closed() {
            let claimed = context.order.strategy_id().is_external()
                && context.order.strategy_id() != order.strategy_id();
            let event = if claimed {
                command.outcome_at(order, context.order.ts_last(), reason, denied, emitter)
            } else {
                command.outcome(&context.order, reason, denied, emitter)
            };

            if !claimed {
                let mut next = context.order.clone();
                next.apply(event.clone())?;
                context.order = next;
            }

            emitter.try_send_order_event(event)?;
        }

        self.mutations.remove(&id);
        Ok(())
    }

    pub(super) fn reject_submission(
        &mut self,
        id: ClientOrderId,
        reason: &str,
        due_post_only: bool,
        emitter: &ExecutionEventEmitter,
    ) -> anyhow::Result<()> {
        let context = self
            .orders
            .get_mut(&id)
            .context("Kalshi submission context missing")?;
        anyhow::ensure!(
            context.order.venue_order_id().is_none() && !context.order.is_closed(),
            "Kalshi submission already has venue evidence"
        );
        let order = &context.order;
        let now = get_atomic_clock_realtime().get_time_ns();
        let event = OrderEventAny::Rejected(OrderRejected::new(
            order.trader_id(),
            order.strategy_id(),
            order.instrument_id(),
            id,
            emitter.account_id(),
            reason.into(),
            UUID4::new(),
            now,
            now,
            false,
            due_post_only,
        ));
        let mut next = order.clone();
        next.apply(event.clone())?;
        emitter.try_send_order_event(event)?;
        context.order = next;
        self.ledger.release(id);
        self.publish_balance(emitter, now)
    }

    pub(super) fn publish_balance(
        &self,
        emitter: &ExecutionEventEmitter,
        ts_event: UnixNanos,
    ) -> anyhow::Result<()> {
        // Recovery reports the holds once it reads the cash total
        if self.ledger.total_is_unknown() {
            return Ok(());
        }

        let balance = self.ledger.balance()?;

        // Only a recovered session marks the account state that readiness and final closes observe
        let info = self.epoch.map(|_| {
            Params::new(
                [(
                    "kalshi_session".into(),
                    serde_json::Value::String(self.session.clone()),
                )]
                .into(),
            )
        });

        let account = AccountState::new(
            emitter.account_id(),
            AccountType::Cash,
            vec![balance],
            Vec::new(),
            true,
            UUID4::new(),
            ts_event,
            get_atomic_clock_realtime().get_time_ns(),
            Some(Currency::USD()),
        )
        .with_info(info);
        emitter.try_send_account_state(account)
    }

    pub(super) fn invalidate(&mut self) {
        self.session = UUID4::new().to_string();
        self.epoch = None;
        self.recovery_valid = false;
        self.barrier
            .lock()
            .expect("settlement barrier lock")
            .invalidate(&self.session);
    }

    /// Records a notice without invalidating session/epoch/readiness.
    /// The caller decides whether the notice is a gap: a cleanly applied
    /// WS fill/order/position is live evidence, not a reason to tear
    /// down readiness until a REST pass completes (#289).
    pub(super) fn record_notice(
        &mut self,
        message: &KalshiWsMessage,
        require_order_terms: bool,
    ) -> anyhow::Result<()> {
        self.recovery_valid = false;

        match message {
            KalshiWsMessage::Fill(data) => self.notice_fill(&data.msg),
            KalshiWsMessage::UserOrder(data) => self.notice_order(&data.msg, require_order_terms),
            KalshiWsMessage::MarketPosition(data) => self.notice_position(&data.msg),
            _ => Ok(()),
        }
    }

    fn notice_fill(&mut self, value: &serde_json::Value) -> anyhow::Result<()> {
        let raw = value
            .get("trade_id")
            .and_then(serde_json::Value::as_str)
            .context("private fill notification lacks stable identity")?;
        let id = TradeId::new_checked(raw)?;

        // A conflicting fill_id alias is a supplied INVALID identity (rule (c)):
        // it is recorded on the retained pending sequence below instead of
        // returning before the notice is stored (rule (d)).
        let alias_error = value
            .get("fill_id")
            .and_then(serde_json::Value::as_str)
            .is_some_and(|alias| alias != raw);

        let instrument_id = value
            .get("market_ticker")
            .and_then(serde_json::Value::as_str)
            .context("private fill notification lacks market identity")
            .and_then(crate::common::parse::parse_instrument_id);

        let start = value
            .get("ts_ms")
            .and_then(serde_json::Value::as_u64)
            .and_then(|time| time.checked_mul(1_000_000))
            .map(UnixNanos::from)
            .or_else(|| {
                value
                    .get("ts")
                    .and_then(serde_json::Value::as_u64)
                    .and_then(|time| time.checked_mul(1_000_000_000))
                    .map(UnixNanos::from)
            })
            .unwrap_or_default();

        let order = value
            .get("order_id")
            .and_then(serde_json::Value::as_str)
            .map(VenueOrderId::new_checked)
            .transpose();
        let client = value
            .get("client_order_id")
            .and_then(serde_json::Value::as_str)
            .filter(|client| !client.is_empty())
            .map(ClientOrderId::new_checked)
            .transpose();
        // A present-but-wrong-type identity is SUPPLIED, not absent (rule (c)):
        // it is recorded as an invalid identity below, but it is not an
        // ingestion error — the notice is retained and ingestion succeeds.
        let order_invalid_type = value
            .get("order_id")
            .is_some_and(|field| field.as_str().is_none());
        let client_invalid_type = value
            .get("client_order_id")
            .is_some_and(|field| field.as_str().is_none());

        // REST can expose only seconds precision, including when a covered fill is replayed
        let rewind =
            UnixNanos::from(u64::from(start) / NANOSECONDS_IN_SECOND * NANOSECONDS_IN_SECOND);
        let sequence = self.next_notice();

        let mut notice = FillNotice {
            instrument: instrument_id.as_ref().ok().copied(),
            order: order.as_ref().ok().copied().flatten(),
            client: client.as_ref().ok().copied().flatten(),
            ts_event: start,
            sequence,
            conflicted: alias_error || client.is_err() || client_invalid_type,
            invalid_identity: alias_error
                || order.is_err()
                || client.is_err()
                || order_invalid_type
                || client_invalid_type,
            emitted: None,
            rest_order: None,
        };

        if let Some(previous) = self.notices_fills.get_mut(&id) {
            notice.conflicted |= previous.conflicted
                || previous
                    .order
                    .zip(notice.order)
                    .is_some_and(|(a, b)| a != b)
                || previous
                    .client
                    .zip(notice.client)
                    .is_some_and(|(a, b)| a != b)
                || previous
                    .instrument
                    .zip(notice.instrument)
                    .is_some_and(|(a, b)| a != b);

            if previous.emitted.is_some() {
                previous.sequence = sequence;
                previous.conflicted = notice.conflicted;
                previous.invalid_identity = notice.invalid_identity;
                previous.rest_order = None;
                self.rewind_recovery(rewind);
                anyhow::ensure!(
                    !notice.conflicted,
                    "conflicting private fill notification identities"
                );
                return Ok(());
            }

            // A new sequence carries ONLY the identities actually supplied by
            // that notice (rule (a)): the venue order ID and client ID are
            // never inherited from a previous sequence. The instrument keeps
            // the previous merge: a market-only notice uses the latest
            // explicit ticker for REST coverage.
            notice.instrument = if notice.order.is_some() {
                previous.instrument.or(notice.instrument)
            } else {
                // Market-only notices use the latest explicit ticker for REST coverage
                notice.instrument.or(previous.instrument)
            };
        }

        // Preserve contradictions even when the notice lacks the fields needed to emit a fill
        if let Some((venue, client)) = notice.order.zip(notice.client)
            && self.bindings.get(&venue).is_some_and(|id| *id != client)
        {
            notice.conflicted = true;
        }

        if let Some(owner) = self
            .accounted_fills
            .get(&id)
            .and_then(|id| self.orders.get(id))
        {
            notice.conflicted |= notice
                .order
                .zip(owner.order.venue_order_id())
                .is_some_and(|(observed, expected)| observed != expected)
                || notice
                    .instrument
                    .is_some_and(|instrument| instrument != owner.order.instrument_id());
        }

        self.notices_fills.insert(id, notice);
        self.rewind_recovery(rewind);
        instrument_id?;
        order?;
        client?;
        // The validation error is reported only after the notice has been
        // retained as a pending sequence (rule (d)): the error must not leave
        // the previous sequence's binding in place as if the new notice
        // never arrived, and must not allow the pass to clear the trade.
        anyhow::ensure!(
            !alias_error,
            "private fill notification identities disagree"
        );
        Ok(())
    }

    pub(super) fn check_startup_cash(
        &mut self,
        balance_seconds: u64,
        fills: &[Fill],
    ) -> anyhow::Result<()> {
        let Some(cash) = &mut self.startup_cash else {
            return Ok(());
        };

        for fill in fills {
            let ts = timestamp(&fill.created_time)?;
            if ts >= cash.started_at {
                cash.latest_fill_ts = cash.latest_fill_ts.max(ts);
            }
        }

        if !cash.covers(balance_seconds) {
            self.invalidate();
            anyhow::bail!("Kalshi startup balance predates a recovered fill");
        }

        Ok(())
    }

    /// Whether a fill is already accounted locally (emitted directly,
    /// applied by recovery, or present on a bound order), so a duplicate
    /// notice for it is not a gap.
    pub(super) fn fill_notice_accounted(&self, trade_id: &TradeId) -> bool {
        self.accounted_fills.contains_key(trade_id)
            || self
                .notices_fills
                .get(trade_id)
                .is_some_and(|notice| notice.emitted.is_some())
            || self
                .orders
                .values()
                .any(|context| context.order.trade_ids().contains(&trade_id))
    }

    /// Whether a recorded position notice agrees with the local net, so
    /// it needs no authoritative recovery pass (#289).
    pub(super) fn position_notice_covered(&self, id: InstrumentId) -> bool {
        self.notices_positions.get(&id).is_some_and(|notice| {
            notice.economics.as_ref().is_some_and(|economics| {
                economics.position_fp.0 == self.positions.get(&id).copied().unwrap_or(Decimal::ZERO)
            })
        })
    }

    pub(super) fn emit_ws_fill(
        &mut self,
        fill: &reports::WsFill,
        instrument: &BinaryOption,
        emitter: &ExecutionEventEmitter,
        ts_init: UnixNanos,
    ) -> anyhow::Result<()> {
        let venue_id = VenueOrderId::new_checked(&fill.order_id)?;
        let trade_id = TradeId::new_checked(&fill.trade_id)?;
        let id = match self.bindings.get(&venue_id) {
            Some(&id) => id,
            None => {
                // A WS fill can beat the REST submit ACK that binds the
                // venue id (#289); the frame's client_order_id naming a
                // locally submitted order is enough identity to bind
                // and deliver now instead of holding for recovery.
                let Some(client) = fill
                    .client_order_id
                    .as_deref()
                    .and_then(|raw| ClientOrderId::new_checked(raw).ok())
                    .filter(|client| {
                        self.orders.get(client).is_some_and(|context| {
                            context.order.instrument_id() == instrument.id
                                && context
                                    .order
                                    .venue_order_id()
                                    .is_none_or(|known| known == venue_id)
                                && context.order.account_id() == Some(emitter.account_id())
                        })
                    })
                else {
                    return Ok(());
                };
                self.bindings.insert(venue_id, client);
                client
            }
        };
        let Some(notice) = self.notices_fills.get(&trade_id) else {
            return Ok(());
        };
        let Some(context) = self.orders.get(&id) else {
            return Ok(());
        };
        let order = &context.order;

        if notice.conflicted
            || notice.emitted.is_some()
            || self
                .conflicting_fill_aliases
                .as_ref()
                .is_some_and(|aliases| aliases.contains(&(venue_id, trade_id)))
            || self.accounted_fills.contains_key(&trade_id)
            || order.trade_ids().contains(&&trade_id)
            || order.strategy_id().is_external()
            || !matches!(
                order.status(),
                OrderStatus::Submitted
                    | OrderStatus::Accepted
                    | OrderStatus::PartiallyFilled
                    | OrderStatus::PendingUpdate
                    | OrderStatus::PendingCancel
            )
            || order
                .venue_order_id()
                .is_some_and(|known| known != venue_id)
            || notice.order != Some(venue_id)
            || order.account_id() != Some(emitter.account_id())
            || order.instrument_id() != instrument.id
            || notice.instrument != Some(instrument.id)
            || fill
                .client_order_id
                .as_ref()
                .is_some_and(|client| client != id.as_str())
        {
            return Ok(());
        }

        // #280: a valid WS fill is venue evidence, not a hint for REST to
        // confirm. Settlement-barrier state, an admitted-but-unreceived REST
        // report, pending-update terms, overfill, and fill-timestamp ordering
        // must not hold it. The one barrier check retained is duplicate
        // protection: a fill already observed in the engine cache must not
        // be emitted a second time.
        if self
            .barrier
            .lock()
            .expect("settlement barrier lock")
            .fill_observed(venue_id, trade_id)
        {
            return Ok(());
        }

        let report = fill.report(instrument, order, emitter.account_id(), ts_init)?;
        anyhow::ensure!(
            report.order_side == order.order_side(),
            "private WS fill disagrees with locally bound order"
        );

        // Build every event first and apply them to a clone, so a failed
        // send leaves the bound order and fill notice untouched and the
        // fill retryable (failed-send atomicity).
        let mut events = Vec::new();
        let mut updated = order.clone();
        if updated.status() == OrderStatus::Submitted {
            // A venue fill implies acceptance (Polymarket ensure_accepted).
            let accepted = OrderEventAny::Accepted(OrderAccepted::new(
                updated.trader_id(),
                updated.strategy_id(),
                instrument.id,
                id,
                venue_id,
                emitter.account_id(),
                UUID4::new(),
                report.ts_event,
                ts_init,
                false,
            ));
            updated.apply(accepted.clone())?;
            events.push(accepted);
        }
        if report.last_qty > updated.leaves_qty() {
            // Overfill (e.g. an unconfirmed increase): raise quantity to
            // filled + last before the fill (Polymarket buy_overfill_bump)
            // instead of erroring into recovery.
            let quantity = updated.filled_qty() + report.last_qty;
            let bump = OrderEventAny::Updated(OrderUpdated::new(
                updated.trader_id(),
                updated.strategy_id(),
                instrument.id,
                id,
                quantity,
                UUID4::new(),
                report.ts_event,
                ts_init,
                false,
                Some(venue_id),
                Some(emitter.account_id()),
                updated.price(),
                None,
                None,
                false,
            ));
            updated.apply(bump.clone())?;
            events.push(bump);
        }
        let filled = fill_event(&updated, &report, ts_init);
        let event = OrderEventAny::Filled(filled.clone());
        updated.apply(event.clone())?;
        events.push(event);

        for event in events {
            emitter.try_send_order_event(event)?;
        }

        {
            let mut barrier = self.barrier.lock().expect("settlement barrier lock");
            barrier.receipt(&updated);
            barrier.account_fill(trade_id);
        }
        let closed = updated.is_closed();
        self.orders.get_mut(&id).expect("bound order exists").order = updated;
        let notice = self
            .notices_fills
            .get_mut(&trade_id)
            .expect("fill notice exists");
        notice.client = Some(id);
        notice.emitted = Some(Box::new(filled));
        // Account the fill exactly once here (#289): a later recovery
        // plan skips accounted fills, so apply_plans neither re-emits
        // nor double-counts the position, and reduce-only admission
        // sees the updated net without waiting for a REST pass.
        self.accounted_fills.entry(trade_id).or_insert(id);
        self.fills.add(trade_id);
        let signed = if report.order_side == OrderSide::Buy {
            report.last_qty.as_decimal()
        } else {
            -report.last_qty.as_decimal()
        };
        let net = self.positions.entry(instrument.id).or_insert(Decimal::ZERO);
        *net = net
            .checked_add(signed)
            .context("private position overflow")?;
        self.positions_ts
            .entry(instrument.id)
            .and_modify(|ts| *ts = (*ts).max(report.ts_event))
            .or_insert(report.ts_event);
        if closed {
            self.ledger.release(id);
        }

        Ok(())
    }

    /// Emit an `OrderUpdated` directly from a WS `UserOrder` frame (#276).
    ///
    /// The venue already confirmed the new terms; the strategy must be able
    /// to read them from the cache within 100 ms, not after a later full
    /// REST reconciliation pass. Emission is governed only by subaccount /
    /// shard relevance (checked by the caller via `relevant()`) plus venue
    /// timestamp ordering: only a strictly newer venue version than the last
    /// emitted one for the order emits. The adapter retains only that last
    /// emitted venue timestamp per order (`PrivateOrder::emitted_venue_ts`);
    /// there is no order-state model, no source-precedence table, and no
    /// parallel order-state tracker. The event is `reconciliation=false`
    /// with the venue timestamp, and the confirmed terms are applied to the
    /// bound order so they are readable from the cache.
    pub(super) fn emit_ws_order(
        &mut self,
        value: &serde_json::Value,
        instrument: &BinaryOption,
        emitter: &ExecutionEventEmitter,
        ts_init: UnixNanos,
    ) -> anyhow::Result<()> {
        let Some(order_id) = value.get("order_id").and_then(serde_json::Value::as_str) else {
            return Ok(());
        };
        let venue_id = VenueOrderId::new_checked(order_id)?;
        let Some(&id) = self.bindings.get(&venue_id) else {
            return Ok(());
        };

        // Snapshot the venue version, the retained terms for it, and whether
        // they differ from the bound order, in one borrow scope; the borrows
        // end before the event is built and applied below.
        let (ts_event, quantity, price, differs) = {
            let Some(notice) = self.notices_orders.get(&venue_id) else {
                return Ok(());
            };
            let Some(context) = self.orders.get(&id) else {
                return Ok(());
            };
            let order = &context.order;

            let Some(ts_ms) = value
                .get("last_updated_ts_ms")
                .and_then(serde_json::Value::as_u64)
            else {
                return Ok(());
            };
            let ts_event = UnixNanos::from(
                ts_ms
                    .checked_mul(NANOSECONDS_IN_MILLISECOND)
                    .context("private order notification timestamp overflow")?,
            );
            if context
                .emitted_venue_ts
                .is_some_and(|emitted| ts_event <= emitted)
            {
                return Ok(());
            }

            let Some(terms) = notice
                .terms
                .iter()
                .rev()
                .find(|terms| terms.observed.last_updated_ts_ms == Some(ts_ms))
                .map(|terms| &terms.observed)
            else {
                return Ok(());
            };

            let Ok(direction) = reports::direction(terms.book_side, terms.outcome_side) else {
                return Ok(());
            };
            if !matches!(
                order.status(),
                OrderStatus::Accepted
                    | OrderStatus::PartiallyFilled
                    | OrderStatus::PendingUpdate
                    | OrderStatus::PendingCancel
            ) || order.strategy_id().is_external()
                || order.venue_order_id() != Some(venue_id)
                || order.account_id() != Some(emitter.account_id())
                || order.instrument_id() != instrument.id
                || notice.instrument != Some(instrument.id)
                || direction != order.order_side()
            {
                return Ok(());
            }

            let (quantity, price) = direct_terms(terms, instrument)?;
            let differs = order.quantity() != quantity || order.price() != Some(price);
            (ts_event, quantity, price, differs)
        };

        // Record the version even when the terms are already known; the
        // strategy already has them, so no event is needed.
        if !differs {
            self.orders
                .get_mut(&id)
                .expect("bound order exists")
                .emitted_venue_ts = Some(ts_event);
            return Ok(());
        }

        let mut next = self
            .orders
            .get(&id)
            .expect("bound order exists")
            .order
            .clone();
        let update = OrderUpdated::new(
            next.trader_id(),
            next.strategy_id(),
            instrument.id,
            id,
            quantity,
            UUID4::new(),
            ts_event,
            ts_init,
            false,
            Some(venue_id),
            Some(emitter.account_id()),
            Some(price),
            None,
            None,
            false,
        );
        let event = OrderEventAny::Updated(update);
        let previous_price = next.price();
        let previous_quantity = next.quantity();
        next.apply(event.clone())?;
        emitter.try_send_order_event(event)?;
        // A venue-confirmed price change or quantity increase re-queues the
        // order at the back of its price level (#282). Nautilus has no queue
        // field, so record the reset explicitly alongside the standard
        // OrderUpdated; the emitted_venue_ts gate above makes it exactly
        // once per re-queue. A same-price decrease keeps queue position.
        if previous_price != Some(price) || quantity > previous_quantity {
            let previous_price = previous_price
                .map(|price| price.to_string())
                .unwrap_or_else(|| "none".to_string());
            log::info!(
                "Kalshi queue position reset client_order_id={id} venue_order_id={venue_id} previous_price={previous_price} price={price} previous_quantity={previous_quantity} quantity={quantity} ts_event={} source=ws_user_order",
                ts_event.as_u64()
            );
        }
        let context = self.orders.get_mut(&id).expect("bound order exists");
        context.order = next;
        context.emitted_venue_ts = Some(ts_event);
        Ok(())
    }

    // REST documents trade_id as an alias of fill_id. A conflicting alias cannot authorize a
    // second order event, even when the REST fill arrived before the WS notification.
    pub(super) fn note_rest_fill(&mut self, raw: &Fill, report: &FillReport) -> anyhow::Result<()> {
        if raw.trade_id != raw.fill_id {
            let alias = TradeId::new_checked(&raw.trade_id)?;
            anyhow::ensure!(
                !self
                    .notices_fills
                    .get(&alias)
                    .is_some_and(|notice| notice.emitted.is_some())
                    && !self
                        .bindings
                        .get(&report.venue_order_id)
                        .and_then(|id| self.orders.get(id))
                        .is_some_and(|context| context.order.trade_ids().contains(&&alias)),
                "REST fill identity disagrees with a previously emitted trade"
            );
            self.conflicting_fill_aliases
                .get_or_insert_with(FifoCache::new)
                .add((report.venue_order_id, alias));
        }

        Ok(())
    }

    pub(super) fn preserve_fill_holds(
        &self,
        plans: &[OrderPlan],
        holds: &mut HashMap<super::account::ReservationId, Decimal>,
    ) {
        for (trade, notice) in &self.notices_fills {
            let Some(fill) = &notice.emitted else {
                continue;
            };
            let id = fill.client_order_id;
            if !self.fill_accounted(id, *trade)
                && !plans.iter().any(|plan| plan.accounts_for(id, *trade))
                && let Some(amount) = self.ledger.reservation(id)
            {
                holds.insert(super::account::ReservationId::Client(id), amount);
            }
        }
    }

    pub(super) fn preserve_gap_holds(
        &self,
        gaps: &[FillGap],
        holds: &mut HashMap<super::account::ReservationId, Decimal>,
    ) {
        use super::account::ReservationId;

        for gap in gaps {
            let id = self
                .bindings
                .get(&gap.venue_order_id)
                .map_or(ReservationId::Venue(gap.venue_order_id), |id| {
                    ReservationId::Client(*id)
                });

            if let Some(amount) = self.ledger.reservation_for(id) {
                holds
                    .entry(id)
                    .and_modify(|hold| *hold = (*hold).max(amount))
                    .or_insert(amount);
            }
        }
    }

    fn notice_order(
        &mut self,
        value: &serde_json::Value,
        require_terms: bool,
    ) -> anyhow::Result<()> {
        let id = VenueOrderId::new_checked(
            value
                .get("order_id")
                .and_then(serde_json::Value::as_str)
                .context("private order notification lacks identity")?,
        )?;

        let updated = value
            .get("last_updated_ts_ms")
            .and_then(serde_json::Value::as_u64)
            .map(|time| {
                time.checked_mul(1_000_000)
                    .context("private order notification timestamp overflow")
            })
            .transpose()?
            .map(UnixNanos::from);

        let instrument_id = value
            .get("ticker")
            .and_then(serde_json::Value::as_str)
            .and_then(|ticker| parse_instrument_id(ticker).ok());

        let sequence = self.next_notice();
        let notice = self.notices_orders.entry(id).or_default();
        notice.instrument = notice.instrument.or(instrument_id);
        notice.sequence = sequence;
        notice.updated = notice.updated.max(updated);
        let filled = value
            .get("fill_count_fp")
            .context("private order notification lacks filled count")
            .and_then(|value| Ok(FixedPoint::deserialize(value)?))
            .inspect_err(|_| notice.retain_partial(updated))?;
        anyhow::ensure!(
            filled.0 >= Decimal::ZERO,
            "negative private order notification count"
        );
        notice.filled = notice.filled.max(filled.0);
        let terms = notice.retain_terms(value, updated, require_terms);

        let has_new_fills = self
            .bindings
            .get(&id)
            .and_then(|id| self.orders.get(id))
            .is_some_and(|context| notice.filled > context.order.filled_qty().as_decimal());

        if self.has_external_order(id) && !has_new_fills {
            return terms;
        }

        let start = self
            .bindings
            .get(&id)
            .and_then(|id| self.orders.get(id))
            .map(|context| context.order.ts_init())
            .or_else(|| {
                value
                    .get("created_ts_ms")
                    .and_then(serde_json::Value::as_u64)
                    .and_then(|time| time.checked_mul(1_000_000))
                    .map(UnixNanos::from)
            })
            .unwrap_or_default();

        self.rewind_recovery(start);
        terms
    }

    fn notice_position(&mut self, value: &serde_json::Value) -> anyhow::Result<()> {
        let ticker = value
            .get("market_ticker")
            .and_then(serde_json::Value::as_str)
            .context("private position notification lacks market identity")?;
        let id = crate::common::parse::parse_instrument_id(ticker)?;

        let sequence = self.next_notice();
        let notice = self.notices_positions.entry(id).or_default();
        notice.sequence = sequence;
        notice.economics = None;
        let volume: FixedPoint = serde_json::from_value(
            value
                .get("volume_fp")
                .context("private position notification lacks traded volume")?
                .clone(),
        )?;
        anyhow::ensure!(
            volume.0 >= Decimal::ZERO,
            "negative private position traded volume"
        );
        notice.volume = notice.volume.max(volume.0);
        notice.economics = Some(serde_json::from_value(value.clone())?);
        Ok(())
    }

    fn next_notice(&mut self) -> u64 {
        self.notices_sequence += 1;
        self.notices_sequence
    }

    // Advancing the window keeps the history of notices received after the pass's cutoff
    fn rewind_recovery(&mut self, start: UnixNanos) {
        self.start = self.start.min(start);
        self.notices_start = Some(
            self.notices_start
                .map_or(start, |notices| notices.min(start)),
        );
    }

    pub(super) fn recovery_targets(&self) -> Vec<InstrumentId> {
        self.positions
            .iter()
            .filter(|(_, net)| !net.is_zero())
            .map(|(id, _)| *id)
            .chain(self.notices_positions.keys().copied())
            .chain(self.provisional_openings.iter().copied())
            .collect()
    }

    pub(super) fn external_order_notices(&self) -> Vec<VenueOrderId> {
        self.notices_orders
            .keys()
            .filter(|id| self.has_external_order(**id))
            .copied()
            .collect()
    }

    fn has_external_order(&self, id: VenueOrderId) -> bool {
        self.ledger.has_external(id)
            || self
                .bindings
                .get(&id)
                .and_then(|id| self.orders.get(id))
                .is_some_and(|context| context.order.strategy_id().is_external())
    }

    // REST reads that follow the cutoff must cover every notice up to it
    pub(super) fn begin_recovery(&mut self) -> u64 {
        self.notices_start = None;
        self.reports_admitted = false;
        self.notices_sequence
    }

    pub(super) fn check_notices(
        &mut self,
        snapshot: &KalshiExecutionSnapshot,
        plans: &[OrderPlan],
        concurrent: &RecoveryNotices,
        cutoff: u64,
    ) -> NoticeCoverage {
        let mut covered = HashSet::new();

        // A confirmed order version can be superseded while fill coverage catches up
        let order_coverage = self.check_order_notices(&snapshot.orders, cutoff, &mut covered);
        let fills: HashMap<_, _> = snapshot
            .fills
            .iter()
            .map(|fill| (fill.fill_id.as_str(), fill))
            .collect();

        let orders: HashMap<_, _> = snapshot
            .orders
            .iter()
            .map(|order| (order.order_id.as_str(), order))
            .collect();
        let identity_error = "REST recovery does not yet cover received fill identities";

        let mut fill_coverage = Ok(());

        for (id, notice) in self
            .notices_fills
            .iter_mut()
            .filter(|(_, notice)| notice.sequence <= cutoff)
        {
            let result = (|| {
                let Some(fill) = fills.get(id.as_str()) else {
                    // The binding belongs to this notice sequence. The retained trade still
                    // needs a matching plan or an accounted owner when REST omits the row.
                    let emitted_accounted = !notice.invalid_identity
                        && !notice.conflicted
                        && notice.emitted.as_ref().is_some_and(|emitted| {
                            self.accounted_fills.get(id) == Some(&emitted.client_order_id)
                                && notice.instrument == Some(emitted.instrument_id)
                                && notice
                                    .order
                                    .is_none_or(|venue| venue == emitted.venue_order_id)
                        });
                    anyhow::ensure!(
                        emitted_accounted
                            || notice.rest_order.zip(notice.instrument).is_some_and(
                                |(venue, market)| {
                                    plans.iter().any(|plan| {
                                        plan.venue_id == venue
                                            && notice.client.is_none_or(|client| {
                                                plan.original.client_order_id() == client
                                            })
                                            && plan.fills().any(|fill| {
                                                fill.trade_id == *id && fill.instrument_id == market
                                            })
                                    }) || self.accounted_fills.get(id).is_some_and(|client| {
                                        notice.client.is_none_or(|expected| expected == *client)
                                            && self.bindings.get(&venue) == Some(client)
                                            && self.orders.get(client).is_some_and(|context| {
                                                context.order.instrument_id() == market
                                            })
                                    })
                                }
                            ),
                        "{identity_error}"
                    );
                    return Ok(());
                };

                notice.rest_order = None;
                anyhow::ensure!(!notice.invalid_identity, "{identity_error}");
                // REST's canonical fill ID is the ID used by the recovery plan. A
                // different REST trade alias cannot authorize binding another notice.
                let market = parse_instrument_id(&fill.ticker)?;
                anyhow::ensure!(fill.market_ticker == fill.ticker, "{identity_error}");
                let venue = VenueOrderId::new_checked(&fill.order_id)?;
                // A conflicted sequence is covered only when its OWN supplied
                // identities match the authoritative REST row (rule (b)): the
                // row never adopts a conflicting sequence by overwriting its
                // identities, and coverage never validates a previous
                // sequence's identity in its place.
                anyhow::ensure!(
                    (notice.instrument == Some(market)
                        || notice.instrument.is_none() && notice.order.is_some())
                        && notice.order.is_none_or(|order| order == venue),
                    "{identity_error}"
                );
                if let Some(client) = notice.client {
                    let owner = self.bindings.get(&venue).copied().or_else(|| {
                        plans.iter().find_map(|plan| {
                            (plan.venue_id == venue && plan.original.instrument_id() == market)
                                .then(|| plan.original.client_order_id())
                        })
                    });
                    anyhow::ensure!(
                        owner.map_or_else(
                            || orders.get(fill.order_id.as_str()).is_some_and(|order| {
                                order.ticker == fill.ticker
                                    && order.client_order_id == client.as_str()
                            }),
                            |owner| owner == client,
                        ),
                        "{identity_error}"
                    );
                }

                if let Some(emitted) = &notice.emitted {
                    anyhow::ensure!(
                        emitted.venue_order_id == venue
                            && (self.fills.contains(id)
                                || self.accounted_fills.get(id) == Some(&emitted.client_order_id)
                                || plans
                                    .iter()
                                    .any(|plan| plan.accounts_for(emitted.client_order_id, *id))),
                        "REST recovery has not accounted for the emitted fill"
                    );
                }

                notice.ts_event = timestamp(&fill.created_time)?;
                notice.rest_order = Some(venue);
                Ok(())
            })();

            if result.is_ok() {
                covered.insert(notice.sequence);
            }
            fill_coverage = fill_coverage.and(result);
        }

        let position_coverage = self.check_position_notices(
            snapshot,
            plans,
            &concurrent.positions,
            cutoff,
            &mut covered,
        );
        NoticeCoverage {
            covered,
            result: fill_coverage.and(order_coverage).and(position_coverage),
        }
    }

    pub(super) fn check_order_notices<'a>(
        &mut self,
        orders: impl IntoIterator<Item = &'a VenueOrder>,
        cutoff: u64,
        covered: &mut HashSet<u64>,
    ) -> anyhow::Result<()> {
        let orders: HashMap<_, _> = orders
            .into_iter()
            .map(|order| (order.order_id.as_str(), order))
            .collect();

        let mut coverage = Ok(());

        for (id, notice) in self
            .notices_orders
            .iter_mut()
            .filter(|(_, notice)| notice.sequence <= cutoff)
        {
            let result = orders
                .get(id.as_str())
                .context("REST recovery lacks a notified order")
                .and_then(|order| notice.check(order));
            if result.is_ok() {
                covered.insert(notice.sequence);
            }
            coverage = coverage.and(result);
        }

        coverage
    }

    fn check_position_notices(
        &mut self,
        snapshot: &KalshiExecutionSnapshot,
        plans: &[OrderPlan],
        concurrent: &HashSet<InstrumentId>,
        cutoff: u64,
        covered: &mut HashSet<u64>,
    ) -> anyhow::Result<()> {
        if self.notices_positions.is_empty() {
            return Ok(());
        }

        let orders: HashMap<_, _> = self
            .orders
            .values()
            .map(|context| (context.order.client_order_id(), &context.order))
            .chain(
                plans
                    .iter()
                    .map(|plan| (plan.result.client_order_id(), &plan.result)),
            )
            .collect();

        let mut coverage = Ok(());

        for (id, notice) in self
            .notices_positions
            .iter()
            .filter(|(_, notice)| notice.sequence <= cutoff)
        {
            let result = (|| {
                let economics = notice
                    .economics
                    .as_ref()
                    .context("private position notification remains malformed")?;
                let position = snapshot
                    .positions
                    .iter()
                    .chain(&snapshot.positions_settled)
                    .find(|position| position.ticker == id.symbol.as_str())
                    .context("REST recovery lacks a notified position")?;
                // WebSocket realized PnL includes fees; REST realized PnL excludes them
                let net_pnl = position
                    .realized_pnl_dollars
                    .0
                    .checked_sub(position.fees_paid_dollars.0)
                    .context("private position PnL overflow")?;
                anyhow::ensure!(
                    position.position_fp == economics.position_fp
                        && net_pnl == economics.realized_pnl_dollars.0
                        && position.fees_paid_dollars == economics.fees_paid_dollars,
                    "REST position does not yet cover notified economics"
                );

                let fills_notified = self.notices_fills.values().any(|notice| {
                    covered.contains(&notice.sequence) && notice.instrument == Some(*id)
                });

                // Only retained coverage is bounded by newer execution evidence
                if !concurrent.contains(id)
                    && (fills_notified || self.covered_fills.contains_key(id))
                {
                    if fills_notified {
                        return Ok(());
                    }

                    let latest = self
                        .covered_fills
                        .get(id)
                        .copied()
                        .into_iter()
                        .chain(
                            plans
                                .iter()
                                .filter(|plan| plan.result.instrument_id() == *id)
                                .flat_map(|plan| &plan.fresh)
                                .map(|(_, fill)| fill.ts_event),
                        )
                        .chain(
                            plans
                                .iter()
                                .filter(|plan| plan.result.instrument_id() == *id)
                                .map(|plan| plan.source_ts),
                        )
                        .max();
                    let updated = timestamp(&Field::Value(position.last_updated_ts))?;

                    if latest.is_some_and(|latest| updated <= latest) {
                        return Ok(());
                    }

                    self.start = self
                        .orders
                        .values()
                        .filter(|context| context.order.instrument_id() == *id)
                        .fold(self.start, |start, context| {
                            start.min(context.order.ts_init())
                        });
                }

                let volume = orders
                    .values()
                    .filter(|order| order.instrument_id() == *id)
                    .try_fold(Decimal::ZERO, |total, order| {
                        total
                            .checked_add(order.filled_qty().as_decimal())
                            .context("private traded volume overflow")
                    })?;

                anyhow::ensure!(
                    volume >= notice.volume,
                    "REST recovery does not yet cover notified traded volume"
                );
                Ok(())
            })();

            if result.is_ok() {
                covered.insert(notice.sequence);
            }
            coverage = coverage.and(result);
        }

        coverage
    }

    pub(super) fn record_execution(&mut self, plans: &[OrderPlan]) {
        for plan in plans {
            let instrument = plan.result.instrument_id();
            for notice in self.notices_fills.values_mut() {
                if notice.instrument == Some(instrument) {
                    notice.ts_event = notice.ts_event.max(plan.source_ts);
                }
            }

            if let Some(timestamp) = self.covered_fills.get_mut(&instrument) {
                *timestamp = (*timestamp).max(plan.source_ts);
            }
        }
    }

    pub(super) fn has_fill_notice(&self, instrument_id: InstrumentId) -> bool {
        self.covered_fills.contains_key(&instrument_id)
            || self
                .notices_fills
                .values()
                .any(|notice| notice.instrument == Some(instrument_id))
    }

    pub(super) fn clear_notices(
        &mut self,
        cutoff: u64,
        gaps: &PositionGaps,
        covered_sequence: impl Fn(u64) -> bool,
    ) {
        let covered = |sequence, instrument: Option<InstrumentId>| {
            sequence <= cutoff
                && covered_sequence(sequence)
                && instrument.map_or(gaps.is_empty(), |id| !gaps.contains_key(&id))
        };

        for notice in self
            .notices_fills
            .values()
            .filter(|notice| covered(notice.sequence, notice.instrument))
        {
            if let Some(instrument) = notice.instrument {
                self.covered_fills
                    .entry(instrument)
                    .and_modify(|timestamp| *timestamp = (*timestamp).max(notice.ts_event))
                    .or_insert(notice.ts_event);
            }
        }

        // A position notice that stays past the cutoff still relies on these explicit fills
        for (instrument, _) in self
            .notices_positions
            .iter()
            .filter(|(id, notice)| covered(notice.sequence, Some(**id)))
        {
            self.covered_fills.remove(instrument);
        }

        self.notices_fills
            .retain(|_, notice| !covered(notice.sequence, notice.instrument));
        self.notices_orders
            .retain(|_, notice| !covered(notice.sequence, notice.instrument));
        self.notices_positions
            .retain(|id, notice| !covered(notice.sequence, Some(*id)));
    }

    // A notice without market identity can describe execution on any market
    pub(super) fn has_market_notice_after(&self, instrument_id: InstrumentId, cutoff: u64) -> bool {
        self.has_market_notice_matching(instrument_id, |sequence| sequence > cutoff)
    }

    pub(super) fn has_market_notice_matching(
        &self,
        instrument_id: InstrumentId,
        matches: impl Fn(u64) -> bool,
    ) -> bool {
        self.notices_positions
            .get(&instrument_id)
            .is_some_and(|notice| matches(notice.sequence))
            || self.notices_fills.values().any(|notice| {
                matches(notice.sequence) && notice.instrument.is_none_or(|id| id == instrument_id)
            })
            || self.notices_orders.values().any(|notice| {
                matches(notice.sequence) && notice.instrument.is_none_or(|id| id == instrument_id)
            })
    }

    pub(super) fn advance_recovery(&mut self, start: UnixNanos) {
        self.uncertain_quotes.retain(|id| {
            self.orders.get(id).is_some_and(|context| {
                context.order.status() == OrderStatus::Submitted
                    && context.order.venue_order_id().is_none()
            })
        });
        let start = self
            .orders
            .values()
            .filter(|context| {
                !context.order.is_closed() && context.order.venue_order_id().is_none()
            })
            .fold(start, |start, context| start.min(context.order.ts_init()));

        let start = self
            .notices_start
            .map_or(start, |notices| start.min(notices));

        self.start = self
            .barrier
            .lock()
            .expect("settlement barrier lock")
            .recovery_start(start, self.start);
    }

    pub(super) fn source_order(&self, value: &VenueOrder) -> anyhow::Result<Option<OrderAny>> {
        let venue_id = VenueOrderId::new_checked(&value.order_id)?;
        let wire_id = (!value.client_order_id.is_empty())
            .then(|| ClientOrderId::new_checked(&value.client_order_id))
            .transpose()?;

        let by_venue = self
            .bindings
            .get(&venue_id)
            .and_then(|id| self.orders.get(id));

        let by_client = wire_id.and_then(|id| self.orders.get(&id));
        anyhow::ensure!(
            by_venue
                .zip(by_client)
                .is_none_or(|(a, b)| a.order.client_order_id() == b.order.client_order_id()),
            "private order identities disagree"
        );
        let order = by_client.or(by_venue);
        if order.is_none() && wire_id.is_none() {
            let id = ClientOrderId::new_checked(&value.order_id)?;
            anyhow::ensure!(
                !self.orders.contains_key(&id),
                "recovered order identity conflicts with an existing order"
            );
        }

        if let Some(order) = order {
            let rejected = order.order.status() == OrderStatus::Rejected;

            let unsent = order.order.status() == OrderStatus::Denied
                || rejected
                    && order.order.events().into_iter().any(|event| {
                        matches!(
                            event,
                            OrderEventAny::Rejected(rejected) if rejected.reason.as_str() == submit::NOT_SENT_REASON
                        )
                    });

            let recoverable_rejection =
                value.status == VenueStatus::Canceled && value.fill_count_fp.0.is_zero();

            anyhow::ensure!(
                !unsent && (!rejected || recoverable_rejection),
                "venue evidence conflicts with an unsent Kalshi order"
            );
            anyhow::ensure!(
                order.order.venue_order_id().is_none_or(|id| id == venue_id)
                    && wire_id.is_none_or(|id| id == order.order.client_order_id()),
                "private venue order binding mismatch"
            );
        }

        Ok(order.map(|context| context.order.clone()))
    }

    pub(super) fn bound_order(&self, id: VenueOrderId) -> Option<&OrderAny> {
        self.bindings
            .get(&id)
            .and_then(|client_id| self.orders.get(client_id))
            .map(|context| &context.order)
    }

    pub(super) fn missing_order_fill_pending(&self, fill: &FillReport) -> anyhow::Result<bool> {
        let emitted = self.check_emitted_fill(fill)?;
        let bound = self.bindings.get(&fill.venue_order_id);
        if let Some(order) = self.bound_order(fill.venue_order_id) {
            anyhow::ensure!(
                order.instrument_id() == fill.instrument_id
                    && order.order_side() == fill.order_side
                    && order.account_id().is_none_or(|id| id == fill.account_id),
                "private fill identity or direction mismatch"
            );
        }

        if let Some(owner) = self.accounted_fills.get(&fill.trade_id) {
            anyhow::ensure!(
                bound == Some(owner),
                "REST fill order conflicts with accounted trade"
            );
            return Ok(false);
        }

        if self.fills.contains(&fill.trade_id) {
            return Ok(false);
        }

        let mut barrier = self.barrier.lock().expect("settlement barrier lock");
        if !emitted && barrier.sealed(fill.instrument_id) {
            barrier.block();
            anyhow::bail!("unapplied execution evidence after settlement");
        }
        Ok(true)
    }

    pub(super) fn has_unattributed_notice(&self) -> bool {
        self.notices_fills
            .values()
            .any(|notice| notice.instrument.is_none())
            || self
                .notices_orders
                .values()
                .any(|notice| notice.instrument.is_none())
    }

    pub(super) fn select_recovery_fills(
        &self,
        source: &VenueOrder,
        instrument_id: InstrumentId,
        order: Option<&OrderAny>,
        mut fills: Vec<FillReport>,
    ) -> anyhow::Result<(Vec<FillReport>, FillGap)> {
        let venue_order_id = VenueOrderId::new_checked(&source.order_id)?;
        let accepted = timestamp(&source.created_time)?;
        let reported = Coverage {
            through: timestamp(&source.last_update_time)?,
            filled: source.fill_count_fp.0,
        };
        anyhow::ensure!(
            reported.through >= accepted,
            "private order timestamps out of sequence"
        );
        fills.sort_by_key(|fill| (fill.ts_event, fill.trade_id));
        let mut gap = FillGap {
            venue_order_id,
            instrument_id,
            reported: Some(reported),
            reason: GapReason::OrderBehind,
            retry_from: accepted,
            required: reported,
            fills: Vec::new(),
            quantity: Decimal::ZERO,
            missing_qty: Decimal::ZERO,
        };
        let mut required = order.map_or(Decimal::ZERO, |order| order.filled_qty().as_decimal());
        let mut observed_through_report = order.map_or(Decimal::ZERO, |order| {
            filled_through(order, reported.through)
        });
        let mut supported = Vec::new();
        let mut candidates = Vec::new();

        for fill in fills {
            let emitted = self.check_emitted_fill(&fill)?;
            anyhow::ensure!(
                fill.ts_event >= accepted
                    || emitted
                        && u64::from(fill.ts_event) / NANOSECONDS_IN_SECOND
                            == u64::from(accepted) / NANOSECONDS_IN_SECOND,
                "private fill precedes order creation"
            );
            let id = order.map(Order::client_order_id).or(fill.client_order_id);
            if self.fills.contains(&fill.trade_id)
                || id.is_some_and(|id| self.fill_accounted(id, fill.trade_id))
            {
                continue;
            }

            if order.is_some_and(|order| order.trade_ids().contains(&&fill.trade_id)) {
                supported.push(fill);
            } else {
                candidates.push(fill);
            }
        }

        if !candidates.is_empty() {
            let mut barrier = self.barrier.lock().expect("settlement barrier lock");
            if barrier.sealed(instrument_id) {
                barrier.block();
                anyhow::bail!("unapplied execution evidence after settlement");
            }
        }

        for group in candidates.chunk_by(|a, b| a.ts_event == b.ts_event) {
            let qty = group.iter().try_fold(Decimal::ZERO, |qty, fill| {
                qty.checked_add(fill.last_qty.as_decimal())
                    .context("recovery fill count overflow")
            })?;
            let previous = required;
            required = required
                .checked_add(qty)
                .context("recovery fill count overflow")?;
            let through = group[0].ts_event;

            if through <= reported.through {
                observed_through_report = observed_through_report
                    .checked_add(qty)
                    .context("recovery fill count overflow")?;

                if required <= reported.filled {
                    supported.extend_from_slice(group);
                    continue;
                }
            }

            // A count ending within an eligible group requires a whole-fill match
            let confirmed = if through <= reported.through
                && previous < reported.filled
                && reported.filled < required
            {
                Some(
                    confirmed_fills(
                        group.iter().map(|fill| fill.last_qty.as_decimal()),
                        qty,
                        reported.filled - previous,
                    )
                    .context("private order fill coverage is incomplete")?,
                )
            } else {
                None
            };

            for (index, fill) in group.iter().enumerate() {
                if confirmed.as_ref().is_some_and(|selected| selected[index]) {
                    supported.push(fill.clone());
                    continue;
                }
                let qty = fill.last_qty.as_decimal();
                gap.quantity = gap
                    .quantity
                    .checked_add(qty)
                    .context("deferred fill count overflow")?;
                gap.fills.push(fill.clone());
            }
        }

        if observed_through_report < reported.filled {
            // Keep the shortfall bound at the earlier report while retaining the later trades
            gap.reason = GapReason::MissingFills;
            let missing = reported.filled - observed_through_report;
            gap.missing_qty =
                if reports::direction(source.book_side, source.outcome_side)? == OrderSide::Buy {
                    missing
                } else {
                    -missing
                };
        } else if let Some((last, earlier)) = gap.fills.split_last() {
            gap.retry_from = earlier.first().unwrap_or(last).ts_event;
            gap.required = Coverage {
                through: last.ts_event.max(reported.through),
                filled: required.max(reported.filled),
            };
        }
        Ok((supported, gap))
    }

    /// Plans the order and fill events one venue order requires.
    ///
    /// Returns `Ok(None)` when the venue record is already covered. The plan is not emitted until
    /// [`Self::apply_plans`].
    ///
    /// Owned limit orders retain independently valid fills with an unmapped type or status.
    /// These plans keep recovery unresolved. Fills that require unconfirmed quantity wait for
    /// authoritative order terms.
    ///
    /// # Errors
    ///
    /// Returns an error if identity, counts, prices, or timestamps are inconsistent, an external
    /// order has an unmapped classification, or fills require unconfirmed order quantity.
    pub fn plan_order(
        &self,
        source: &VenueOrder,
        fills: &[FillReport],
        instrument: &BinaryOption,
        emitter: &ExecutionEventEmitter,
        ts_init: UnixNanos,
    ) -> anyhow::Result<Option<OrderPlan>> {
        let order = self
            .recovery_order(source, instrument, emitter, ts_init)?
            .context("external Kalshi order lacks recoverable quantity")?;
        self.plan_recovered_order(
            source, fills, instrument, emitter, ts_init, order, None, false,
        )
    }

    #[expect(clippy::too_many_arguments)]
    pub(super) fn plan_recovered_order(
        &self,
        source: &VenueOrder,
        fills: &[FillReport],
        instrument: &BinaryOption,
        emitter: &ExecutionEventEmitter,
        ts_init: UnixNanos,
        mut order: OrderAny,
        deferred_qty: Option<Decimal>,
        missing_fills: bool,
    ) -> anyhow::Result<Option<OrderPlan>> {
        let context = OrderContext::from(&order);
        let mapped =
            source.order_type == VenueOrderType::Limit && source.status != VenueStatus::Unknown;

        if !mapped {
            log::warn!(
                "Observed unmapped Kalshi order classification, order_id={}, ticker={}, type={:?}, status={:?}",
                source.order_id,
                source.ticker,
                source.order_type,
                source.status
            );
            anyhow::ensure!(
                !order.strategy_id().is_external(),
                "unmapped external Kalshi order classification"
            );
        }

        let id = context.identity.client_order_id;
        let venue_id = VenueOrderId::new_checked(&source.order_id)?;
        let ts_accepted = timestamp(&source.created_time)?;
        let ts_last = timestamp(&source.last_update_time)?;
        anyhow::ensure!(
            ts_last >= ts_accepted,
            "private order timestamps out of sequence"
        );
        anyhow::ensure!(
            context.identity.instrument_id == instrument.id
                && order
                    .account_id()
                    .is_none_or(|id| id == emitter.account_id())
                && (source.order_type == VenueOrderType::Limit
                    || matches!(source.order_type, VenueOrderType::Other(_)))
                && context.identity.order_type == OrderType::Limit
                && reports::direction(source.book_side, source.outcome_side)?
                    == context.identity.order_side,
            "private order identity or direction mismatch"
        );
        reports::complementary(source.yes_price_dollars, source.no_price_dollars)?;
        anyhow::ensure!(
            source.fill_count_fp.0 >= Decimal::ZERO && source.remaining_count_fp.0 >= Decimal::ZERO,
            "negative private order count"
        );
        anyhow::ensure!(
            source.status != VenueStatus::Executed
                || source.remaining_count_fp.0.is_zero() && source.fill_count_fp.0 > Decimal::ZERO,
            "invalid executed order counts"
        );

        if self.order_is_stale(source, fills, &order, ts_last) {
            return Ok(None);
        }

        let partial = missing_fills || deferred_qty.is_some_and(|qty| qty > Decimal::ZERO);
        let cached_ahead =
            deferred_qty.is_some() && order.filled_qty().as_decimal() > source.fill_count_fp.0;
        let held = partial
            || cached_ahead
            || source.status == VenueStatus::Canceled
                && self.order_awaits_fills(id, venue_id, source, fills);
        self.check_settled_order(source, fills, &order, instrument.id)?;

        let original = order.clone();
        let mut before = Vec::new();
        let mut fresh = Vec::new();
        let mut after = Vec::new();

        if !order.is_closed() && order.venue_order_id().is_none() {
            let accepted = OrderAccepted::new(
                order.trader_id(),
                order.strategy_id(),
                instrument.id,
                id,
                venue_id,
                emitter.account_id(),
                UUID4::new(),
                ts_accepted,
                ts_init,
                false,
            );

            let event = OrderEventAny::Accepted(accepted);
            order.apply(event.clone())?;
            before.push(event);
        }

        let terms = self.recovery_terms(&order, source, instrument, ts_last, mapped)?;

        if !cached_ahead
            && let Some((quantity, price)) = terms
            && !(partial && quantity < order.quantity())
        {
            let update = OrderUpdated::new(
                order.trader_id(),
                order.strategy_id(),
                instrument.id,
                id,
                quantity,
                UUID4::new(),
                ts_last,
                ts_init,
                true,
                Some(venue_id),
                Some(emitter.account_id()),
                Some(price),
                None,
                None,
                false,
            );

            let event = OrderEventAny::Updated(update);
            order.apply(event.clone())?;
            before.push(event);
        }

        let before_status = order.status();
        let before_filled = order.filled_qty();

        for fill in fills {
            let emitted = self.check_emitted_fill(fill)?;
            if self.fill_accounted(id, fill.trade_id) {
                continue;
            }

            anyhow::ensure!(
                fill.instrument_id == instrument.id
                    && fill.account_id == emitter.account_id()
                    && fill.venue_order_id == venue_id
                    && fill.order_side == context.identity.order_side
                    && fill.commission.currency == Currency::USD()
                    && fill.commission.as_decimal() >= Decimal::ZERO
                    && (fill.ts_event >= ts_accepted
                        || emitted
                            && u64::from(fill.ts_event) / 1_000_000_000
                                == u64::from(ts_accepted) / 1_000_000_000)
                    && (fill.ts_event <= ts_last
                        || deferred_qty.is_some() && order.trade_ids().contains(&&fill.trade_id)),
                "private fill identity or fee mismatch"
            );

            if order.trade_ids().contains(&&fill.trade_id) {
                fresh.push((None, fill.clone()));
                continue;
            }

            let event = OrderEventAny::Filled(fill_event(&order, fill, ts_init));
            order.apply(event.clone())?;
            // A report can be returned to a caller without ever reaching the engine
            let observed = !order.strategy_id().is_external()
                && self
                    .barrier
                    .lock()
                    .expect("settlement barrier lock")
                    .fill_observed(venue_id, fill.trade_id);
            fresh.push(((!observed).then_some(event), fill.clone()));
        }

        let filled = order.filled_qty().as_decimal();
        let missing = source
            .fill_count_fp
            .0
            .checked_sub(filled)
            .context("private order fill difference overflow")?;
        anyhow::ensure!(
            missing.is_zero()
                || missing > Decimal::ZERO
                    && (missing_fills || deferred_qty.is_some_and(|qty| missing <= qty))
                || cached_ahead && order.filled_qty() == original.filled_qty(),
            "private order fill coverage is incomplete"
        );

        if mapped
            && source.status == VenueStatus::Canceled
            && !held
            && self.order_is_current(&order, source, ts_last)
        {
            let canceled = OrderCanceled::new(
                order.trader_id(),
                order.strategy_id(),
                instrument.id,
                id,
                UUID4::new(),
                ts_last,
                ts_init,
                false,
                Some(venue_id),
                Some(emitter.account_id()),
                None,
            );

            let event = OrderEventAny::Canceled(canceled);
            order.apply(event.clone())?;
            after.push(event);
        }

        let external = if order.strategy_id().is_external() && !cached_ahead {
            // Report the order and quantity supported by the fills applied so far
            let open = (held && !order.is_closed()).then(|| VenueOrder {
                status: VenueStatus::Resting,
                fill_count_fp: FixedPoint(filled),
                remaining_count_fp: FixedPoint(order.leaves_qty().as_decimal()),
                ..source.clone()
            });

            Some(
                reports::order(
                    open.as_ref().unwrap_or(source),
                    instrument,
                    emitter.account_id(),
                    Some(&order),
                    ts_init,
                )?
                .context("external Kalshi order metadata is incomplete")?,
            )
        } else {
            None
        };

        let external_before = external
            .as_ref()
            .filter(|_| !before.is_empty())
            .map(|report| {
                let mut report = report.clone();
                report.order_status = before_status;
                report.filled_qty = before_filled;
                report
            });

        Ok(Some(OrderPlan {
            original,
            result: order,
            venue_id,
            before,
            fresh,
            after,
            external,
            external_before,
            source_ts: ts_last,
            mapped,
        }))
    }

    fn recovery_terms(
        &self,
        order: &OrderAny,
        source: &VenueOrder,
        instrument: &BinaryOption,
        ts_last: UnixNanos,
        mapped: bool,
    ) -> anyhow::Result<Option<(Quantity, Price)>> {
        reports::quantity(source.fill_count_fp, instrument.size_precision)?;
        reports::quantity(source.remaining_count_fp, instrument.size_precision)?;
        let qty = source
            .fill_count_fp
            .0
            .checked_add(source.remaining_count_fp.0)
            .context("private order count overflow")?;
        let price =
            crate::data::parse::price(source.yes_price_dollars, instrument.price_precision)?;

        let (qty, price) = if mapped {
            (qty, price)
        } else {
            let known_qty = order.quantity().as_decimal();

            let increase_pending =
                order.has_pending_update_command() || self.has_dispatched_increase(order);

            anyhow::ensure!(
                source.remaining_count_fp.0 > Decimal::ZERO
                    || source.fill_count_fp.0 <= known_qty
                        && !(increase_pending && source.fill_count_fp.0 == known_qty),
                "Kalshi fills require authoritative order quantity"
            );

            let qty = if source.remaining_count_fp.0 > Decimal::ZERO {
                qty.max(known_qty)
            } else {
                known_qty
            };

            anyhow::ensure!(
                qty == known_qty
                    || !order.has_pending_update_command()
                        && !order.has_pending_cancel_command()
                        && !self.mutations.contains_key(&order.client_order_id()),
                "Kalshi fills require authoritative order quantity"
            );

            (qty, order.price().context("owned limit order lacks price")?)
        };

        // #280: a fill may close the order locally before an in-place
        // increase is confirmed. A resting venue source with leaves and a
        // larger quantity is current evidence that reopens it, not stale.
        let reopen = order.status() == OrderStatus::Filled
            && source.status == VenueStatus::Resting
            && source.remaining_count_fp.0 > Decimal::ZERO
            && qty > order.quantity().as_decimal()
            && ts_last >= order.ts_last();
        let none_reason = if mapped && source.status == VenueStatus::Canceled {
            Some("mapped_canceled")
        } else if !self.order_is_current(order, source, ts_last) && !reopen {
            Some("stale_source")
        } else if order.quantity().as_decimal() == qty && order.price() == Some(price) {
            Some("terms_unchanged")
        } else {
            None
        };
        if let Some(reason) = none_reason {
            log::info!(
                "Kalshi recovery decision client_order_id={} recovery_terms=none reason={reason}",
                order.client_order_id()
            );
            return Ok(None);
        }

        let quantity = Quantity::from_decimal_dp(qty, instrument.size_precision)?;
        log::info!(
            "Kalshi recovery decision client_order_id={} recovery_terms=some reason=terms_changed",
            order.client_order_id()
        );
        Ok(Some((quantity, price)))
    }

    fn has_dispatched_increase(&self, order: &OrderAny) -> bool {
        self.mutations
            .get(&order.client_order_id())
            .is_some_and(|pending| {
                pending.dispatched && pending.terms.is_some_and(|(qty, _)| qty > order.quantity())
            })
    }

    pub(super) fn recovery_order(
        &self,
        source: &VenueOrder,
        instrument: &BinaryOption,
        emitter: &ExecutionEventEmitter,
        ts_init: UnixNanos,
    ) -> anyhow::Result<Option<OrderAny>> {
        if let Some(order) = self.source_order(source)? {
            return Ok(Some(order));
        }

        // Resting totals are authoritative from their filled and remaining counts
        if source.fill_count_fp.0.is_zero() && source.status != VenueStatus::Resting {
            return Ok(None);
        }

        let Some(report) = reports::order(source, instrument, emitter.account_id(), None, ts_init)?
        else {
            return Ok(None);
        };

        let client_order_id = report
            .client_order_id
            .unwrap_or_else(|| ClientOrderId::from(report.venue_order_id.as_str()));

        let order_ts_init = if source.fill_count_fp.0.is_zero() {
            ts_init
        } else {
            report.ts_accepted
        };

        let order = LimitOrder::new_checked(
            emitter.trader_id(),
            StrategyId::external(),
            instrument.id,
            client_order_id,
            report.order_side.context("recovered order lacks side")?,
            report.quantity,
            report.price.context("recovered order lacks price")?,
            report.time_in_force,
            report.expire_time,
            report.post_only,
            report.reduce_only,
            false,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            UUID4::new(),
            order_ts_init,
        )?;
        Ok(Some(OrderAny::Limit(order)))
    }

    fn check_settled_order(
        &self,
        source: &VenueOrder,
        fills: &[FillReport],
        order: &OrderAny,
        instrument_id: InstrumentId,
    ) -> anyhow::Result<()> {
        let id = order.client_order_id();

        if self
            .barrier
            .lock()
            .expect("settlement barrier lock")
            .sealed(instrument_id)
            && (source.fill_count_fp.0 > order.filled_qty().as_decimal()
                || fills
                    .iter()
                    .any(|fill| !self.fill_accounted(id, fill.trade_id)))
        {
            self.barrier
                .lock()
                .expect("settlement barrier lock")
                .block();
            anyhow::bail!("unapplied execution evidence after settlement");
        }

        Ok(())
    }

    pub(super) fn report_covered(
        &self,
        id: ClientOrderId,
        trade: Option<TradeId>,
        filled: Decimal,
    ) -> bool {
        self.orders.get(&id).is_some_and(|context| {
            context.order.filled_qty().as_decimal() >= filled
                && trade.is_none_or(|trade| self.accounted_fills.get(&trade) == Some(&id))
        })
    }

    pub(super) fn admit_reports(
        &mut self,
        cache: &Cache,
        orders: &[OrderStatusReport],
        fills: &[FillReport],
        omissions: Option<(&HashSet<VenueOrderId>, UnixNanos)>,
    ) -> anyhow::Result<()> {
        let mut barrier = self.barrier.lock().expect("settlement barrier lock");
        let mut changed = false;

        if let Some((omitted, through)) = omissions {
            self.check_report_omissions(cache, &mut barrier, orders, fills, omitted, through)?;
        }

        for report in orders {
            let received = Self::order_report_received(cache, report);
            let covered = report
                .client_order_id
                .is_some_and(|id| self.report_covered(id, None, report.filled_qty.as_decimal()));

            if !received
                && (cache.instrument_close(&report.instrument_id).is_some()
                    || barrier.sealed(report.instrument_id) && !covered)
            {
                barrier.block();
                anyhow::bail!("unapplied order report after settlement");
            }

            if !received {
                self.start = self.start.min(report.ts_accepted);
                barrier.admit_order(report);
                changed = true;
            }
        }

        for report in fills {
            if omissions.is_some_and(|(omitted, _)| omitted.contains(&report.venue_order_id)) {
                continue;
            }

            if !self.check_fill_report(cache, &mut barrier, report)? {
                barrier.admit_fill(report);
                self.start = self.start.min(report.ts_event);
                changed = true;
            }
        }

        if changed {
            self.session = UUID4::new().to_string();
            self.epoch = None;
            self.recovery_valid = false;
            self.reports_admitted = true;
            barrier.invalidate(&self.session);
        }

        Ok(())
    }

    fn check_report_omissions(
        &self,
        cache: &Cache,
        barrier: &mut SettlementBarrier,
        orders: &[OrderStatusReport],
        fills: &[FillReport],
        omitted: &HashSet<VenueOrderId>,
        through: UnixNanos,
    ) -> anyhow::Result<()> {
        let mut rewinds = false;

        for report in fills {
            let received = self.check_fill_report(cache, barrier, report)?;
            rewinds |= !omitted.contains(&report.venue_order_id)
                && !received
                && report.ts_event <= through;
        }

        // Keep omitted orders outside the private window after admitting retained reports
        anyhow::ensure!(
            !rewinds
                && barrier.recovery_start(self.start, self.start) > through
                && orders.iter().all(|report| report.ts_accepted > through
                    || Self::order_report_received(cache, report)),
            RecoveryContextError::Order
        );
        Ok(())
    }

    fn order_report_received(cache: &Cache, report: &OrderStatusReport) -> bool {
        report
            .client_order_id
            .and_then(|id| cache.order_ref(&id))
            .is_some_and(|order| order.filled_qty() >= report.filled_qty)
    }

    fn check_emitted_fill(&self, report: &FillReport) -> anyhow::Result<bool> {
        let Some(fill) = self
            .notices_fills
            .get(&report.trade_id)
            .and_then(|notice| notice.emitted.as_ref())
        else {
            return Ok(false);
        };
        let rest_ns = u64::from(report.ts_event);
        let ws_ns = u64::from(fill.ts_event);
        let precision = if rest_ns.is_multiple_of(NANOSECONDS_IN_SECOND) {
            NANOSECONDS_IN_SECOND
        } else {
            NANOSECONDS_IN_MILLISECOND
        };
        anyhow::ensure!(
            report
                .client_order_id
                .is_none_or(|id| id == fill.client_order_id)
                && report.venue_order_id == fill.venue_order_id
                && report.instrument_id == fill.instrument_id
                && report.account_id == fill.account_id
                && report.order_side == fill.order_side
                && report.last_qty == fill.last_qty
                && report.last_px == fill.last_px
                && Some(report.commission) == fill.commission
                && report.liquidity_side == fill.liquidity_side
                && rest_ns / precision == ws_ns / precision,
            "REST fill conflicts with the previously emitted WS fill"
        );
        Ok(true)
    }

    fn check_fill_report(
        &self,
        cache: &Cache,
        barrier: &mut SettlementBarrier,
        report: &FillReport,
    ) -> anyhow::Result<bool> {
        if self.check_emitted_fill(report)? {
            return Ok(true);
        }
        let id = report
            .client_order_id
            .or_else(|| cache.client_order_id(&report.venue_order_id).copied());
        let cached_fill = id.and_then(|id| cache.order_ref(&id)).filter(|order| {
            order.venue_order_id() == Some(report.venue_order_id)
                && order.account_id() == Some(report.account_id)
                && order.trade_ids().contains(&&report.trade_id)
        });
        let received = cached_fill.is_some();
        let covered =
            id.is_some_and(|id| self.report_covered(id, Some(report.trade_id), Decimal::ZERO));

        if !received
            && (cache.instrument_close(&report.instrument_id).is_some()
                || barrier.sealed(report.instrument_id) && !covered)
        {
            barrier.block();
            anyhow::bail!("unapplied fill report after settlement");
        }

        if !covered && cached_fill.is_some_and(|order| !order.strategy_id().is_external()) {
            barrier.observe_fill(report.venue_order_id, report.trade_id);
        }
        Ok(received || covered)
    }

    fn order_is_stale(
        &self,
        source: &VenueOrder,
        fills: &[FillReport],
        order: &OrderAny,
        ts_last: UnixNanos,
    ) -> bool {
        if terminal_progress(order, source) {
            return false;
        }

        let id = order.client_order_id();

        let Some(context) = self.orders.get(&id) else {
            return false;
        };

        let source_ts = context.source_ts.max(order.ts_last());

        ts_last < source_ts
            && source.fill_count_fp.0 <= order.filled_qty().as_decimal()
            && fills
                .iter()
                .all(|fill| self.fill_accounted(id, fill.trade_id))
    }

    // A canceled order stays open until REST shows the fills notified for it
    fn order_awaits_fills(
        &self,
        client_id: ClientOrderId,
        venue_id: VenueOrderId,
        source: &VenueOrder,
        fills: &[FillReport],
    ) -> bool {
        self.notices_orders
            .get(&venue_id)
            .is_some_and(|notice| notice.filled > source.fill_count_fp.0)
            || self.notices_fills.iter().any(|(id, notice)| {
                notice.order == Some(venue_id)
                    && !self.fill_accounted(client_id, *id)
                    && fills.iter().all(|fill| fill.trade_id != *id)
            })
    }

    fn order_is_current(&self, order: &OrderAny, source: &VenueOrder, ts_last: UnixNanos) -> bool {
        let source_ts = self
            .orders
            .get(&order.client_order_id())
            .map_or(order.ts_last(), |context| {
                context.source_ts.max(order.ts_last())
            });

        !order.is_closed() && (ts_last >= source_ts || terminal_progress(order, source))
    }

    fn fill_accounted(&self, id: ClientOrderId, trade_id: TradeId) -> bool {
        self.fills.contains(&trade_id) || self.accounted_fills.get(&trade_id) == Some(&id)
    }

    pub(super) fn has_verified_opening(&self, id: InstrumentId) -> bool {
        self.positions.contains_key(&id) && !self.provisional_openings.contains(&id)
    }

    pub(super) fn has_verified_flat_position(&self, id: InstrumentId) -> bool {
        self.positions.get(&id).is_some_and(Decimal::is_zero)
            && !self.provisional_openings.contains(&id)
    }

    pub(super) fn openings(
        &self,
        plans: &[OrderPlan],
        positions: &[MarketPosition],
        settlements: &[Settlement],
        gaps: &PositionGaps,
        deferred_settlements: &HashSet<InstrumentId>,
    ) -> anyhow::Result<PreparedOpenings> {
        let mut openings = PreparedOpenings {
            positions: self.positions.clone(),
            provisional: self.provisional_openings.clone(),
        };
        let mut deltas = HashMap::new();

        for (_, fill) in plans.iter().flat_map(|plan| &plan.fresh) {
            let signed = if fill.order_side == OrderSide::Buy {
                fill.last_qty.as_decimal()
            } else {
                -fill.last_qty.as_decimal()
            };

            let delta: &mut Decimal = deltas.entry(fill.instrument_id).or_insert(Decimal::ZERO);
            *delta = delta
                .checked_add(signed)
                .context("initial position delta overflow")?;
        }

        for position in positions {
            let id = crate::common::parse::parse_instrument_id(&position.ticker)?;
            let delta = deltas.remove(&id).unwrap_or(Decimal::ZERO);
            self.reconcile_opening(
                &mut openings,
                id,
                position.position_fp.0,
                delta,
                gaps,
                timestamp(&Field::Value(position.last_updated_ts))?,
            )?;
        }

        for settlement in settlements {
            let id = &settlement.instrument_id;
            if settlement.net.is_none()
                && deferred_settlements.contains(id)
                && !openings.positions.contains_key(id)
            {
                continue;
            }
            let delta = deltas.remove(id).unwrap_or(Decimal::ZERO);

            if let Some(net) = settlement.net {
                self.reconcile_opening(&mut openings, *id, net, delta, gaps, settlement.ts_event)?;
            } else {
                anyhow::ensure!(
                    openings.positions.contains_key(id),
                    "settlement lacks cached opening authority"
                );
            }
        }

        anyhow::ensure!(deltas.is_empty(), "fills lack explicit position coverage");
        Ok(openings)
    }

    fn reconcile_opening(
        &self,
        openings: &mut PreparedOpenings,
        id: InstrumentId,
        net: Decimal,
        delta: Decimal,
        gaps: &PositionGaps,
        through: UnixNanos,
    ) -> anyhow::Result<()> {
        let opening = net
            .checked_sub(delta)
            .context("initial position overflow")?;

        let prior = self.positions.get(&id);
        if !prior.map_or(opening.is_zero(), |prior| *prior == opening) {
            let expected = prior.copied().unwrap_or_default();
            let difference = opening
                .checked_sub(expected)
                .context("initial position overflow")?;

            if explains_position(gaps, id, difference, through)? {
                if prior.is_none() || !self.positions_ts.contains_key(&id) {
                    openings.provisional.insert(id);
                }
                openings.positions.insert(id, expected);
                return Ok(());
            }

            if !self.has_verified_opening(id) || !self.positions_ts.contains_key(&id) {
                return Err(RecoveryContextError::Position.into());
            }

            anyhow::bail!("position cycle lacks cached opening authority");
        }

        if !gaps.contains_key(&id) {
            openings.provisional.remove(&id);
        }
        openings.positions.insert(id, opening);
        Ok(())
    }

    pub(super) fn check_amendments_logged(
        &self,
        plans: &[OrderPlan],
        pass: Option<(u64, u32)>,
    ) -> anyhow::Result<()> {
        if let Some((pass_id, exchange_index)) = pass {
            let mapped = plans.iter().all(|plan| plan.mapped);
            for (id, pending) in &self.mutations {
                if !pending.dispatched {
                    continue;
                }
                let covered = mapped
                    && plans.iter().any(|plan| {
                        plan.result.client_order_id() == *id
                            && pending.covered(&plan.result, plan.source_ts)
                    });
                let (decision, reason) = if covered {
                    ("covered", "definitive_order_evidence")
                } else if !mapped {
                    ("uncovered", "unmapped_order_classification")
                } else {
                    ("uncovered", "no_definitive_order_evidence")
                };
                log::info!(
                    "Kalshi recovery decision pass_id={pass_id} exchange_index={exchange_index} client_order_id={id} decision={decision} reason={reason}"
                );
            }
        }
        anyhow::ensure!(
            plans.iter().all(|plan| plan.mapped),
            "Kalshi order classification remains unmapped"
        );
        anyhow::ensure!(
            self.mutations.iter().all(|(id, pending)| {
                !pending.dispatched
                    || plans.iter().any(|plan| {
                        plan.result.client_order_id() == *id
                            && pending.covered(&plan.result, plan.source_ts)
                    })
            }),
            "Kalshi change lacks definitive order evidence"
        );
        anyhow::ensure!(
            self.orders.values().all(|context| {
                context.order.status() != OrderStatus::PendingUpdate
                    || plans.iter().any(|plan| {
                        plan.original.client_order_id() == context.order.client_order_id()
                            && plan.result.status() != OrderStatus::PendingUpdate
                    })
            }),
            "uncertain amendment lacks authoritative terms"
        );
        Ok(())
    }

    pub(super) fn check_settlements(
        &self,
        plans: &[OrderPlan],
        settlements: &[Settlement],
        gaps: &PositionGaps,
        deferred: &HashSet<InstrumentId>,
    ) -> anyhow::Result<()> {
        for settlement in settlements {
            let id = settlement.instrument_id;
            self.barrier
                .lock()
                .expect("settlement barrier lock")
                .check_signature(id, settlement.value, settlement.ts_event)?;
            if !deferred.contains(&id) {
                anyhow::ensure!(
                    plans
                        .iter()
                        .filter(|plan| plan.result.instrument_id() == id)
                        .all(|plan| plan.mapped),
                    "settlement has unmapped order evidence"
                );
                anyhow::ensure!(
                    self.orders.values().all(|context| {
                        context.order.is_closed()
                            || context.order.instrument_id() != id
                            || plans.iter().any(|plan| {
                                plan.original.client_order_id() == context.order.client_order_id()
                                    && plan.result.is_closed()
                            })
                    }),
                    "settlement has unresolved orders"
                );
            }
            anyhow::ensure!(
                gaps.get(&id)
                    .and_then(|gap| gap.fills.last_key_value())
                    .is_none_or(|(last, _)| *last <= settlement.ts_event)
                    && self
                        .positions_ts
                        .get(&id)
                        .is_none_or(|last| *last <= settlement.ts_event)
                    && plans.iter().flat_map(|plan| &plan.fresh).all(|(_, fill)| {
                        fill.instrument_id != id || fill.ts_event <= settlement.ts_event
                    }),
                "settlement precedes collected execution evidence"
            );
            anyhow::ensure!(
                (Decimal::ZERO..=Decimal::ONE).contains(&settlement.value),
                "invalid settlement value"
            );
        }

        Ok(())
    }

    pub(super) fn preview(
        &self,
        plans: &[OrderPlan],
        positions: &HashMap<InstrumentId, Decimal>,
        settlements: &[Settlement],
    ) -> anyhow::Result<HashMap<InstrumentId, Decimal>> {
        let mut positions = positions.clone();
        let mut timestamps = self.positions_ts.clone();

        for (_, _, fill) in ordered_fills(plans) {
            apply_fill(&mut positions, fill.instrument_id, &fill)?;
            timestamps
                .entry(fill.instrument_id)
                .and_modify(|ts| *ts = (*ts).max(fill.ts_event))
                .or_insert(fill.ts_event);
        }

        for Settlement {
            instrument_id: id,
            value,
            ts_event: timestamp,
            ..
        } in settlements
        {
            anyhow::ensure!(
                timestamps.get(id).is_none_or(|last| *last <= *timestamp),
                "settlement precedes collected execution evidence"
            );
            apply_settlement(&mut positions, *id, *value)?;
        }

        Ok(positions)
    }

    // A command can change an order after its plan was built; the next pass replans it
    pub(super) fn plan_is_current(&self, plan: &OrderPlan) -> bool {
        self.orders
            .get(&plan.original.client_order_id())
            .is_none_or(|context| context.order.last_event() == plan.original.last_event())
    }

    /// Emits planned order events and applies their fills to private position state.
    ///
    /// # Errors
    ///
    /// Returns an error if an event receiver is closed or a fill lacks opening position evidence.
    pub fn apply_plans(
        &mut self,
        plans: Vec<OrderPlan>,
        emitter: &ExecutionEventEmitter,
    ) -> anyhow::Result<()> {
        let fills = ordered_fills(&plans);

        let mut positions = self.positions.clone();
        for (_, _, fill) in &fills {
            apply_fill(&mut positions, fill.instrument_id, fill)?;
        }

        for plan in &plans {
            self.begin_plan(plan, emitter)?;
        }

        for (index, event, report) in fills {
            let plan = &plans[index];
            let id = plan.original.client_order_id();
            let order = &mut self.orders.get_mut(&id).expect("plan owns context").order;

            if let Some(event) = event {
                if plan.external.is_some() {
                    emitter.try_send_execution_report(ExecutionReport::Fill(Box::new(
                        report.clone(),
                    )))?;
                } else {
                    emitter.try_send_order_event(event.clone())?;
                }
                order.apply(event)?;
            } else if !order.trade_ids().contains(&&report.trade_id) {
                // The engine received this REST report before private recovery
                order.apply(OrderEventAny::Filled(fill_event(
                    order,
                    &report,
                    report.ts_init,
                )))?;
            }

            apply_fill(&mut self.positions, report.instrument_id, &report)?;
            self.accounted_fills.entry(report.trade_id).or_insert(id);
            self.positions_ts
                .entry(report.instrument_id)
                .and_modify(|ts| *ts = (*ts).max(report.ts_event))
                .or_insert(report.ts_event);
            self.fills.add(report.trade_id);

            if plan.external.is_none() {
                self.barrier
                    .lock()
                    .expect("settlement barrier lock")
                    .account_fill(report.trade_id);
            }
        }

        for plan in plans {
            self.finish_plan(plan, emitter)?;
        }

        Ok(())
    }

    fn begin_plan(
        &mut self,
        plan: &OrderPlan,
        emitter: &ExecutionEventEmitter,
    ) -> anyhow::Result<()> {
        let id = plan.original.client_order_id();
        if plan.has_events() {
            self.barrier
                .lock()
                .expect("settlement barrier lock")
                .receipt(&plan.result);
        }

        self.bindings.insert(plan.venue_id, id);
        let source_ts = self
            .orders
            .get(&id)
            .map_or(plan.source_ts, |context| context.source_ts);
        let emitted_venue_ts = self
            .orders
            .get(&id)
            .and_then(|context| context.emitted_venue_ts);
        self.orders.insert(
            id,
            PrivateOrder {
                order: plan.original.clone(),
                source_ts,
                emitted_venue_ts,
            },
        );

        if let Some(report) = &plan.external_before {
            emitter.try_send_execution_report(ExecutionReport::OrderWithFills(
                Box::new(report.clone()),
                Vec::new(),
            ))?;
        }

        for event in &plan.before {
            if plan.external.is_none() {
                emitter.try_send_order_event(event.clone())?;
            }

            self.orders
                .get_mut(&id)
                .expect("plan owns context")
                .order
                .apply(event.clone())?;
        }

        Ok(())
    }

    fn finish_plan(
        &mut self,
        plan: OrderPlan,
        emitter: &ExecutionEventEmitter,
    ) -> anyhow::Result<()> {
        let id = plan.original.client_order_id();
        if plan.mapped
            && self.mutations.get(&id).is_some_and(|pending| {
                pending.dispatched && pending.covered(&plan.result, plan.source_ts)
            })
        {
            self.mutations.remove(&id);
        }

        if let Some(report) = plan.external {
            emitter.try_send_execution_report(ExecutionReport::OrderWithFills(
                Box::new(report),
                Vec::new(),
            ))?;

            for event in plan.after {
                self.orders
                    .get_mut(&id)
                    .expect("plan owns context")
                    .order
                    .apply(event)?;
            }
        } else {
            for event in plan.after {
                emitter.try_send_order_event(event.clone())?;
                self.orders
                    .get_mut(&id)
                    .expect("plan owns context")
                    .order
                    .apply(event)?;
            }
        }

        let context = self.orders.get_mut(&id).expect("plan owns context");
        if plan.mapped {
            context.source_ts = context.source_ts.max(plan.source_ts);
        }

        if plan.mapped
            && plan.result.is_closed()
            && !self.notices_fills.iter().any(|(trade, notice)| {
                notice
                    .emitted
                    .as_ref()
                    .is_some_and(|fill| fill.client_order_id == id)
                    && !self.fill_accounted(id, *trade)
            })
        {
            self.ledger.release(id);
        }

        Ok(())
    }

    pub(super) fn apply_position(
        &mut self,
        report: PositionStatusReport,
        emitter: &ExecutionEventEmitter,
    ) -> anyhow::Result<()> {
        let id = report.instrument_id;
        let timestamp = report.ts_last;
        emitter.try_send_execution_report(ExecutionReport::Position(Box::new(report)))?;
        self.positions_ts
            .entry(id)
            .and_modify(|last| *last = (*last).max(timestamp))
            .or_insert(timestamp);
        Ok(())
    }

    pub(super) fn settle(
        &mut self,
        instrument: &BinaryOption,
        value: Decimal,
        ts_event: UnixNanos,
        ts_init: UnixNanos,
        emitter: &ExecutionEventEmitter,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            value >= Decimal::ZERO && value <= Decimal::ONE,
            "invalid settlement value"
        );
        anyhow::ensure!(
            self.positions_ts
                .get(&instrument.id)
                .is_none_or(|last| *last <= ts_event),
            "settlement precedes collected execution evidence"
        );
        anyhow::ensure!(
            self.orders.values().all(|context| context.order.is_closed()
                || context.order.instrument_id() != instrument.id),
            "settlement has unresolved orders"
        );
        let exposure = self
            .positions
            .get(&instrument.id)
            .copied()
            .unwrap_or(Decimal::ZERO);
        self.barrier
            .lock()
            .expect("settlement barrier lock")
            .prepare(instrument.id, value, ts_event, exposure)?;
        let mut positions = self.positions.clone();
        if !apply_settlement(&mut positions, instrument.id, value)? {
            return Ok(());
        }

        let report = PositionStatusReport::new(
            emitter.account_id(),
            instrument.id,
            PositionSide::Flat,
            Quantity::zero(instrument.size_precision),
            ts_event,
            ts_init,
            None,
            None,
            None,
        );

        emitter.try_send_execution_report(ExecutionReport::Position(Box::new(report)))?;
        self.positions = positions;
        self.positions_ts.insert(instrument.id, ts_event);
        Ok(())
    }
}

fn terminal_progress(order: &OrderAny, source: &VenueOrder) -> bool {
    !order.is_closed()
        && matches!(order.time_in_force(), TimeInForce::Ioc | TimeInForce::Fok)
        && source.client_order_id == order.client_order_id().as_str()
        && matches!(source.status, VenueStatus::Canceled | VenueStatus::Executed)
        && source.fill_count_fp.0 >= order.filled_qty().as_decimal()
}

#[derive(Debug, Default)]
pub(super) struct RecoveryNotices {
    received: bool,
    positions: HashSet<InstrumentId>,
}

impl RecoveryNotices {
    pub(super) fn record(&mut self, message: &KalshiWsMessage) -> anyhow::Result<()> {
        self.received = true;

        if let KalshiWsMessage::MarketPosition(data) = message {
            let ticker = data.msg["market_ticker"]
                .as_str()
                .context("private position notification lacks market identity")?;
            self.positions.insert(parse_instrument_id(ticker)?);
        }

        Ok(())
    }

    pub(super) fn received(&self) -> bool {
        self.received
    }
}

#[derive(Debug, PartialEq, Eq, Deserialize)]
struct RecoveryOrderTerms {
    ticker: String,
    client_order_id: String,
    book_side: BookSide,
    outcome_side: OutcomeSide,
    status: VenueStatus,
    fill_count_fp: FixedPoint,
    remaining_count_fp: FixedPoint,
    yes_price_dollars: FixedPoint,
    last_updated_ts_ms: Option<u64>,
}

impl RecoveryOrderTerms {
    fn covered_by(
        &self,
        order: &VenueOrder,
        confirmed_at: Option<UnixNanos>,
    ) -> anyhow::Result<bool> {
        if order.fill_count_fp.0 < self.fill_count_fp.0
            || self.ticker != order.ticker
            || reports::direction(self.book_side, self.outcome_side)?
                != reports::direction(order.book_side, order.outcome_side)?
        {
            return Ok(false);
        }

        if let Some(confirmed) = confirmed_at
            && timestamp(&order.last_update_time)? > confirmed
        {
            return Ok(true);
        }

        // Kalshi truncates the WebSocket timestamp to milliseconds
        if let Some(updated) = self.last_updated_ts_ms {
            match timestamp(&order.last_update_time)?
                .as_millis()
                .cmp(&updated)
            {
                Ordering::Less => return Ok(false),
                Ordering::Greater => return Ok(true),
                Ordering::Equal => {}
            }
        }

        let has_open_terms = matches!(self.status, VenueStatus::Resting | VenueStatus::Unknown);
        if has_open_terms && matches!(order.status, VenueStatus::Canceled | VenueStatus::Executed) {
            return Ok(order.remaining_count_fp.0.is_zero());
        }

        if self.client_order_id != order.client_order_id {
            return Ok(false);
        }

        if !has_open_terms {
            return Ok(self.status == order.status && self.fill_count_fp == order.fill_count_fp);
        }

        let quantity = self.fill_count_fp.0.checked_add(self.remaining_count_fp.0);
        let order_quantity = order
            .fill_count_fp
            .0
            .checked_add(order.remaining_count_fp.0);

        Ok(
            matches!(order.status, VenueStatus::Resting | VenueStatus::Unknown)
                && self.yes_price_dollars == order.yes_price_dollars
                && quantity.is_some_and(|quantity| Some(quantity) == order_quantity),
        )
    }
}

#[derive(Clone, Debug)]
struct FillNotice {
    instrument: Option<InstrumentId>,
    order: Option<VenueOrderId>,
    client: Option<ClientOrderId>,
    ts_event: UnixNanos,
    sequence: u64,
    conflicted: bool,
    invalid_identity: bool,
    emitted: Option<Box<OrderFilled>>,
    rest_order: Option<VenueOrderId>,
}

#[derive(Debug)]
pub(super) struct StartupCash {
    started_at: UnixNanos,
    latest_fill_ts: UnixNanos,
}

impl StartupCash {
    pub(super) fn new(started_at: UnixNanos) -> Self {
        Self {
            started_at,
            latest_fill_ts: UnixNanos::default(),
        }
    }

    pub(super) fn covers(&self, balance_seconds: u64) -> bool {
        balance_seconds >= self.latest_fill_ts.as_seconds()
    }
}

#[derive(Debug, Default)]
struct OrderNotice {
    instrument: Option<InstrumentId>,
    filled: Decimal,
    updated: Option<UnixNanos>,
    confirmed_at: Option<UnixNanos>,
    partial: PartialOrderNotice,
    terms: Vec<PendingOrderTerms>,
    sequence: u64,
}

#[derive(Clone, Copy, Debug, Default)]
struct PartialOrderNotice {
    updated: Option<UnixNanos>,
    unversioned: bool,
}

impl OrderNotice {
    fn retain_terms(
        &mut self,
        value: &serde_json::Value,
        updated: Option<UnixNanos>,
        required: bool,
    ) -> anyhow::Result<()> {
        let observed = match RecoveryOrderTerms::deserialize(value) {
            Ok(terms) => terms,
            Err(e) => {
                self.retain_partial(updated);

                return if required { Err(e.into()) } else { Ok(()) };
            }
        };

        if let Some(index) = self
            .terms
            .iter()
            .position(|terms| terms.observed == observed)
        {
            // An unversioned repeat can be a new update after an intervening change
            self.terms.remove(index);
        }

        self.terms.push(PendingOrderTerms {
            after_partial: self.partial,
            observed,
            confirmed_at: None,
        });

        Ok(())
    }

    fn retain_partial(&mut self, updated: Option<UnixNanos>) {
        self.partial.updated = self.partial.updated.max(updated);
        self.partial.unversioned |= updated.is_none();
    }

    fn check(&mut self, order: &VenueOrder) -> anyhow::Result<()> {
        let terms = self.check_terms(order);
        anyhow::ensure!(
            order.fill_count_fp.0 >= self.filled,
            "REST order does not yet cover notified fills"
        );

        if let Some(updated) = self.updated {
            anyhow::ensure!(
                timestamp(&order.last_update_time)? >= updated,
                "REST order does not yet cover notified update time"
            );
        }

        terms
    }

    fn check_terms(&mut self, order: &VenueOrder) -> anyhow::Result<()> {
        if self.terms.is_empty() {
            return Ok(());
        }

        let version = matches!(order.last_update_time, Field::Value(_))
            .then(|| timestamp(&order.last_update_time))
            .transpose()?;
        anyhow::ensure!(
            version >= self.confirmed_at,
            "REST order does not yet cover notified update time"
        );

        // A matching row can predate a conflicting earlier notice
        for terms in &mut self.terms {
            if let Some(partial) = terms.after_partial.updated
                && matches!(order.status, VenueStatus::Resting | VenueStatus::Unknown)
            {
                anyhow::ensure!(
                    version.is_some_and(|version| version.as_millis() > partial.as_millis()),
                    "REST order does not yet cover notified order terms"
                );
            }

            anyhow::ensure!(
                terms.observed.covered_by(order, terms.confirmed_at)?,
                "REST order does not yet cover notified order terms"
            );

            // An unversioned gap prevents a match from dating the observed terms
            if !terms.after_partial.unversioned {
                terms.confirmed_at = terms.confirmed_at.or(version);
                self.confirmed_at = self.confirmed_at.max(version);
            }
        }

        Ok(())
    }
}

#[derive(Debug)]
struct PendingOrderTerms {
    observed: RecoveryOrderTerms,
    confirmed_at: Option<UnixNanos>,
    after_partial: PartialOrderNotice,
}

#[derive(Debug, Default)]
pub(super) struct PositionNotice {
    volume: Decimal,
    economics: Option<PositionEconomics>,
    sequence: u64,
}

#[derive(Debug, thiserror::Error)]
pub(super) enum RecoveryContextError {
    #[error(
        "KALSHI_ORDER_CONTEXT_REQUIRED: filled quantity lacks command metadata; restore persisted orders"
    )]
    Order,
    #[error(
        "KALSHI_OPENING_CONTEXT_REQUIRED: position cycle lacks cached opening authority; restore complete cached orders and positions"
    )]
    Position,
}

#[derive(Debug, Deserialize)]
struct PositionEconomics {
    position_fp: FixedPoint,
    realized_pnl_dollars: FixedPoint,
    fees_paid_dollars: FixedPoint,
}

pub(super) struct Settlement {
    pub(super) instrument_id: InstrumentId,
    pub(super) value: Decimal,
    pub(super) ts_event: UnixNanos,
    pub(super) net: Option<Decimal>,
}

#[derive(Clone, Debug)]
pub(super) struct PrivateOrder {
    pub(super) order: OrderAny,
    source_ts: UnixNanos,
    /// Last venue timestamp emitted directly for this order (WS or REST ACK).
    /// Direct emission gate: only a strictly newer venue version emits.
    /// This is the only per-order direct-delivery state the adapter retains.
    pub(super) emitted_venue_ts: Option<UnixNanos>,
}

/// Planned order events for one venue order, before they are emitted.
#[derive(Debug)]
pub struct OrderPlan {
    original: OrderAny,
    result: OrderAny,
    venue_id: VenueOrderId,
    before: Vec<OrderEventAny>,
    fresh: Vec<(Option<OrderEventAny>, FillReport)>,
    after: Vec<OrderEventAny>,
    external: Option<OrderStatusReport>,
    external_before: Option<OrderStatusReport>,
    source_ts: UnixNanos,
    pub(super) mapped: bool,
}

impl OrderPlan {
    fn accounts_for(&self, id: ClientOrderId, trade: TradeId) -> bool {
        self.original.client_order_id() == id
            && self
                .fresh
                .iter()
                .any(|(_, report)| report.trade_id == trade)
    }

    pub(super) fn filled_coverage(&self) -> (VenueOrderId, Decimal) {
        (self.venue_id, self.result.filled_qty().as_decimal())
    }

    pub(super) fn filled_through(&self, through: UnixNanos) -> Decimal {
        filled_through(&self.result, through)
    }

    pub(super) fn fills(&self) -> impl Iterator<Item = &FillReport> {
        self.fresh.iter().map(|(_, fill)| fill)
    }

    pub(super) fn hold_terms(&self) -> (Decimal, Decimal) {
        (
            self.result.leaves_qty().as_decimal(),
            self.result
                .price()
                .expect("planned order is a limit order")
                .as_decimal(),
        )
    }

    pub(super) fn is_open(&self) -> bool {
        !self.result.is_closed()
    }

    pub(super) fn has_events(&self) -> bool {
        !self.before.is_empty() || !self.fresh.is_empty() || !self.after.is_empty()
    }
}

pub(super) fn filled_through(order: &OrderAny, through: UnixNanos) -> Decimal {
    order
        .events_ref()
        .iter()
        .filter_map(|event| match event {
            OrderEventAny::Filled(fill) if fill.ts_event <= through => {
                Some(fill.last_qty.as_decimal())
            }
            _ => None,
        })
        .sum()
}

/// Terms (quantity, price) carried by a WS `UserOrder` frame, from the
/// `RecoveryOrderTerms` retained for that venue version (#276). The quantity
/// is the venue total (filled + remaining), the price the confirmed
/// `yes_price_dollars`; the same computation as `recovery_terms` (without
/// its recovery-only quantity clamping).
fn direct_terms(
    terms: &RecoveryOrderTerms,
    instrument: &BinaryOption,
) -> anyhow::Result<(Quantity, Price)> {
    reports::quantity(terms.fill_count_fp, instrument.size_precision)?;
    reports::quantity(terms.remaining_count_fp, instrument.size_precision)?;
    let total = terms
        .fill_count_fp
        .0
        .checked_add(terms.remaining_count_fp.0)
        .context("private order count overflow")?;
    let price = crate::data::parse::price(terms.yes_price_dollars, instrument.price_precision)?;
    let quantity = Quantity::from_decimal_dp(total, instrument.size_precision)?;
    Ok((quantity, price))
}

fn fill_event(order: &OrderAny, fill: &FillReport, ts_init: UnixNanos) -> OrderFilled {
    OrderFilled::new(
        order.trader_id(),
        order.strategy_id(),
        fill.instrument_id,
        order.client_order_id(),
        fill.venue_order_id,
        fill.account_id,
        fill.trade_id,
        fill.order_side,
        order.order_type(),
        fill.last_qty,
        fill.last_px,
        Currency::USD(),
        fill.liquidity_side,
        UUID4::new(),
        fill.ts_event,
        ts_init,
        false,
        None,
        Some(fill.commission),
        None,
    )
}

fn ordered_fills(plans: &[OrderPlan]) -> Vec<(usize, Option<OrderEventAny>, FillReport)> {
    let mut fills = Vec::new();

    for (index, plan) in plans.iter().enumerate() {
        for (event, report) in &plan.fresh {
            fills.push((index, event.clone(), report.clone()));
        }
    }

    fills.sort_by(|a, b| {
        a.2.ts_event
            .cmp(&b.2.ts_event)
            .then_with(|| a.2.trade_id.cmp(&b.2.trade_id))
    });

    fills
}

fn apply_settlement(
    positions: &mut HashMap<InstrumentId, Decimal>,
    id: InstrumentId,
    value: Decimal,
) -> anyhow::Result<bool> {
    anyhow::ensure!(
        value >= Decimal::ZERO && value <= Decimal::ONE,
        "invalid settlement value"
    );
    let net = positions
        .get(&id)
        .copied()
        .context("settlement lacks opening exposure")?;

    if net.is_zero() {
        return Ok(false);
    }

    positions.insert(id, Decimal::ZERO);
    Ok(true)
}

fn apply_fill(
    positions: &mut HashMap<InstrumentId, Decimal>,
    instrument_id: InstrumentId,
    fill: &FillReport,
) -> anyhow::Result<()> {
    let net = positions
        .get(&instrument_id)
        .copied()
        .context("fill lacks opening position authority")?;

    let signed = if fill.order_side == OrderSide::Buy {
        fill.last_qty.as_decimal()
    } else {
        -fill.last_qty.as_decimal()
    };

    let next = net
        .checked_add(signed)
        .context("private position overflow")?;
    positions.insert(instrument_id, next);
    Ok(())
}

#[cfg(test)]
mod tests {
    use nautilus_common::messages::{DataEvent, ExecutionEvent, execution::CancelOrder};
    use nautilus_model::{
        data::{Data, InstrumentClose},
        enums::{
            AccountType, InstrumentCloseType, LiquiditySide, OrderStatus, OrderType, TimeInForce,
        },
        events::{OrderModifyDenied, OrderPendingCancel, OrderPendingUpdate, OrderSubmitted},
        identifiers::{AccountId, StrategyId},
        orders::builder::OrderTestBuilder,
        types::{Money, Price},
    };
    use rstest::rstest;
    use serde_json::Value;

    use super::*;
    use crate::{
        execution::{account::ReservationId, gap::PositionGap},
        http::{
            models::{BookSide, Event, Field, Fill, FixedPoint, Market, OutcomeSide},
            parse::parse_instrument,
        },
        websocket::messages::KalshiDataMessage,
    };

    impl PrivateState {
        pub(in crate::execution) fn notice(
            &mut self,
            message: &KalshiWsMessage,
            require_order_terms: bool,
        ) -> anyhow::Result<()> {
            self.invalidate();
            self.record_notice(message, require_order_terms)
        }

        fn check_amendments(&self, plans: &[OrderPlan]) -> anyhow::Result<()> {
            self.check_amendments_logged(plans, None)
        }
    }

    fn instrument() -> BinaryOption {
        let f: Value =
            serde_json::from_str(include_str!("../../test_data/instruments.json")).unwrap();
        let market: Market =
            serde_json::from_value(f["definitions"]["live"]["market"].clone()).unwrap();
        let event: Event =
            serde_json::from_value(f["definitions"]["live"]["event"].clone()).unwrap();
        parse_instrument(&market, &event, UnixNanos::from(1)).unwrap()
    }

    fn source(instrument: &BinaryOption, side: OrderSide) -> VenueOrder {
        let f: Value =
            serde_json::from_str(include_str!("../../test_data/rest_responses.json")).unwrap();
        let mut source: VenueOrder = serde_json::from_value(f["order"]["order"].clone()).unwrap();
        source.ticker = instrument.id.symbol.to_string();

        source.book_side = if side == OrderSide::Buy {
            BookSide::Bid
        } else {
            BookSide::Ask
        };

        source.outcome_side = if side == OrderSide::Buy {
            OutcomeSide::Yes
        } else {
            OutcomeSide::No
        };

        source.yes_price_dollars = FixedPoint(Decimal::new(6001, 4));
        source.no_price_dollars = FixedPoint(Decimal::new(3999, 4));
        source.fill_count_fp = FixedPoint(Decimal::new(75, 2));
        source.remaining_count_fp = FixedPoint(Decimal::new(125, 2));
        source.initial_count_fp = FixedPoint(Decimal::from(2));
        source.expiration_time = Field::Null;
        source
    }

    fn report(source: &VenueOrder, instrument: &BinaryOption, account_id: AccountId) -> FillReport {
        let f: Value =
            serde_json::from_str(include_str!("../../test_data/rest_responses.json")).unwrap();
        let mut fill: Fill = serde_json::from_value(f["fills"]["fills"][0].clone()).unwrap();
        fill.order_id = source.order_id.clone();
        fill.ticker = source.ticker.clone();
        fill.market_ticker = source.ticker.clone();
        fill.book_side = source.book_side;
        fill.outcome_side = source.outcome_side;
        fill.yes_price_dollars = source.yes_price_dollars;
        fill.no_price_dollars = source.no_price_dollars;
        fill.count_fp = source.fill_count_fp;
        reports::fill(&fill, instrument, account_id, source, UnixNanos::from(543)).unwrap()
    }

    fn submitted(instrument: &BinaryOption, side: OrderSide, client_id: &str) -> OrderAny {
        let mut order = OrderTestBuilder::new(OrderType::Limit)
            .instrument_id(instrument.id)
            .client_order_id(ClientOrderId::from(client_id))
            .side(side)
            .quantity(Quantity::from("2.00"))
            .price(Price::from("0.600000"))
            .time_in_force(TimeInForce::Gtc)
            .build();

        let submitted = OrderSubmitted::new(
            order.trader_id(),
            order.strategy_id(),
            instrument.id,
            order.client_order_id(),
            AccountId::from("KALSHI-007"),
            UUID4::new(),
            UnixNanos::from(1),
            UnixNanos::from(2),
        );

        order.apply(OrderEventAny::Submitted(submitted)).unwrap();
        order
    }

    fn state(order: OrderAny, instrument: &BinaryOption) -> PrivateState {
        let mut state = PrivateState::new();
        state.restore(order);
        state.positions.insert(instrument.id, Decimal::ZERO);
        state
            .ledger
            .refresh(Decimal::new(1_000_001, 4), HashMap::new())
            .unwrap();
        state
    }

    fn emitter() -> (
        ExecutionEventEmitter,
        tokio::sync::mpsc::UnboundedReceiver<ExecutionEvent>,
    ) {
        let (sender, receiver) = tokio::sync::mpsc::unbounded_channel();

        let mut emitter = ExecutionEventEmitter::new(
            get_atomic_clock_realtime(),
            "TRADER-001".into(),
            AccountId::from("KALSHI-007"),
            AccountType::Cash,
            Some(Currency::USD()),
        );

        emitter.set_sender(sender);
        (emitter, receiver)
    }

    fn bound_buy(instrument: &BinaryOption, source: &VenueOrder) -> OrderAny {
        let mut order = submitted(instrument, OrderSide::Buy, &source.client_order_id);
        let accepted = timestamp(&source.created_time).unwrap();
        let event = OrderAccepted::new(
            order.trader_id(),
            order.strategy_id(),
            instrument.id,
            order.client_order_id(),
            VenueOrderId::from(source.order_id.as_str()),
            order.account_id().unwrap(),
            UUID4::new(),
            accepted,
            accepted,
            false,
        );
        order.apply(OrderEventAny::Accepted(event)).unwrap();
        order
    }

    fn buy_fill_notice(source: &VenueOrder, qty: &str, trade: TradeId, ts_ms: u64) -> Value {
        serde_json::json!({
            "trade_id": trade.as_str(), "order_id": source.order_id,
            "client_order_id": source.client_order_id, "market_ticker": source.ticker,
            "exchange_index": 3, "subaccount": 0, "book_side": "bid", "outcome_side": "yes",
            "count_fp": qty, "yes_price_dollars": "0.50", "fee_cost": "0.01", "is_taker": true,
            "ts_ms": ts_ms,
        })
    }

    // #280 tests-as-spec: a valid subaccount WS fill is venue evidence, not a
    // hint to be confirmed by REST. It must emit OrderFilled synchronously
    // through ExecutionEventEmitter -> ExecutionEngine -> Cache/OrderManager
    // -> on_order_filled. Only identity/scope/duplicate/stale-connection
    // checks may stop it; settlement, pending-report, pending-update,
    // acceptance-lag, overfill, and fill-timestamp state must not hold it.
    fn fill_280_setup() -> (
        BinaryOption,
        VenueOrder,
        PrivateState,
        ExecutionEventEmitter,
        tokio::sync::mpsc::UnboundedReceiver<ExecutionEvent>,
        ClientOrderId,
        UnixNanos,
        u64,
    ) {
        let instrument = instrument();
        let source = source(&instrument, OrderSide::Buy);
        let order = bound_buy(&instrument, &source);
        let id = order.client_order_id();
        let accepted = order.ts_accepted().unwrap();
        let now_ms = accepted.as_u64() / 1_000_000 + 4;
        let ts = UnixNanos::from(now_ms * 1_000_000);
        let (emitter, output) = emitter();
        let state = state(order, &instrument);
        (instrument, source, state, emitter, output, id, ts, now_ms)
    }

    fn emit_280(
        state: &mut PrivateState,
        source: &VenueOrder,
        instrument: &BinaryOption,
        emitter: &ExecutionEventEmitter,
        qty: &str,
        trade: &str,
        ts_ms: u64,
        ts: UnixNanos,
    ) -> anyhow::Result<()> {
        let value = buy_fill_notice(source, qty, TradeId::from(trade), ts_ms);
        state.notice_fill(&value)?;
        let wire = reports::WsFill::deserialize(&value)?;
        state.emit_ws_fill(&wire, instrument, emitter, ts)
    }

    fn drain_280_fills(
        output: &mut tokio::sync::mpsc::UnboundedReceiver<ExecutionEvent>,
    ) -> Vec<nautilus_model::events::OrderFilled> {
        std::iter::from_fn(|| output.try_recv().ok())
            .filter_map(|event| match event {
                ExecutionEvent::Order(OrderEventAny::Filled(fill)) => Some(fill),
                _ => None,
            })
            .collect()
    }

    #[test]
    fn ws_fill_280_valid_fill_emits_immediately() {
        let (instrument, source, mut state, emitter, mut output, id, ts, now_ms) = fill_280_setup();
        emit_280(
            &mut state,
            &source,
            &instrument,
            &emitter,
            "1.00",
            "fill-280-valid",
            now_ms,
            ts,
        )
        .unwrap();
        let fills = drain_280_fills(&mut output);
        assert_eq!(fills.len(), 1);
        assert_eq!(fills[0].client_order_id, id);
        assert!(!fills[0].reconciliation);
    }

    #[test]
    fn ws_fill_280_pending_increase_full_fill_emits_immediately() {
        let (instrument, source, mut state, emitter, mut output, id, ts, now_ms) = fill_280_setup();
        state.mutations.insert(
            id,
            PendingMutation {
                command_id: UUID4::new(),
                started: ts,
                dispatched: true,
                acknowledgement: None,
                terms: Some((Quantity::from("3.00"), Price::from("0.60"))),
            },
        );
        emit_280(
            &mut state,
            &source,
            &instrument,
            &emitter,
            "2.00",
            "fill-280-increase",
            now_ms,
            ts,
        )
        .unwrap();
        assert_eq!(
            drain_280_fills(&mut output).len(),
            1,
            "pending increase must not hold a venue fill"
        );
    }

    #[test]
    fn ws_fill_280_restored_pending_update_full_fill_emits_immediately() {
        let instrument = instrument();
        let source = source(&instrument, OrderSide::Buy);
        let mut order = bound_buy(&instrument, &source);
        let id = order.client_order_id();
        let accepted = order.ts_accepted().unwrap();
        order
            .apply(OrderEventAny::PendingUpdate(OrderPendingUpdate::new(
                order.trader_id(),
                order.strategy_id(),
                instrument.id,
                id,
                order.account_id(),
                UUID4::new(),
                accepted,
                accepted,
                false,
                order.venue_order_id(),
            )))
            .unwrap();
        let now_ms = accepted.as_u64() / 1_000_000 + 4;
        let ts = UnixNanos::from(now_ms * 1_000_000);
        let (emitter, mut output) = emitter();
        let mut state = state(order, &instrument);
        emit_280(
            &mut state,
            &source,
            &instrument,
            &emitter,
            "2.00",
            "fill-280-restored",
            now_ms,
            ts,
        )
        .unwrap();
        assert_eq!(
            drain_280_fills(&mut output).len(),
            1,
            "restored pending update must not hold a venue fill"
        );
    }

    #[test]
    fn ws_fill_280_blocked_settlement_barrier_emits_immediately() {
        let (instrument, source, mut state, emitter, mut output, _id, ts, now_ms) =
            fill_280_setup();
        state.barrier.lock().unwrap().block();
        emit_280(
            &mut state,
            &source,
            &instrument,
            &emitter,
            "1.00",
            "fill-280-blocked",
            now_ms,
            ts,
        )
        .unwrap();
        assert_eq!(
            drain_280_fills(&mut output).len(),
            1,
            "settlement barrier must not gate live fills"
        );
    }

    #[test]
    fn ws_fill_280_sealed_settlement_barrier_emits_immediately() {
        let (instrument, source, mut state, emitter, mut output, _id, ts, now_ms) =
            fill_280_setup();
        state
            .barrier
            .lock()
            .unwrap()
            .prepare(instrument.id, Decimal::ZERO, ts, Decimal::ONE)
            .unwrap();
        emit_280(
            &mut state,
            &source,
            &instrument,
            &emitter,
            "1.00",
            "fill-280-sealed",
            now_ms,
            ts,
        )
        .unwrap();
        assert_eq!(
            drain_280_fills(&mut output).len(),
            1,
            "sealed settlement state must receipt, not hold, a live fill"
        );
    }

    #[test]
    fn ws_fill_280_pending_rest_report_does_not_hold_ws_fill() {
        let (instrument, source, mut state, emitter, mut output, _id, ts, now_ms) =
            fill_280_setup();
        let mut pending = report(&source, &instrument, emitter.account_id());
        pending.trade_id = TradeId::from("fill-280-pending-report");
        pending.last_qty = Quantity::from("1.00");
        let cache = Cache::default();
        state
            .admit_reports(&cache, &[], std::slice::from_ref(&pending), None)
            .unwrap();
        emit_280(
            &mut state,
            &source,
            &instrument,
            &emitter,
            "1.00",
            "fill-280-pending-report",
            now_ms,
            ts,
        )
        .unwrap();
        assert_eq!(
            drain_280_fills(&mut output).len(),
            1,
            "an admitted REST report must not delay the same WS fill; later accounting must dedupe"
        );
    }

    #[test]
    fn ws_fill_280_submitted_order_synthesizes_acceptance_then_fill() {
        let instrument = instrument();
        let source = source(&instrument, OrderSide::Buy);
        let order = submitted(&instrument, OrderSide::Buy, &source.client_order_id);
        let id = order.client_order_id();
        let (emitter, mut output) = emitter();
        let mut state = state(order, &instrument);
        state
            .bindings
            .insert(VenueOrderId::from(source.order_id.as_str()), id);
        let accepted_ms = timestamp(&source.created_time).unwrap().as_u64() / 1_000_000;
        let now_ms = accepted_ms + 4;
        let ts = UnixNanos::from(now_ms * 1_000_000);
        emit_280(
            &mut state,
            &source,
            &instrument,
            &emitter,
            "1.00",
            "fill-280-submitted",
            now_ms,
            ts,
        )
        .unwrap();
        let events: Vec<_> = std::iter::from_fn(|| output.try_recv().ok()).collect();
        assert!(
            matches!(
                events.first(),
                Some(ExecutionEvent::Order(OrderEventAny::Accepted(_)))
            ),
            "venue fill implies acceptance; emit OrderAccepted first: {events:?}"
        );
        assert!(
            matches!(
                events.get(1),
                Some(ExecutionEvent::Order(OrderEventAny::Filled(_)))
            ),
            "fill must follow synthesized acceptance immediately: {events:?}"
        );
    }

    #[test]
    fn ws_fill_280_overfill_bumps_quantity_then_emits() {
        let (instrument, source, mut state, emitter, mut output, id, ts, now_ms) = fill_280_setup();
        emit_280(
            &mut state,
            &source,
            &instrument,
            &emitter,
            "3.00",
            "fill-280-overfill",
            now_ms,
            ts,
        )
        .unwrap();
        let events: Vec<_> = std::iter::from_fn(|| output.try_recv().ok()).collect();
        assert!(
            matches!(
                events.first(),
                Some(ExecutionEvent::Order(OrderEventAny::Updated(_)))
            ),
            "overfill must first raise quantity like Polymarket buy_overfill_bump: {events:?}"
        );
        assert!(
            matches!(
                events.get(1),
                Some(ExecutionEvent::Order(OrderEventAny::Filled(_)))
            ),
            "overfill must then emit OrderFilled: {events:?}"
        );
        assert_eq!(state.orders[&id].order.filled_qty(), Quantity::from("3.00"));
    }

    #[test]
    fn ws_fill_280_fill_timestamp_before_acceptance_emits() {
        let (instrument, source, mut state, emitter, mut output, _id, ts, now_ms) =
            fill_280_setup();
        emit_280(
            &mut state,
            &source,
            &instrument,
            &emitter,
            "1.00",
            "fill-280-early-ts",
            now_ms - 10,
            ts,
        )
        .unwrap();
        assert_eq!(
            drain_280_fills(&mut output).len(),
            1,
            "venue fill timestamp ordering must not hold the fill for REST"
        );
    }

    #[test]
    fn ws_fill_280_duplicate_replay_emits_once() {
        let (instrument, source, mut state, emitter, mut output, _id, ts, now_ms) =
            fill_280_setup();
        emit_280(
            &mut state,
            &source,
            &instrument,
            &emitter,
            "1.00",
            "fill-280-duplicate",
            now_ms,
            ts,
        )
        .unwrap();
        emit_280(
            &mut state,
            &source,
            &instrument,
            &emitter,
            "1.00",
            "fill-280-duplicate",
            now_ms,
            ts,
        )
        .unwrap();
        assert_eq!(drain_280_fills(&mut output).len(), 1);
    }

    #[test]
    fn ws_fill_280_conflicting_client_identity_emits_nothing() {
        let (instrument, mut source, mut state, emitter, mut output, _id, ts, now_ms) =
            fill_280_setup();
        source.client_order_id = "foreign-client".into();
        emit_280(
            &mut state,
            &source,
            &instrument,
            &emitter,
            "1.00",
            "fill-280-foreign",
            now_ms,
            ts,
        )
        .unwrap();
        assert!(
            drain_280_fills(&mut output).is_empty(),
            "identity conflict is a justified gate; release only on matching identity/reconciliation"
        );
    }

    // Spec correction (#280): unconfirmed increase terms no longer defer a
    // venue fill, even when it exhausts the old leaves. The fill emits
    // immediately; later REST planning reconciles the confirmed terms and
    // must not emit the fill a second time.
    #[rstest]
    #[case::exhausts_old_leaves("2.00", false)]
    #[case::leaves_order_open("1.00", false)]
    #[case::restored_pending_update("2.00", true)]
    fn ws_fill_emits_immediately_with_unconfirmed_terms_and_rest_reconciles(
        #[case] qty: &str,
        #[case] restored: bool,
    ) {
        let instrument = instrument();
        let mut source = source(&instrument, OrderSide::Buy);
        let (emitter, mut output) = emitter();
        let mut order = bound_buy(&instrument, &source);
        let id = order.client_order_id();
        let accepted = order.ts_accepted().unwrap();

        if restored {
            let pending = OrderPendingUpdate::new(
                order.trader_id(),
                order.strategy_id(),
                instrument.id,
                id,
                order.account_id(),
                UUID4::new(),
                accepted,
                accepted,
                false,
                order.venue_order_id(),
            );
            order.apply(OrderEventAny::PendingUpdate(pending)).unwrap();
        }

        let mut state = state(order, &instrument);

        if !restored {
            state.mutations.insert(
                id,
                PendingMutation {
                    command_id: UUID4::new(),
                    started: accepted,
                    dispatched: true,
                    acknowledgement: None,
                    terms: Some((Quantity::from("3.00"), Price::from("0.60"))),
                },
            );
        }

        let trade = TradeId::from("increase-fill");
        let now_ms = accepted.as_u64() / 1_000_000 + 4;
        let ts = UnixNanos::from(now_ms * 1_000_000);
        let value = buy_fill_notice(&source, qty, trade, now_ms);
        let wire = reports::WsFill::deserialize(&value).unwrap();
        state.notice_fill(&value).unwrap();
        state
            .emit_ws_fill(&wire, &instrument, &emitter, ts)
            .unwrap();
        assert!(state.orders[&id].order.trade_ids().contains(&&trade));
        let early_events = std::iter::from_fn(|| output.try_recv().ok())
            .filter(|event| matches!(event, ExecutionEvent::Order(OrderEventAny::Filled(_))))
            .count();
        assert_eq!(early_events, 1);

        let filled = Quantity::from(qty);
        let leaves = Decimal::from(3) - filled.as_decimal();
        source.status = VenueStatus::Resting;
        source.yes_price_dollars = FixedPoint(Decimal::new(6, 1));
        source.no_price_dollars = FixedPoint(Decimal::new(4, 1));
        source.fill_count_fp = FixedPoint(filled.as_decimal());
        source.remaining_count_fp = FixedPoint(leaves);
        source.last_update_time =
            Field::Value(jiff::Timestamp::from_millisecond(now_ms as i64).unwrap());
        let report = wire
            .report(
                &instrument,
                &state.orders[&id].order,
                emitter.account_id(),
                ts,
            )
            .unwrap();
        let plan = state
            .plan_order(&source, &[report], &instrument, &emitter, ts)
            .unwrap()
            .unwrap();
        state.apply_plans(vec![plan], &emitter).unwrap();
        let order = &state.orders[&id].order;
        assert_eq!(order.status(), OrderStatus::PartiallyFilled);
        assert_eq!(order.quantity(), Quantity::from("3.00"));
        assert_eq!(order.leaves_qty().as_decimal(), leaves);
        assert_eq!(state.positions[&instrument.id], filled.as_decimal());
        let rest_events = std::iter::from_fn(|| output.try_recv().ok())
            .filter(|event| matches!(event, ExecutionEvent::Order(OrderEventAny::Filled(_))))
            .count();
        assert_eq!(early_events + rest_events, 1);
    }

    #[rstest]
    #[case::order_id("order_id", false)]
    #[case::market_ticker("market_ticker", false)]
    #[case::rest_resolves_market("market_ticker", true)]
    fn sparse_ws_replay_preserves_identity_until_rest_reconciles(
        #[case] omitted: &str,
        #[case] rest_selects_second: bool,
    ) {
        let instrument = instrument();
        let mut other_instrument = instrument.clone();
        if omitted == "market_ticker" {
            other_instrument.id = parse_instrument_id("OTHER-MARKET").unwrap();
        }
        let mut a = source(&instrument, OrderSide::Buy);
        a.order_id = "order-a".into();
        a.client_order_id = "client-a".into();
        let mut b = source(&other_instrument, OrderSide::Buy);
        b.order_id = "order-b".into();
        b.client_order_id = "client-b".into();
        let first = bound_buy(&instrument, &a);
        let first_id = first.client_order_id();
        let second = bound_buy(&other_instrument, &b);
        let second_id = second.client_order_id();
        let (emitter, mut output) = emitter();
        let now_ms = first.ts_accepted().unwrap().as_u64() / 1_000_000 + 4;
        let ts = UnixNanos::from(now_ms * 1_000_000);
        let (source, fill_instrument, owner, other) = if rest_selects_second {
            (&b, &other_instrument, second_id, first_id)
        } else {
            (&a, &instrument, first_id, second_id)
        };
        let fixtures: Value =
            serde_json::from_str(include_str!("../../test_data/rest_responses.json")).unwrap();
        let mut fill: Fill = serde_json::from_value(fixtures["fills"]["fills"][0].clone()).unwrap();
        let trade = TradeId::from("replayed-fill");
        fill.fill_id = trade.to_string();
        fill.trade_id.clone_from(&fill.fill_id);
        fill.order_id.clone_from(&source.order_id);
        fill.ticker.clone_from(&source.ticker);
        fill.market_ticker.clone_from(&source.ticker);
        fill.book_side = source.book_side;
        fill.outcome_side = source.outcome_side;
        fill.yes_price_dollars = source.yes_price_dollars;
        fill.no_price_dollars = source.no_price_dollars;
        fill.created_time = Field::Value(jiff::Timestamp::from_millisecond(now_ms as i64).unwrap());
        fill.count_fp = source.fill_count_fp;
        let report =
            reports::fill(&fill, fill_instrument, emitter.account_id(), source, ts).unwrap();

        let mut state = state(first, &instrument);
        state.restore(second);
        state.positions.insert(other_instrument.id, Decimal::ZERO);
        let mut incomplete = buy_fill_notice(&a, "0.75", trade, now_ms);
        incomplete.as_object_mut().unwrap().remove("fee_cost");
        state.notice_fill(&incomplete).unwrap();
        assert!(reports::WsFill::deserialize(&incomplete).is_err());
        incomplete.as_object_mut().unwrap().remove(omitted);
        assert_eq!(
            state.notice_fill(&incomplete).is_err(),
            omitted == "market_ticker"
        );

        let complete = buy_fill_notice(&b, "0.75", trade, now_ms);
        state.notice_fill(&complete).unwrap();
        let wire = reports::WsFill::deserialize(&complete).unwrap();
        state
            .emit_ws_fill(&wire, &other_instrument, &emitter, ts)
            .unwrap();
        assert!(output.try_recv().is_err());
        assert_eq!(
            state.notices_fills[&trade].order,
            Some(VenueOrderId::from("order-b"))
        );
        assert_eq!(state.notices_fills[&trade].instrument, Some(instrument.id));
        assert!(state.notices_fills[&trade].conflicted);

        let replay = buy_fill_notice(&a, "0.75", trade, now_ms);
        state.notice_fill(&replay).unwrap();
        let wire = reports::WsFill::deserialize(&replay).unwrap();
        state
            .emit_ws_fill(&wire, &instrument, &emitter, ts)
            .unwrap();
        assert!(output.try_recv().is_err());

        let mut source = source.clone();
        source.last_update_time = fill.created_time.clone();
        let snapshot = super::super::KalshiExecutionSnapshot {
            orders: vec![source.clone()],
            fills: vec![fill],
            positions: Vec::new(),
            positions_settled: Vec::new(),
            cutoff: serde_json::from_value(fixtures["cutoff"].clone()).unwrap(),
            lookback_start: Some(state.start),
            ts_init: ts,
        };
        let cutoff = state.begin_recovery();
        if rest_selects_second {
            // R2(b): the replay sequence carries its own order-a; the REST row
            // is order-b, so coverage must fail — a REST row cannot adopt a
            // notice whose own identities point at a different order.
            let plan = state
                .plan_order(
                    &source,
                    std::slice::from_ref(&report),
                    fill_instrument,
                    &emitter,
                    ts,
                )
                .unwrap()
                .unwrap();
            let coverage = state.check_notices(
                &snapshot,
                std::slice::from_ref(&plan),
                &RecoveryNotices::default(),
                cutoff,
            );
            let Err(err) = coverage.result else {
                panic!(
                    "the REST row for order-b must not cover a replay sequence bound to order-a"
                );
            };
            assert!(
                format!("{err:?}").contains("does not yet cover received fill identities"),
                "unexpected coverage error: {err:?}"
            );
            assert!(state.notices_fills.contains_key(&trade));
            assert_eq!(
                state.notices_fills[&trade].order,
                Some(VenueOrderId::from("order-a")),
                "the replay sequence keeps its own supplied venue order"
            );
            return;
        }
        for _ in 0..2 {
            let plan = state
                .plan_order(
                    &source,
                    std::slice::from_ref(&report),
                    fill_instrument,
                    &emitter,
                    ts,
                )
                .unwrap()
                .unwrap();
            state
                .check_notices(
                    &snapshot,
                    std::slice::from_ref(&plan),
                    &RecoveryNotices::default(),
                    cutoff,
                )
                .result
                .unwrap();
            state.apply_plans(vec![plan], &emitter).unwrap();
            state.clear_notices(cutoff, &PositionGaps::new(), |_| true);
        }
        let fills: Vec<_> = std::iter::from_fn(|| output.try_recv().ok())
            .filter_map(|event| match event {
                ExecutionEvent::Order(OrderEventAny::Filled(fill)) => Some(fill),
                _ => None,
            })
            .collect();
        let [fill] = fills.as_slice() else {
            panic!("expected one authoritative fill: {fills:?}");
        };
        assert_eq!(fill.client_order_id, owner);
        assert_eq!(fill.trade_id, trade);
        assert!(state.fill_accounted(owner, trade));
        assert!(state.orders[&other].order.trade_ids().is_empty());
        assert_eq!(
            state.positions[&fill_instrument.id],
            report.last_qty.as_decimal()
        );
    }

    #[rstest]
    #[case::omitted_conflict("client-a", None, false)]
    #[case::repeated_conflict("client-a", Some("client-a"), false)]
    #[case::corrected_conflict("client-a", Some("client-b"), false)]
    #[case::incomplete_conflict("client-a", None, true)]
    #[case::compatible_replay("client-b", None, true)]
    fn sparse_ws_replay_preserves_client_order_identity(
        #[case] first_client: &str,
        #[case] replay_client: Option<&str>,
        #[case] incomplete: bool,
    ) {
        let instrument = instrument();
        let mut a = source(&instrument, OrderSide::Buy);
        a.order_id = "venue-a".into();
        a.client_order_id = "client-a".into();
        let mut b = a.clone();
        b.order_id = "venue-b".into();
        b.client_order_id = "client-b".into();
        let order_a = bound_buy(&instrument, &a);
        let order_b = bound_buy(&instrument, &b);
        let a_id = order_a.client_order_id();
        let b_id = order_b.client_order_id();
        let now_ms = order_b.ts_accepted().unwrap().as_u64() / 1_000_000 + 4;
        let ts = UnixNanos::from(now_ms * 1_000_000);
        let (emitter, mut output) = emitter();
        let mut state = state(order_a, &instrument);
        state.restore(order_b);
        let trade = TradeId::from("client-id-replay");
        let mut first = buy_fill_notice(&b, "0.75", trade, now_ms);
        first["client_order_id"] = first_client.into();
        let mut replay = first.clone();

        if let Some(client) = replay_client {
            replay["client_order_id"] = client.into();
        } else {
            replay.as_object_mut().unwrap().remove("client_order_id");
        }

        if incomplete {
            first.as_object_mut().unwrap().remove("fee_cost");
        }

        state.notice_fill(&first).unwrap();
        if let Ok(wire) = reports::WsFill::deserialize(&first) {
            state
                .emit_ws_fill(&wire, &instrument, &emitter, ts)
                .unwrap();
        }
        assert!(output.try_recv().is_err());

        state.notice_fill(&replay).unwrap();
        let wire = reports::WsFill::deserialize(&replay).unwrap();
        state
            .emit_ws_fill(&wire, &instrument, &emitter, ts)
            .unwrap();
        if first_client == b.client_order_id {
            let ExecutionEvent::Order(OrderEventAny::Filled(fill)) = output.try_recv().unwrap()
            else {
                panic!("expected an immediate fill for the compatible replay");
            };
            assert_eq!(fill.client_order_id, b_id);
            assert_eq!(fill.trade_id, trade);
            assert!(output.try_recv().is_err());
            return;
        }

        let fixtures: Value =
            serde_json::from_str(include_str!("../../test_data/rest_responses.json")).unwrap();
        let mut raw: Fill = serde_json::from_value(fixtures["fills"]["fills"][0].clone()).unwrap();
        raw.fill_id = trade.to_string();
        raw.trade_id.clone_from(&raw.fill_id);
        raw.order_id.clone_from(&a.order_id);
        raw.ticker.clone_from(&a.ticker);
        raw.market_ticker.clone_from(&a.ticker);
        raw.book_side = a.book_side;
        raw.outcome_side = a.outcome_side;
        raw.yes_price_dollars = FixedPoint(Decimal::new(5, 1));
        raw.no_price_dollars = raw.yes_price_dollars;
        raw.count_fp = a.fill_count_fp;
        raw.fee_cost = FixedPoint(Decimal::new(1, 2));
        raw.is_taker = true;
        raw.created_time = Field::Value(jiff::Timestamp::from_millisecond(now_ms as i64).unwrap());
        a.last_update_time = raw.created_time.clone();
        let report = reports::fill(&raw, &instrument, emitter.account_id(), &a, ts).unwrap();
        let plan = state.plan_order(&a, std::slice::from_ref(&report), &instrument, &emitter, ts);
        let premature = output.try_recv();
        assert!(
            premature.is_err(),
            "premature event {premature:?}, REST plan {plan:?}"
        );
        let plan = plan.unwrap().unwrap();
        let snapshot = super::super::KalshiExecutionSnapshot {
            orders: vec![a],
            fills: vec![raw],
            positions: Vec::new(),
            positions_settled: Vec::new(),
            cutoff: serde_json::from_value(fixtures["cutoff"].clone()).unwrap(),
            lookback_start: Some(state.start),
            ts_init: ts,
        };
        let cutoff = state.begin_recovery();
        // R2(a)/(b): the replay sequence carries only its own supplied identities
        // (venue-b, plus its own client), and the REST row is order-a — coverage
        // must fail. The REST row cannot adopt a notice whose own identities
        // point at a different order, so the conflict stays pending.
        let coverage = state.check_notices(
            &snapshot,
            std::slice::from_ref(&plan),
            &RecoveryNotices::default(),
            cutoff,
        );
        let Err(err) = coverage.result else {
            panic!("the REST row for order-a must not cover a replay sequence bound to venue-b");
        };
        assert!(
            format!("{err:?}").contains("does not yet cover received fill identities"),
            "unexpected coverage error: {err:?}"
        );
        // The notice stays held pending reconciliation, carrying only its own
        // supplied identities — nothing is inherited from the previous sequence.
        assert!(state.notices_fills.contains_key(&trade));
        assert_eq!(
            state.notices_fills[&trade].order,
            Some(VenueOrderId::from("venue-b")),
            "the replay sequence keeps its own supplied venue order"
        );
        match replay_client {
            None => assert_eq!(
                state.notices_fills[&trade].client, None,
                "an omitted client stays omitted, never inherited"
            ),
            Some(client) => assert_eq!(
                state.notices_fills[&trade].client,
                Some(ClientOrderId::from(client)),
                "the replay sequence keeps its own supplied client"
            ),
        }
        assert!(
            state.orders[&a_id].order.trade_ids().is_empty(),
            "no fill may be applied to order-a while the conflict is pending"
        );
        assert!(
            output.try_recv().is_err(),
            "no fill may be emitted while the conflict is pending"
        );
    }

    #[rstest]
    #[case::buy(OrderSide::Buy, "bid", "yes", true, Decimal::ONE)]
    #[case::sell(OrderSide::Sell, "ask", "no", false, -Decimal::ONE)]
    fn ws_fill_retries_failed_send_and_accounts_each_trade_once(
        #[case] side: OrderSide,
        #[case] book: &str,
        #[case] outcome: &str,
        #[case] taker: bool,
        #[case] signed_qty: Decimal,
    ) {
        let instrument = instrument();
        let mut source = source(&instrument, side);
        let mut order = submitted(&instrument, side, "client-a");
        let (closed_emitter, closed) = emitter();
        drop(closed);
        let (emitter, mut output) = emitter();
        let second = u64::from(timestamp(&source.created_time).unwrap()) / 1_000_000_000;
        source.created_time =
            Field::Value(jiff::Timestamp::from_millisecond((second * 1000 + 123) as i64).unwrap());
        let accepted = timestamp(&source.created_time).unwrap();
        let venue = VenueOrderId::from(source.order_id.as_str());
        order
            .apply(OrderEventAny::Accepted(OrderAccepted::new(
                order.trader_id(),
                order.strategy_id(),
                instrument.id,
                order.client_order_id(),
                venue,
                emitter.account_id(),
                UUID4::new(),
                accepted,
                accepted,
                false,
            )))
            .unwrap();
        let id = order.client_order_id();
        let mut state = state(order, &instrument);
        let cash = Decimal::from(10);
        let hold = Decimal::ONE;
        state
            .ledger
            .refresh(
                cash,
                HashMap::from([(super::super::account::ReservationId::Client(id), hold)]),
            )
            .unwrap();

        let now_ms = u64::from(accepted) / 1_000_000 + 2;
        let ts_event = UnixNanos::from(now_ms * 1_000_000);
        let mut reports = Vec::new();

        for (index, trade) in ["ws-first", "ws-second"].into_iter().enumerate() {
            let value = serde_json::json!({
                "trade_id": trade, "order_id": source.order_id, "client_order_id": id.as_str(),
                "market_ticker": source.ticker, "exchange_index": 3, "book_side": book,
                "outcome_side": outcome, "count_fp": "1.00", "yes_price_dollars": "0.50",
                "fee_cost": "0.0100", "is_taker": taker, "ts_ms": now_ms,
            });
            let wire = reports::WsFill::deserialize(&value).unwrap();
            if index == 0 {
                let mut malformed = value.clone();
                malformed["fill_id"] = serde_json::Value::Null;
                state.notice_fill(&malformed).unwrap();
                let malformed = reports::WsFill::deserialize(&malformed).unwrap();
                assert!(
                    state
                        .emit_ws_fill(&malformed, &instrument, &emitter, ts_event)
                        .is_err()
                );
                assert!(output.try_recv().is_err());
            }
            state.notice_fill(&value).unwrap();
            assert!(
                state
                    .emit_ws_fill(&wire, &instrument, &closed_emitter, ts_event)
                    .is_err()
            );
            assert_eq!(state.orders[&id].order.trade_ids().len(), index);
            state
                .emit_ws_fill(&wire, &instrument, &emitter, ts_event)
                .unwrap();
            let ExecutionEvent::Order(OrderEventAny::Filled(fill)) = output.try_recv().unwrap()
            else {
                panic!("expected WS order fill");
            };
            assert_eq!(fill.trade_id, TradeId::from(trade));
            assert_eq!(fill.last_px, Price::from("0.50"));
            assert_eq!(fill.ts_event, ts_event);
            assert_eq!(
                fill.liquidity_side,
                if taker {
                    LiquiditySide::Taker
                } else {
                    LiquiditySide::Maker
                }
            );
            state.notice_fill(&value).unwrap();
            state
                .emit_ws_fill(&wire, &instrument, &emitter, ts_event)
                .unwrap();
            assert!(output.try_recv().is_err());
            // #289: a successful WS emit accounts the fill exactly once
            // (position updated, accounted marker set), so a later REST
            // plan neither re-emits nor double-counts it.
            assert!(state.fill_accounted(id, fill.trade_id));
            reports.push(
                wire.report(
                    &instrument,
                    &state.orders[&id].order,
                    emitter.account_id(),
                    ts_event,
                )
                .unwrap(),
            );
        }

        assert_eq!(state.orders[&id].order.status(), OrderStatus::Filled);
        assert_eq!(
            state.positions[&instrument.id],
            signed_qty * Decimal::from(2)
        );
        let mut holds = HashMap::new();
        state.preserve_fill_holds(&[], &mut holds);
        assert!(holds.is_empty());

        source.status = VenueStatus::Executed;
        source.fill_count_fp = FixedPoint(Decimal::from(2));
        source.remaining_count_fp = FixedPoint(Decimal::ZERO);
        source.last_update_time =
            Field::Value(jiff::Timestamp::from_millisecond(now_ms as i64).unwrap());

        if taker {
            for report in &mut reports {
                report.ts_event = UnixNanos::from(second * 1_000_000_000);
            }
        }
        let uncovered = state
            .plan_order(&source, &[], &instrument, &emitter, ts_event)
            .unwrap()
            .unwrap();
        state.apply_plans(vec![uncovered], &emitter).unwrap();
        assert_eq!(state.ledger.reservation(id), None);
        let mut conflict = reports.clone();
        conflict[0].last_px = Price::from("0.51");
        assert!(
            state
                .plan_order(&source, &conflict, &instrument, &emitter, ts_event)
                .is_err()
        );
        let plan = state
            .plan_order(&source, &reports, &instrument, &emitter, ts_event)
            .unwrap()
            .unwrap();
        assert!(plan.fresh.iter().all(|(event, _)| event.is_none()));
        assert_eq!(plan.fresh.len(), 0);
        let mut holds = HashMap::new();
        state.preserve_fill_holds(std::slice::from_ref(&plan), &mut holds);
        assert!(holds.is_empty());
        state.apply_plans(vec![plan], &emitter).unwrap();
        assert!(output.try_recv().is_err());
        assert_eq!(
            state.positions[&instrument.id],
            signed_qty * Decimal::from(2)
        );
        assert!(
            reports
                .iter()
                .all(|fill| state.fill_accounted(id, fill.trade_id))
        );
    }

    // Spec correction (#280): an admitted REST report no longer holds the
    // same WS fill. If the engine cache already received the fill, the WS
    // copy is a duplicate and emits nothing; otherwise the WS fill emits
    // immediately and later REST planning dedupes. Exactly one fill
    // reaches the engine in each flow.
    #[rstest]
    #[case::received(true)]
    #[case::discarded(false)]
    fn ws_fill_not_held_by_pending_report_and_rest_dedupes(#[case] received: bool) {
        let instrument = instrument();
        let source = source(&instrument, OrderSide::Buy);
        let (emitter, mut output) = emitter();
        let mut order = submitted(&instrument, OrderSide::Buy, "client-a");
        let fill = report(&source, &instrument, emitter.account_id());
        let accepted = timestamp(&source.created_time).unwrap();
        order
            .apply(OrderEventAny::Accepted(OrderAccepted::new(
                order.trader_id(),
                order.strategy_id(),
                instrument.id,
                order.client_order_id(),
                fill.venue_order_id,
                emitter.account_id(),
                UUID4::new(),
                accepted,
                accepted,
                false,
            )))
            .unwrap();
        let id = order.client_order_id();
        let mut state = state(order.clone(), &instrument);
        let mut cache = Cache::default();
        cache.add_order(order.clone(), None, None, false).unwrap();
        state
            .admit_reports(&cache, &[], std::slice::from_ref(&fill), None)
            .unwrap();

        if received {
            let event = OrderEventAny::Filled(fill_event(&order, &fill, fill.ts_init));
            cache.update_order(&event).unwrap();
            state
                .barrier
                .lock()
                .unwrap()
                .observe(&cache, emitter.account_id());
        }
        assert!(state.orders[&id].order.trade_ids().is_empty());

        let value = serde_json::json!({
            "trade_id": fill.trade_id.as_str(), "order_id": source.order_id,
            "market_ticker": source.ticker, "exchange_index": 3, "book_side": "bid",
            "outcome_side": "yes", "count_fp": "0.75", "yes_price_dollars": "0.6001",
            "fee_cost": fill.commission.as_decimal().to_string(), "is_taker": true,
            "ts_ms": u64::from(fill.ts_event) / 1_000_000,
        });
        state.notice_fill(&value).unwrap();
        let wire = reports::WsFill::deserialize(&value).unwrap();
        state
            .emit_ws_fill(&wire, &instrument, &emitter, fill.ts_event)
            .unwrap();
        let ws_events = std::iter::from_fn(|| output.try_recv().ok())
            .filter(|event| matches!(event, ExecutionEvent::Order(OrderEventAny::Filled(_))))
            .count();
        assert_eq!(ws_events, usize::from(!received));
        assert_eq!(
            state.orders[&id]
                .order
                .trade_ids()
                .contains(&&fill.trade_id),
            !received
        );

        let plan = state
            .plan_order(
                &source,
                std::slice::from_ref(&fill),
                &instrument,
                &emitter,
                fill.ts_init,
            )
            .unwrap()
            .unwrap();
        state.apply_plans(vec![plan], &emitter).unwrap();
        assert_eq!(state.orders[&id].order.trade_ids(), [&fill.trade_id]);
        assert!(state.fill_accounted(id, fill.trade_id));
        assert_eq!(state.positions[&instrument.id], fill.last_qty.as_decimal());
        let rest_events = std::iter::from_fn(|| output.try_recv().ok())
            .filter(|event| matches!(event, ExecutionEvent::Order(OrderEventAny::Filled(_))))
            .count();
        // Adapter-emitted fills plus the cache-received fill in the
        // `received` case total exactly one engine delivery.
        assert_eq!(ws_events + rest_events, usize::from(!received));
        // A late historical query must not re-register a fill already covered by the plan
        state
            .admit_reports(&cache, &[], std::slice::from_ref(&fill), None)
            .unwrap();
        let barrier = state.barrier.lock().unwrap();
        assert!(!barrier.has_pending_report(&state.orders[&id].order, fill.trade_id));
    }

    #[rstest]
    #[case::new(false)]
    #[case::restored(true)]
    fn unsent_denial_rejects_conflicting_venue_identity(#[case] restored: bool) {
        let instrument = instrument();
        let mut order = OrderTestBuilder::new(OrderType::Limit)
            .instrument_id(instrument.id)
            .client_order_id("client-a".into())
            .quantity(Quantity::from("1.25"))
            .price(Price::from("0.600000"))
            .time_in_force(TimeInForce::Gtc)
            .build();
        let mut state = PrivateState::new();
        if restored {
            state.restore(order.clone());
        }

        state
            .ledger
            .refresh(
                Decimal::ONE,
                HashMap::from([(ReservationId::Venue("external".into()), Decimal::new(25, 2))]),
            )
            .unwrap();
        let balance = state.ledger.balance().unwrap();
        let (emitter, mut output) = emitter();
        state
            .deny_submission(&mut order, "local validation", &emitter)
            .unwrap();
        assert_eq!(order.status(), OrderStatus::Denied);
        assert_eq!(
            state
                .source_order(&source(&instrument, OrderSide::Buy))
                .unwrap_err()
                .to_string(),
            "venue evidence conflicts with an unsent Kalshi order"
        );
        assert_eq!(state.ledger.balance().unwrap(), balance);
        assert!(matches!(
            output.try_recv().unwrap(),
            ExecutionEvent::Order(OrderEventAny::Denied(_))
        ));
        assert!(output.try_recv().is_err());
    }

    #[rstest]
    fn venue_rejection_does_not_conflict_with_recovered_order() {
        let instrument = instrument();
        let order = submitted(&instrument, OrderSide::Buy, "client-a");
        let id = order.client_order_id();
        let mut state = state(order, &instrument);
        let (emitter, mut output) = emitter();
        state
            .reject_submission(id, "Post-only order would cross", true, &emitter)
            .unwrap();
        let mut source = source(&instrument, OrderSide::Buy);
        source.status = VenueStatus::Canceled;
        source.fill_count_fp = FixedPoint(Decimal::ZERO);
        source.remaining_count_fp = FixedPoint(Decimal::ZERO);

        let recovered = state.source_order(&source).unwrap().unwrap();

        assert_eq!(recovered.status(), OrderStatus::Rejected);
        assert!(matches!(
            output.try_recv().unwrap(),
            ExecutionEvent::Order(OrderEventAny::Rejected(event)) if event.due_post_only
        ));
    }

    #[rstest]
    #[case(VenueStatus::Resting, Decimal::ZERO, Decimal::new(1, 2))]
    #[case(VenueStatus::Canceled, Decimal::new(75, 2), Decimal::ZERO)]
    #[case(VenueStatus::Executed, Decimal::new(75, 2), Decimal::ZERO)]
    fn venue_rejection_rejects_live_or_filled_order(
        #[case] status: VenueStatus,
        #[case] filled: Decimal,
        #[case] remaining: Decimal,
    ) {
        let instrument = instrument();
        let order = submitted(&instrument, OrderSide::Buy, "client-a");
        let id = order.client_order_id();
        let mut state = state(order, &instrument);
        let (emitter, _output) = emitter();
        state
            .reject_submission(id, "Post-only order would cross", true, &emitter)
            .unwrap();
        let mut source = source(&instrument, OrderSide::Buy);
        source.status = status;
        source.fill_count_fp = FixedPoint(filled);
        source.remaining_count_fp = FixedPoint(remaining);

        let error = state.source_order(&source).unwrap_err();

        assert_eq!(
            error.to_string(),
            "venue evidence conflicts with an unsent Kalshi order"
        );
    }

    #[rstest]
    fn not_sent_rejection_fences_conflicting_venue_identity() {
        let instrument = instrument();
        let order = submitted(&instrument, OrderSide::Buy, "client-a");
        let id = order.client_order_id();
        let mut state = state(order, &instrument);
        let (emitter, _output) = emitter();
        state
            .reject_submission(id, submit::NOT_SENT_REASON, false, &emitter)
            .unwrap();
        let rejected = state.orders[&id].order.clone();

        let event = OrderModifyDenied::new(
            rejected.trader_id(),
            rejected.strategy_id(),
            rejected.instrument_id(),
            rejected.client_order_id(),
            "closed order".into(),
            UUID4::new(),
            UnixNanos::from(rejected.ts_last().as_u64() + 1),
            UnixNanos::from(rejected.ts_last().as_u64() + 2),
            rejected.venue_order_id(),
            Some(emitter.account_id()),
        );

        let mut rejected = rejected;
        rejected.apply(OrderEventAny::ModifyDenied(event)).unwrap();
        state.restore(rejected);
        assert!(matches!(
            state.orders[&id].order.last_event(),
            OrderEventAny::ModifyDenied(_)
        ));
        let mut source = source(&instrument, OrderSide::Buy);
        source.status = VenueStatus::Canceled;
        source.fill_count_fp = FixedPoint(Decimal::ZERO);
        source.remaining_count_fp = FixedPoint(Decimal::ZERO);

        let error = state.source_order(&source).unwrap_err();

        assert_eq!(
            error.to_string(),
            "venue evidence conflicts with an unsent Kalshi order"
        );
    }

    #[rstest]
    fn admission_denial_cannot_replace_an_owned_submission() {
        let instrument = instrument();
        let submitted = submitted(&instrument, OrderSide::Buy, "client-a");
        let mut state = state(submitted.clone(), &instrument);
        let mut local = OrderTestBuilder::new(OrderType::Limit)
            .instrument_id(instrument.id)
            .client_order_id("client-a".into())
            .quantity(Quantity::from("1.25"))
            .price(Price::from("0.600000"))
            .time_in_force(TimeInForce::Gtc)
            .build();
        let (emitter, mut output) = emitter();
        state
            .deny_submission(&mut local, "late local validation", &emitter)
            .unwrap();
        assert_eq!(local.status(), OrderStatus::Submitted);
        assert_eq!(state.orders[&local.client_order_id()].order, submitted);
        assert!(output.try_recv().is_err());
    }

    #[rstest]
    fn submission_ack_cannot_replace_venue_evidence() {
        let instrument = instrument();
        let order = submitted(&instrument, OrderSide::Buy, "ack-client");
        let id = order.client_order_id();
        let mut state = state(order, &instrument);
        let (emitter, mut output) = emitter();
        state.ledger.reserve(id, Decimal::new(62, 2)).unwrap();
        let held = state.ledger.balance().unwrap();
        let venue_id = VenueOrderId::from("ack-venue");
        state
            .acknowledge(id, venue_id, UnixNanos::from(3), Decimal::ZERO, &emitter)
            .unwrap();
        let accepted = output.try_recv().unwrap();
        assert!(matches!(
            accepted,
            ExecutionEvent::Order(OrderEventAny::Accepted(_))
        ));
        state
            .acknowledge(id, venue_id, UnixNanos::from(4), Decimal::ZERO, &emitter)
            .unwrap();
        assert_eq!(
            state
                .acknowledge(
                    id,
                    VenueOrderId::from("other-venue"),
                    UnixNanos::from(5),
                    Decimal::ZERO,
                    &emitter
                )
                .unwrap_err()
                .to_string(),
            "Kalshi acknowledgement order identity mismatch"
        );
        assert_eq!(
            state
                .reject_submission(id, "late failure", false, &emitter)
                .unwrap_err()
                .to_string(),
            "Kalshi submission already has venue evidence"
        );
        assert!(output.try_recv().is_err());
        assert_eq!(state.orders[&id].order.status(), OrderStatus::Accepted);
        assert_eq!(state.orders[&id].order.venue_order_id(), Some(venue_id));
        assert_eq!(state.ledger.balance().unwrap(), held);
    }

    #[rstest]
    #[case(OrderSide::Buy, "0.75")]
    #[case(OrderSide::Sell, "-0.75")]
    fn partial_fill_accepts_and_updates_before_filling_once(
        #[case] side: OrderSide,
        #[case] net: &str,
    ) {
        let instrument = instrument();
        let source = source(&instrument, side);
        let order = submitted(&instrument, side, "client-a");
        let mut state = state(order.clone(), &instrument);
        let (emitter, mut output) = emitter();
        let report = report(&source, &instrument, emitter.account_id());
        let plan = state
            .plan_order(
                &source,
                std::slice::from_ref(&report),
                &instrument,
                &emitter,
                UnixNanos::from(543),
            )
            .unwrap()
            .unwrap();
        assert_eq!(
            state.orders[&report.client_order_id.unwrap()]
                .order
                .venue_order_id(),
            None
        );
        state.apply_plans(vec![plan], &emitter).unwrap();
        let accepted = output.try_recv().unwrap();
        let updated = output.try_recv().unwrap();
        let filled = output.try_recv().unwrap();

        let ExecutionEvent::Order(OrderEventAny::Accepted(accepted)) = accepted else {
            panic!("expected acceptance");
        };

        let ExecutionEvent::Order(OrderEventAny::Updated(updated)) = updated else {
            panic!("expected update");
        };

        let ExecutionEvent::Order(OrderEventAny::Filled(filled)) = filled else {
            panic!("expected fill");
        };

        assert_eq!(
            accepted,
            OrderAccepted::new(
                order.trader_id(),
                order.strategy_id(),
                instrument.id,
                order.client_order_id(),
                report.venue_order_id,
                emitter.account_id(),
                accepted.event_id,
                timestamp(&source.created_time).unwrap(),
                UnixNanos::from(543),
                false
            )
        );
        assert_eq!(
            updated,
            OrderUpdated::new(
                order.trader_id(),
                order.strategy_id(),
                instrument.id,
                order.client_order_id(),
                Quantity::from("2.00"),
                updated.event_id,
                timestamp(&source.last_update_time).unwrap(),
                UnixNanos::from(543),
                true,
                Some(report.venue_order_id),
                Some(emitter.account_id()),
                Some(Price::from("0.600100")),
                None,
                None,
                false
            )
        );
        assert_eq!(
            filled,
            OrderFilled::new(
                order.trader_id(),
                order.strategy_id(),
                instrument.id,
                order.client_order_id(),
                report.venue_order_id,
                emitter.account_id(),
                report.trade_id,
                side,
                OrderType::Limit,
                Quantity::from("0.75"),
                Price::from("0.600100"),
                Currency::USD(),
                LiquiditySide::Taker,
                filled.event_id,
                report.ts_event,
                UnixNanos::from(543),
                false,
                None,
                Some(report.commission),
                None
            )
        );
        let plan = state
            .plan_order(
                &source,
                std::slice::from_ref(&report),
                &instrument,
                &emitter,
                UnixNanos::from(544),
            )
            .unwrap()
            .unwrap();
        state.apply_plans(vec![plan], &emitter).unwrap();
        assert!(output.try_recv().is_err());
        assert_eq!(
            state.positions[&instrument.id],
            net.parse::<Decimal>().unwrap()
        );
        assert_eq!(
            state.orders[&report.client_order_id.unwrap()]
                .order
                .filled_qty(),
            Quantity::from("0.75")
        );
    }

    #[rstest]
    #[case(false, "0.75")]
    #[case(true, "2.00")]
    fn cached_fill_is_accounted_without_routing_twice_and_survives_replay_eviction(
        #[case] terminal: bool,
        #[case] net: &str,
    ) {
        let net: Decimal = net.parse().unwrap();
        let instrument = instrument();
        let mut source = source(&instrument, OrderSide::Buy);
        if terminal {
            source.status = VenueStatus::Executed;
            source.fill_count_fp = FixedPoint(Decimal::from(2));
            source.remaining_count_fp = FixedPoint(Decimal::ZERO);
        }

        let mut state = state(
            submitted(&instrument, OrderSide::Buy, "client-a"),
            &instrument,
        );
        let (emitter, output) = emitter();
        let fill = report(&source, &instrument, emitter.account_id());
        let plan = state
            .plan_order(
                &source,
                std::slice::from_ref(&fill),
                &instrument,
                &emitter,
                UnixNanos::from(543),
            )
            .unwrap()
            .unwrap();
        state.restore(plan.result);
        let plan = state
            .plan_order(
                &source,
                std::slice::from_ref(&fill),
                &instrument,
                &emitter,
                UnixNanos::from(544),
            )
            .unwrap()
            .unwrap();
        state.apply_plans(vec![plan], &emitter).unwrap();
        for i in 0..100_001 {
            state.fills.add(TradeId::new(format!("other-{i}")));
        }

        state.invalidate();
        let plan = state
            .plan_order(
                &source,
                std::slice::from_ref(&fill),
                &instrument,
                &emitter,
                UnixNanos::from(545),
            )
            .unwrap()
            .unwrap();
        state.apply_plans(vec![plan], &emitter).unwrap();
        assert_eq!(output.len(), 0);
        assert!(!state.fills.contains(&fill.trade_id));
        assert_eq!(state.positions[&instrument.id], net);
        assert_eq!(
            state.orders[&ClientOrderId::from("client-a")]
                .order
                .is_closed(),
            terminal
        );
    }

    #[rstest]
    #[case("0.75", "1")]
    #[case("-0.75", "0.42")]
    fn settlement_uses_exact_timestamp_without_inventing_a_fill(
        #[case] net: &str,
        #[case] value: &str,
    ) {
        let instrument = instrument();
        let mut state = PrivateState::new();
        state.positions.insert(instrument.id, net.parse().unwrap());
        state
            .positions_ts
            .insert(instrument.id, UnixNanos::from(123));
        let (emitter, mut output) = emitter();
        let value = value.parse().unwrap();
        assert_eq!(
            state
                .settle(
                    &instrument,
                    value,
                    UnixNanos::from(122),
                    UnixNanos::from(456),
                    &emitter
                )
                .unwrap_err()
                .to_string(),
            "settlement precedes collected execution evidence"
        );
        state
            .settle(
                &instrument,
                value,
                UnixNanos::from(124),
                UnixNanos::from(456),
                &emitter,
            )
            .unwrap();
        state
            .settle(
                &instrument,
                value,
                UnixNanos::from(124),
                UnixNanos::from(457),
                &emitter,
            )
            .unwrap();

        let ExecutionEvent::Report(ExecutionReport::Position(actual)) = output.try_recv().unwrap()
        else {
            panic!("expected settlement position report");
        };

        let expected = PositionStatusReport::new(
            emitter.account_id(),
            instrument.id,
            PositionSide::Flat,
            Quantity::zero(instrument.size_precision),
            UnixNanos::from(124),
            UnixNanos::from(456),
            Some(actual.report_id),
            None,
            None,
        );

        assert_eq!(*actual, expected);
        assert_eq!(output.len(), 0);
        assert_eq!(state.positions[&instrument.id], Decimal::ZERO);
        assert_eq!(state.positions_ts[&instrument.id], UnixNanos::from(124));
    }

    #[rstest]
    fn invalid_fee_or_identity_remains_replayable_and_failed_routing_does_not_advance_context() {
        let instrument = instrument();
        let source = source(&instrument, OrderSide::Buy);
        let mut state = state(
            submitted(&instrument, OrderSide::Buy, "client-a"),
            &instrument,
        );
        let (emitter, output) = emitter();
        let valid = report(&source, &instrument, emitter.account_id());
        let mut invalid = valid.clone();
        invalid.commission =
            Money::from_decimal_exact(Decimal::new(-1, 6), Currency::USD()).unwrap();
        assert!(
            state
                .plan_order(
                    &source,
                    &[invalid],
                    &instrument,
                    &emitter,
                    UnixNanos::from(543)
                )
                .is_err()
        );
        let mut invalid = valid.clone();
        invalid.venue_order_id = VenueOrderId::from("wrong-order");
        assert!(
            state
                .plan_order(
                    &source,
                    &[invalid],
                    &instrument,
                    &emitter,
                    UnixNanos::from(543)
                )
                .is_err()
        );
        assert!(!state.fills.contains(&valid.trade_id));
        drop(output);
        let plan = state
            .plan_order(
                &source,
                std::slice::from_ref(&valid),
                &instrument,
                &emitter,
                UnixNanos::from(543),
            )
            .unwrap()
            .unwrap();
        assert!(state.apply_plans(vec![plan], &emitter).is_err());
        assert_eq!(
            state.orders[&valid.client_order_id.unwrap()].order.status(),
            OrderStatus::Submitted
        );
        assert!(!state.fills.contains(&valid.trade_id));
        let (emitter, mut output) = self::emitter();
        let plan = state
            .plan_order(
                &source,
                std::slice::from_ref(&valid),
                &instrument,
                &emitter,
                UnixNanos::from(544),
            )
            .unwrap()
            .unwrap();
        state.apply_plans(vec![plan], &emitter).unwrap();
        assert_eq!(output.len(), 3);
        assert!(output.try_recv().is_ok());
        assert!(state.fills.contains(&valid.trade_id));
    }

    #[rstest]
    fn malformed_terminal_counts_and_unknown_outcomes_do_not_release_or_reject() {
        let instrument = instrument();
        let mut source = source(&instrument, OrderSide::Buy);
        let state = state(
            submitted(&instrument, OrderSide::Buy, "client-a"),
            &instrument,
        );
        let (emitter, output) = emitter();
        let valid = report(&source, &instrument, emitter.account_id());
        source.status = VenueStatus::Executed;
        assert_eq!(
            state
                .plan_order(
                    &source,
                    std::slice::from_ref(&valid),
                    &instrument,
                    &emitter,
                    UnixNanos::from(543)
                )
                .err()
                .unwrap()
                .to_string(),
            "invalid executed order counts"
        );
        source.status = VenueStatus::Unknown;
        let plan = state
            .plan_order(
                &source,
                &[valid],
                &instrument,
                &emitter,
                UnixNanos::from(543),
            )
            .unwrap()
            .unwrap();
        assert!(!plan.mapped);
        assert!(state.check_amendments(&[plan]).is_err());
        assert_eq!(
            state.orders[&ClientOrderId::from("client-a")]
                .order
                .status(),
            OrderStatus::Submitted
        );
        assert_eq!(output.len(), 0);
    }

    #[rstest]
    #[case::buy_open(OrderSide::Buy, "0", "0.75")]
    #[case::sell_open(OrderSide::Sell, "0", "-0.75")]
    #[case::sell_reduce(OrderSide::Sell, "1", "0.25")]
    #[case::buy_reduce(OrderSide::Buy, "-1", "-0.25")]
    fn unresolved_change_applies_fills_once_without_resolving_the_command(
        #[case] side: OrderSide,
        #[case] opening: &str,
        #[case] position: &str,
        #[values(false, true)] mapped: bool,
    ) {
        let instrument = instrument();
        let order = submitted(&instrument, side, "client-a");
        let id = order.client_order_id();
        let mut state = state(order, &instrument);
        state
            .positions
            .insert(instrument.id, opening.parse().unwrap());
        let command_id = UUID4::new();
        state.mutations.insert(
            id,
            PendingMutation {
                command_id,
                started: UnixNanos::from(2),
                dispatched: true,
                acknowledgement: None,
                terms: Some((Quantity::from("3.00"), Price::from("0.600000"))),
            },
        );

        let mut source = source(&instrument, side);

        source.status = if mapped {
            VenueStatus::Resting
        } else {
            VenueStatus::Unknown
        };

        let (emitter, mut output) = emitter();
        let mut fill = report(&source, &instrument, emitter.account_id());
        fill.commission = Money::from_decimal_exact(Decimal::new(1, 6), Currency::USD()).unwrap();

        for replay in 0..2 {
            let plan = state
                .plan_order(
                    &source,
                    std::slice::from_ref(&fill),
                    &instrument,
                    &emitter,
                    UnixNanos::from(543),
                )
                .unwrap()
                .unwrap();
            assert_eq!(
                state
                    .check_settlements(
                        std::slice::from_ref(&plan),
                        &[Settlement {
                            instrument_id: instrument.id,
                            value: Decimal::ONE,
                            ts_event: UnixNanos::from(544),
                            net: None
                        }],
                        &PositionGaps::new(),
                        &HashSet::new(),
                    )
                    .unwrap_err()
                    .to_string(),
                if mapped {
                    "settlement has unresolved orders"
                } else {
                    "settlement has unmapped order evidence"
                }
            );
            let positions = state
                .preview(std::slice::from_ref(&plan), &state.positions, &[])
                .unwrap();
            assert_eq!(
                positions[&instrument.id],
                position.parse::<Decimal>().unwrap()
            );
            state.apply_plans(vec![plan], &emitter).unwrap();
            assert_eq!(
                state.positions[&instrument.id],
                position.parse::<Decimal>().unwrap()
            );
            assert_eq!(state.mutations[&id].command_id, command_id);
            assert_eq!(
                output.len(),
                if replay == 0 {
                    if mapped { 3 } else { 2 }
                } else {
                    0
                }
            );

            while output.try_recv().is_ok() {}
        }
    }

    #[rstest]
    fn unmapped_quantity_change_waits_without_resolving_commands(
        #[values(false, true)] amendment: bool,
        #[values(false, true)] fresh_claim: bool,
        #[values(0, 1)] filled: u32,
    ) {
        let instrument = instrument();
        let mut order = submitted(&instrument, OrderSide::Buy, "client-a");
        let id = order.client_order_id();
        let mut source = source(&instrument, OrderSide::Buy);
        order
            .apply(OrderEventAny::Accepted(OrderAccepted::new(
                order.trader_id(),
                order.strategy_id(),
                instrument.id,
                id,
                VenueOrderId::from(source.order_id.as_str()),
                order.account_id().unwrap(),
                UUID4::new(),
                UnixNanos::from(2),
                UnixNanos::from(2),
                false,
            )))
            .unwrap();
        let command_id = UUID4::new();

        if amendment {
            let mut pending = OrderPendingUpdate::new(
                order.trader_id(),
                order.strategy_id(),
                instrument.id,
                id,
                order.account_id(),
                UUID4::new(),
                UnixNanos::from(3),
                UnixNanos::from(3),
                false,
                order.venue_order_id(),
            );

            pending.causation_id = Some(command_id);
            order.apply(OrderEventAny::PendingUpdate(pending)).unwrap();
        } else {
            let mut pending = OrderPendingCancel::new(
                order.trader_id(),
                order.strategy_id(),
                instrument.id,
                id,
                order.account_id(),
                UUID4::new(),
                UnixNanos::from(3),
                UnixNanos::from(3),
                false,
                order.venue_order_id(),
            );

            pending.causation_id = Some(command_id);
            order.apply(OrderEventAny::PendingCancel(pending)).unwrap();
        }

        let mut state = state(order.clone(), &instrument);
        if fresh_claim {
            state.mutations.insert(
                id,
                PendingMutation {
                    command_id,
                    started: UnixNanos::from(3),
                    dispatched: true,
                    acknowledgement: None,
                    terms: amendment.then_some((Quantity::from("3.00"), Price::from("0.700000"))),
                },
            );
        }

        let (emitter, mut output) = emitter();
        source.status = VenueStatus::Unknown;
        source.fill_count_fp = FixedPoint(Decimal::from(filled));
        source.remaining_count_fp = FixedPoint(Decimal::from(3 - filled));

        let fills = if filled == 0 {
            vec![]
        } else {
            vec![report(&source, &instrument, emitter.account_id())]
        };

        let before = state.ledger.balance().unwrap();
        assert_eq!(
            state
                .plan_order(&source, &fills, &instrument, &emitter, UnixNanos::from(543))
                .unwrap_err()
                .to_string(),
            "Kalshi fills require authoritative order quantity"
        );
        assert_eq!(state.orders[&id].order, order);
        assert_eq!(
            state.orders[&id].order.has_pending_update_command(),
            amendment
        );
        assert_eq!(
            state.orders[&id].order.has_pending_cancel_command(),
            !amendment
        );
        assert_eq!(state.ledger.balance().unwrap(), before);
        assert_eq!(state.positions[&instrument.id], Decimal::ZERO);
        assert_eq!(
            state.mutations.get(&id).map(|pending| pending.command_id),
            fresh_claim.then_some(command_id)
        );
        assert!(output.try_recv().is_err());
    }

    #[rstest]
    fn unknown_quantity_boundary_waits_for_authoritative_terms(
        #[values(false, true)] restored: bool,
    ) {
        let instrument = instrument();
        let mut order = submitted(&instrument, OrderSide::Buy, "client-a");
        let id = order.client_order_id();
        let command_id = UUID4::new();

        if restored {
            let venue = source(&instrument, OrderSide::Buy);
            order
                .apply(OrderEventAny::Accepted(OrderAccepted::new(
                    order.trader_id(),
                    order.strategy_id(),
                    instrument.id,
                    id,
                    VenueOrderId::from(venue.order_id.as_str()),
                    order.account_id().unwrap(),
                    UUID4::new(),
                    UnixNanos::from(2),
                    UnixNanos::from(2),
                    false,
                )))
                .unwrap();

            let mut pending = OrderPendingUpdate::new(
                order.trader_id(),
                order.strategy_id(),
                instrument.id,
                id,
                order.account_id(),
                UUID4::new(),
                UnixNanos::from(2),
                UnixNanos::from(2),
                false,
                order.venue_order_id(),
            );

            pending.causation_id = Some(command_id);
            order.apply(OrderEventAny::PendingUpdate(pending)).unwrap();
        }

        let mut state = state(order.clone(), &instrument);
        let (emitter, mut output) = emitter();

        if !restored {
            state.mutations.insert(
                id,
                PendingMutation {
                    command_id,
                    started: UnixNanos::from(2),
                    dispatched: true,
                    acknowledgement: None,
                    terms: Some((Quantity::from("3.00"), Price::from("0.600000"))),
                },
            );
        }

        let mut source = source(&instrument, OrderSide::Buy);
        source.status = VenueStatus::Unknown;
        source.fill_count_fp = FixedPoint(Decimal::from(2));
        source.remaining_count_fp = FixedPoint(Decimal::ZERO);
        let fill = report(&source, &instrument, emitter.account_id());
        let before = state.ledger.balance().unwrap();
        assert_eq!(
            state
                .plan_order(
                    &source,
                    std::slice::from_ref(&fill),
                    &instrument,
                    &emitter,
                    UnixNanos::from(543)
                )
                .unwrap_err()
                .to_string(),
            "Kalshi fills require authoritative order quantity"
        );
        assert_eq!(state.orders[&id].order, order);
        assert_eq!(state.positions[&instrument.id], Decimal::ZERO);
        assert_eq!(state.ledger.balance().unwrap(), before);

        if restored {
            assert!(!state.mutations.contains_key(&id));
        } else {
            assert_eq!(state.mutations[&id].command_id, command_id);
        }

        assert!(output.try_recv().is_err());
        source.status = VenueStatus::Resting;
        source.remaining_count_fp = FixedPoint(Decimal::ONE);
        let plan = state
            .plan_order(
                &source,
                &[fill],
                &instrument,
                &emitter,
                UnixNanos::from(544),
            )
            .unwrap()
            .unwrap();
        state.apply_plans(vec![plan], &emitter).unwrap();
        let current = &state.orders[&id].order;
        assert_eq!(current.quantity(), Quantity::from("3.00"));
        assert_eq!(current.filled_qty(), Quantity::from("2.00"));
        assert_eq!(current.leaves_qty(), Quantity::from("1.00"));
        assert_eq!(current.status(), OrderStatus::PartiallyFilled);
        assert_eq!(state.positions[&instrument.id], Decimal::from(2));

        if restored {
            assert!(!state.mutations.contains_key(&id));
        } else {
            assert_eq!(state.mutations[&id].command_id, command_id);
        }

        assert_eq!(output.len(), if restored { 2 } else { 3 });
    }

    #[rstest]
    fn active_ownership_survives_replay_eviction_and_reconnect() {
        let instrument = instrument();
        let order = submitted(&instrument, OrderSide::Buy, "client-a");
        let id = order.client_order_id();
        let mut state = state(order, &instrument);
        let source = source(&instrument, OrderSide::Buy);
        let retained = TradeId::from("retained-fill");
        state.fills.add(retained);
        for i in 0..100_001 {
            state.fills.add(TradeId::new(format!("other-{i}")));
        }

        state.invalidate();
        assert!(!state.fills.contains(&retained));
        assert_eq!(
            state
                .source_order(&source)
                .unwrap()
                .unwrap()
                .client_order_id(),
            id
        );
        assert_eq!(state.orders[&id].order.status(), OrderStatus::Submitted);
    }

    #[rstest]
    #[case(false)]
    #[case(true)]
    fn reconnect_replays_fills_in_time_order_across_orders(#[case] tied: bool) {
        let instrument = instrument();
        let close = submitted(&instrument, OrderSide::Sell, "client-z");
        let reopen = submitted(&instrument, OrderSide::Buy, "client-a");
        let mut state = state(close, &instrument);
        state.restore(reopen);
        state.positions.insert(instrument.id, Decimal::ONE);
        let (emitter, mut output) = emitter();
        let mut closing = source(&instrument, OrderSide::Sell);
        closing.order_id = "z-close".into();
        closing.client_order_id = "client-z".into();
        let mut opening = source(&instrument, OrderSide::Buy);
        opening.order_id = "a-open".into();
        let mut close_fill = report(&closing, &instrument, emitter.account_id());
        close_fill.trade_id = TradeId::from("fill-z-close");
        let mut open_fill = report(&opening, &instrument, emitter.account_id());
        open_fill.trade_id = TradeId::from("fill-a-open");
        open_fill.ts_event = UnixNanos::from(close_fill.ts_event.as_u64() + u64::from(!tied));
        let opening = state
            .plan_order(
                &opening,
                &[open_fill],
                &instrument,
                &emitter,
                UnixNanos::from(543),
            )
            .unwrap()
            .unwrap();
        let closing = state
            .plan_order(
                &closing,
                &[close_fill],
                &instrument,
                &emitter,
                UnixNanos::from(543),
            )
            .unwrap()
            .unwrap();
        state.apply_plans(vec![opening, closing], &emitter).unwrap();
        let mut actual = Vec::new();

        while let Ok(event) = output.try_recv() {
            if let ExecutionEvent::Order(OrderEventAny::Filled(event)) = event {
                actual.push(event.trade_id);
            }
        }

        assert_eq!(
            actual,
            if tied {
                vec![TradeId::from("fill-a-open"), TradeId::from("fill-z-close")]
            } else {
                vec![TradeId::from("fill-z-close"), TradeId::from("fill-a-open")]
            }
        );
        assert_eq!(state.positions[&instrument.id], Decimal::ONE);
    }

    #[rstest]
    fn full_fill_and_stale_terminal_replay_preserve_the_completed_order() {
        let instrument = instrument();
        let mut source = source(&instrument, OrderSide::Buy);
        source.status = VenueStatus::Executed;
        source.fill_count_fp = FixedPoint(Decimal::from(2));
        source.remaining_count_fp = FixedPoint(Decimal::ZERO);
        let mut state = state(
            submitted(&instrument, OrderSide::Buy, "client-a"),
            &instrument,
        );
        let (emitter, mut output) = emitter();
        let mut fill = report(&source, &instrument, emitter.account_id());
        fill.ts_event = UnixNanos::from(fill.ts_event.as_u64() + 1);
        let plan = state
            .plan_order(
                &source,
                std::slice::from_ref(&fill),
                &instrument,
                &emitter,
                UnixNanos::from(543),
            )
            .unwrap()
            .unwrap();
        state.apply_plans(vec![plan], &emitter).unwrap();
        assert_eq!(output.len(), 3);

        while output.try_recv().is_ok() {}
        let mut stale = source.clone();
        stale.status = VenueStatus::Canceled;
        stale.fill_count_fp = FixedPoint(Decimal::ZERO);
        stale.last_update_time = source.created_time.clone();
        assert!(
            state
                .plan_order(&stale, &[], &instrument, &emitter, UnixNanos::from(544))
                .unwrap()
                .is_none()
        );
        let plan = state
            .plan_order(
                &source,
                std::slice::from_ref(&fill),
                &instrument,
                &emitter,
                UnixNanos::from(545),
            )
            .unwrap()
            .unwrap();
        state.apply_plans(vec![plan], &emitter).unwrap();
        let venue_id = VenueOrderId::new_checked(&source.order_id).unwrap();
        state
            .acknowledge(
                ClientOrderId::from("client-a"),
                venue_id,
                UnixNanos::from(546),
                source.fill_count_fp.0,
                &emitter,
            )
            .unwrap();
        assert!(!state.notices_orders.contains_key(&venue_id));
        assert!(output.try_recv().is_err());
        assert!(
            state.orders[&ClientOrderId::from("client-a")]
                .order
                .is_closed()
        );
        assert_eq!(
            state
                .orders
                .get(&ClientOrderId::from("client-a"))
                .unwrap()
                .order
                .status(),
            OrderStatus::Filled
        );
        assert_eq!(state.positions[&instrument.id], Decimal::from(2));
    }

    #[rstest]
    #[case(true)]
    #[case(false)]
    fn external_cached_metadata_routes_reports_and_applies_position_evidence_once(
        #[case] acknowledged: bool,
    ) {
        let instrument = instrument();
        let source = source(&instrument, OrderSide::Buy);
        let mut order = OrderTestBuilder::new(OrderType::Limit)
            .instrument_id(instrument.id)
            .client_order_id(ClientOrderId::from("client-a"))
            .strategy_id(StrategyId::external())
            .side(OrderSide::Buy)
            .quantity(Quantity::from("2.00"))
            .price(Price::from("0.600100"))
            .time_in_force(TimeInForce::Gtc)
            .build();

        let accepted = OrderAccepted::new(
            order.trader_id(),
            order.strategy_id(),
            instrument.id,
            order.client_order_id(),
            VenueOrderId::from("order-a"),
            AccountId::from("KALSHI-007"),
            UUID4::new(),
            timestamp(&source.created_time).unwrap(),
            UnixNanos::from(9),
            false,
        );

        if acknowledged {
            order.apply(OrderEventAny::Accepted(accepted)).unwrap();
        }

        let mut state = state(order, &instrument);
        let (emitter, mut output) = emitter();
        let fill = report(&source, &instrument, emitter.account_id());
        let plan = state
            .plan_order(
                &source,
                std::slice::from_ref(&fill),
                &instrument,
                &emitter,
                UnixNanos::from(543),
            )
            .unwrap()
            .unwrap();
        state.apply_plans(vec![plan], &emitter).unwrap();

        if !acknowledged {
            let ExecutionEvent::Report(ExecutionReport::OrderWithFills(before, fills)) =
                output.try_recv().unwrap()
            else {
                panic!("expected external acceptance report before fill");
            };

            assert_eq!(before.order_status, OrderStatus::Accepted);
            assert_eq!(before.filled_qty, Quantity::from("0.00"));
            assert_eq!(before.quantity, Quantity::from("2.00"));
            assert_eq!(before.price, Some(fill.last_px));
            assert_eq!(before.client_order_id, fill.client_order_id);
            assert_eq!(before.venue_order_id, fill.venue_order_id);
            assert_eq!(fills, Vec::new());
        }

        let ExecutionEvent::Report(ExecutionReport::Fill(actual)) = output.try_recv().unwrap()
        else {
            panic!("expected external fill report");
        };

        assert_eq!(*actual, fill);

        let ExecutionEvent::Report(ExecutionReport::OrderWithFills(order, fills)) =
            output.try_recv().unwrap()
        else {
            panic!("expected external snapshot report");
        };

        assert_eq!(order.order_status, OrderStatus::PartiallyFilled);
        assert_eq!(order.filled_qty, Quantity::from("0.75"));
        assert_eq!(order.quantity, Quantity::from("2.00"));
        assert_eq!(order.client_order_id, Some(ClientOrderId::from("client-a")));
        assert_eq!(order.price, Some(fill.last_px));
        assert_eq!(fills, Vec::new());
        assert!(output.try_recv().is_err());
        let plan = state
            .plan_order(
                &source,
                &[fill],
                &instrument,
                &emitter,
                UnixNanos::from(544),
            )
            .unwrap()
            .unwrap();
        state.apply_plans(vec![plan], &emitter).unwrap();
        assert_eq!(output.len(), 1);
        assert_eq!(state.positions[&instrument.id], "0.75".parse().unwrap());
    }

    #[rstest]
    fn resting_order_plan_retains_its_fill_lookback() {
        let instrument = instrument();
        let (emitter, _) = emitter();
        let state = PrivateState::new();
        let mut source = source(&instrument, OrderSide::Buy);
        source.status = VenueStatus::Resting;
        source.fill_count_fp = FixedPoint(Decimal::ZERO);
        source.remaining_count_fp = FixedPoint(Decimal::ONE);
        source.initial_count_fp = FixedPoint(Decimal::ONE);
        let started_at = UnixNanos::from(100);
        let collected_at = UnixNanos::from(200);
        let order = state
            .recovery_order(&source, &instrument, &emitter, started_at)
            .unwrap()
            .unwrap();

        let plan = state
            .plan_recovered_order(
                &source,
                &[],
                &instrument,
                &emitter,
                collected_at,
                order,
                None,
                false,
            )
            .unwrap()
            .unwrap();

        assert_eq!(plan.result.ts_init(), started_at);
        assert_eq!(plan.external.unwrap().ts_init, collected_at);
    }

    #[rstest]
    #[case::buy(false, true, OrderSide::Buy, "0.75")]
    #[case::partial(false, false, OrderSide::Buy, "0.75")]
    #[case::sell_without_client_id(true, true, OrderSide::Sell, "-0.75")]
    fn unknown_external_recovery_preserves_core_economics_and_owned_context(
        #[case] empty_id: bool,
        #[case] terminal: bool,
        #[case] side: OrderSide,
        #[case] net: &str,
    ) {
        use nautilus_live::testing::ExecutionHarness;
        use nautilus_model::{accounts::AccountAny, events::AccountState};

        let instrument = instrument();
        let (emitter, mut output) = emitter();

        let harness = ExecutionHarness::new(
            emitter.trader_id(),
            "KALSHI".into(),
            emitter.account_id(),
            instrument.clone().into(),
        );

        let account = AccountState::new(
            emitter.account_id(),
            AccountType::Cash,
            Vec::new(),
            Vec::new(),
            true,
            UUID4::new(),
            UnixNanos::from(1),
            UnixNanos::from(1),
            Some(Currency::USD()),
        );

        harness
            .cache()
            .borrow_mut()
            .add_account(AccountAny::from(account))
            .unwrap();
        let owned = submitted(&instrument, side, "owned-order");
        harness
            .cache()
            .borrow_mut()
            .add_order(owned.clone(), None, Some(harness.client_id()), false)
            .unwrap();
        let mut state = state(owned.clone(), &instrument);
        let mut owned_source = source(&instrument, side);
        owned_source.client_order_id = "owned-order".into();
        owned_source.order_id = "owned-venue-order".into();
        assert_eq!(
            state
                .recovery_order(&owned_source, &instrument, &emitter, UnixNanos::from(543))
                .unwrap(),
            Some(owned.clone())
        );

        let mut source = source(&instrument, side);
        if terminal {
            source.status = VenueStatus::Executed;
            source.remaining_count_fp = FixedPoint(Decimal::ZERO);
        }

        if empty_id {
            source.client_order_id.clear();
        }

        let id = ClientOrderId::from(if empty_id { "order-a" } else { "client-a" });
        let mut fill = report(&source, &instrument, emitter.account_id());
        fill.client_order_id = Some(id);

        for iteration in 0..2 {
            let plan = state
                .plan_order(
                    &source,
                    std::slice::from_ref(&fill),
                    &instrument,
                    &emitter,
                    UnixNanos::from(543 + iteration),
                )
                .unwrap()
                .unwrap();
            state.apply_plans(vec![plan], &emitter).unwrap();
            let mut fill_reports = 0;

            while let Ok(event) = output.try_recv() {
                let ExecutionEvent::Report(report) = event else {
                    panic!("external recovery emitted owned order event")
                };

                if let ExecutionReport::Fill(actual) = &report {
                    assert_eq!(actual.as_ref(), &fill);
                    fill_reports += 1;
                }

                harness
                    .exec_engine()
                    .borrow_mut()
                    .reconcile_execution_report(&report);
            }

            assert_eq!(fill_reports, usize::from(iteration == 0));
        }

        let cache = harness.cache().borrow();
        let external = cache.order(&id).unwrap();
        assert_eq!(external.strategy_id(), StrategyId::external());
        assert_eq!(
            external.status(),
            if terminal {
                OrderStatus::Filled
            } else {
                OrderStatus::PartiallyFilled
            }
        );
        assert_eq!(
            external.quantity(),
            Quantity::from(if terminal { "0.75" } else { "2.00" })
        );
        assert_eq!(external.filled_qty(), Quantity::from("0.75"));
        assert_eq!(external.trade_ids(), vec![&fill.trade_id]);
        assert_eq!(external.time_in_force(), TimeInForce::Gtc);
        assert!(!external.is_post_only());
        assert!(!external.is_reduce_only());
        assert_eq!(
            cache.order(&owned.client_order_id()).unwrap().cloned(),
            owned
        );
        let positions = cache.positions_open(
            None,
            Some(&instrument.id),
            None,
            Some(&emitter.account_id()),
            None,
        );
        assert_eq!(positions.len(), 1);
        assert_eq!(positions[0].signed_decimal_qty(), net.parse().unwrap());
        assert_eq!(positions[0].commissions(), vec![fill.commission]);
        assert_eq!(
            positions[0].trade_ids,
            [fill.trade_id].into_iter().collect()
        );
        assert_eq!(state.positions[&instrument.id], net.parse().unwrap());
    }

    #[rstest]
    fn external_local_identity_cannot_replace_an_owned_order() {
        let instrument = instrument();
        let owned = submitted(&instrument, OrderSide::Buy, "order-a");
        let state = state(owned.clone(), &instrument);
        let (emitter, mut output) = emitter();
        let mut source = source(&instrument, OrderSide::Buy);
        source.client_order_id.clear();
        let error = state
            .recovery_order(&source, &instrument, &emitter, UnixNanos::from(543))
            .unwrap_err();
        assert_eq!(
            error.to_string(),
            "recovered order identity conflicts with an existing order"
        );
        assert_eq!(state.orders[&owned.client_order_id()].order, owned);
        assert!(output.try_recv().is_err());
    }

    #[rstest]
    #[case(OrderStatus::Accepted, false, "0")]
    #[case(OrderStatus::Accepted, true, "0")]
    #[case(OrderStatus::Canceled, false, "0")]
    #[case(OrderStatus::Canceled, true, "0")]
    #[case(OrderStatus::PartiallyFilled, false, "0.75")]
    #[case(OrderStatus::PartiallyFilled, true, "0.75")]
    fn restore_preserves_execution_progress_when_timestamps_tie(
        #[case] progressed_status: OrderStatus,
        #[case] cached_ahead: bool,
        #[case] net: &str,
    ) {
        let instrument = instrument();
        let mut source = source(&instrument, OrderSide::Buy);
        let mut state = state(
            submitted(&instrument, OrderSide::Buy, "client-a"),
            &instrument,
        );
        let id = ClientOrderId::from("client-a");
        let ts_event = state.orders[&id].order.ts_last();
        let timestamp = jiff::Timestamp::from_nanosecond(i128::from(ts_event.as_u64())).unwrap();
        source.created_time = Field::Value(timestamp);
        source.last_update_time = Field::Value(timestamp);
        if progressed_status != OrderStatus::PartiallyFilled {
            source.fill_count_fp = FixedPoint(Decimal::ZERO);
            source.remaining_count_fp = FixedPoint(Decimal::from(2));
        }

        if progressed_status == OrderStatus::Canceled {
            source.status = VenueStatus::Canceled;
        }

        let (emitter, mut output) = emitter();

        if progressed_status != OrderStatus::Accepted {
            state
                .acknowledge(
                    id,
                    source.order_id.as_str().into(),
                    ts_event,
                    Decimal::ZERO,
                    &emitter,
                )
                .unwrap();
        }

        let lagging = state.orders[&id].order.clone();

        let fills = if progressed_status == OrderStatus::PartiallyFilled {
            let mut fill = report(&source, &instrument, emitter.account_id());
            fill.ts_event = ts_event;
            vec![fill]
        } else {
            Vec::new()
        };

        let plan = state
            .plan_order(&source, &fills, &instrument, &emitter, UnixNanos::from(543))
            .unwrap()
            .unwrap();
        let progressed = plan.result.clone();
        assert_eq!(lagging.ts_last(), progressed.ts_last());

        if cached_ahead {
            state.restore(progressed.clone());
        } else {
            state.apply_plans(vec![plan], &emitter).unwrap();
            state.restore(lagging);
        }

        assert_eq!(state.orders[&id].order, progressed);

        while output.try_recv().is_ok() {}
        let plan = state
            .plan_order(&source, &fills, &instrument, &emitter, UnixNanos::from(544))
            .unwrap()
            .unwrap();
        state.apply_plans(vec![plan], &emitter).unwrap();
        assert_eq!(state.orders[&id].order.status(), progressed_status);
        assert_eq!(
            state.positions[&instrument.id],
            net.parse::<Decimal>().unwrap()
        );
        assert_eq!(output.len(), 0);
    }

    #[rstest]
    fn new_cached_completed_accounting_rebases_without_applying_cached_fill_again() {
        let instrument = instrument();
        let mut source = source(&instrument, OrderSide::Buy);
        source.status = VenueStatus::Executed;
        source.fill_count_fp = FixedPoint(Decimal::from(2));
        source.remaining_count_fp = FixedPoint(Decimal::ZERO);
        let mut state = state(
            submitted(&instrument, OrderSide::Buy, "client-a"),
            &instrument,
        );
        let (emitter, mut output) = emitter();
        let fill = report(&source, &instrument, emitter.account_id());
        let plan = state
            .plan_order(
                &source,
                std::slice::from_ref(&fill),
                &instrument,
                &emitter,
                UnixNanos::from(543),
            )
            .unwrap()
            .unwrap();
        let cached = plan.result.clone();
        state.apply_plans(vec![plan], &emitter).unwrap();

        while output.try_recv().is_ok() {}
        state
            .ledger
            .refresh("98.799899".parse().unwrap(), HashMap::new())
            .unwrap();
        state.orders.clear();
        state.bindings.clear();
        state.accounted_fills.clear();
        state.fills.clear();
        state.restore(cached);

        // The restored ownership must suppress replay after the FIFO forgets the fill
        state.fills.clear();
        let plan = state
            .plan_order(
                &source,
                &[fill],
                &instrument,
                &emitter,
                UnixNanos::from(544),
            )
            .unwrap()
            .unwrap();
        state.apply_plans(vec![plan], &emitter).unwrap();
        assert_eq!(state.positions[&instrument.id], Decimal::from(2));
        assert_eq!(output.len(), 0);
    }

    #[rstest]
    fn cached_positions_seed_once_until_an_accounting_rebase() {
        let instrument = instrument();
        let mut state = PrivateState::new();
        let cached = vec![
            (instrument.id, Decimal::new(275, 2), UnixNanos::from(123)),
            (instrument.id, Decimal::new(-75, 2), UnixNanos::from(125)),
        ];
        state.seed_positions(cached.clone()).unwrap();
        state.seed_positions(cached).unwrap();
        assert!(state.ledger.total_is_unknown());
        assert_eq!(
            state.positions,
            HashMap::from([(instrument.id, Decimal::from(2))])
        );
        assert_eq!(
            state.positions_ts,
            HashMap::from([(instrument.id, UnixNanos::from(125))])
        );
        state.rebase();
        state
            .seed_positions([(instrument.id, Decimal::new(75, 2), UnixNanos::from(126))])
            .unwrap();
        assert_eq!(
            state.positions,
            HashMap::from([(instrument.id, Decimal::new(75, 2))])
        );
        assert_eq!(
            state.positions_ts,
            HashMap::from([(instrument.id, UnixNanos::from(126))])
        );
    }

    #[rstest]
    fn failed_initial_settlement_preview_keeps_the_opening_net_and_is_retryable() {
        let instrument = instrument();
        let mut state = PrivateState::new();
        state
            .seed_positions([(instrument.id, Decimal::new(75, 2), UnixNanos::from(123))])
            .unwrap();

        let settlement = |ts_event| Settlement {
            instrument_id: instrument.id,
            value: Decimal::ONE,
            ts_event: UnixNanos::from(ts_event),
            net: None,
        };

        let settlements = [settlement(124)];

        let openings = state
            .openings(
                &[],
                &[],
                &settlements,
                &PositionGaps::new(),
                &HashSet::new(),
            )
            .unwrap();
        assert_eq!(
            state
                .preview(&[], &openings.positions, &[settlement(122)])
                .unwrap_err()
                .to_string(),
            "settlement precedes collected execution evidence"
        );
        assert_eq!(state.positions, openings.positions);
        assert_eq!(state.positions_ts[&instrument.id], UnixNanos::from(123));
        let projected = state
            .preview(&[], &openings.positions, &settlements)
            .unwrap();
        assert_eq!(projected[&instrument.id], Decimal::ZERO);
        assert!(state.ledger.total_is_unknown());
        assert_eq!(state.positions, openings.positions);
    }

    #[rstest]
    fn late_fill_after_cancellation_uses_the_retained_owned_context() {
        let instrument = instrument();
        let mut source = source(&instrument, OrderSide::Buy);
        source.status = VenueStatus::Canceled;
        source.remaining_count_fp = FixedPoint(Decimal::ZERO);
        let mut state = state(
            submitted(&instrument, OrderSide::Buy, "client-a"),
            &instrument,
        );
        let (emitter, mut output) = emitter();
        let first = report(&source, &instrument, emitter.account_id());
        let plan = state
            .plan_order(
                &source,
                std::slice::from_ref(&first),
                &instrument,
                &emitter,
                UnixNanos::from(543),
            )
            .unwrap()
            .unwrap();
        state.apply_plans(vec![plan], &emitter).unwrap();

        while output.try_recv().is_ok() {}
        let stale = source.clone();
        source.status = VenueStatus::Executed;
        source.fill_count_fp = FixedPoint(Decimal::from(2));
        source.last_update_time = Field::Value("2026-10-16T08:08:08.800000008Z".parse().unwrap());
        let mut late = first.clone();
        late.trade_id = TradeId::from("late-fill");
        late.last_qty = Quantity::from("1.25");
        late.ts_event = UnixNanos::from(first.ts_event.as_u64() + 1);
        let plan = state
            .plan_order(
                &source,
                &[first, late.clone()],
                &instrument,
                &emitter,
                UnixNanos::from(544),
            )
            .unwrap()
            .unwrap();
        state.apply_plans(vec![plan], &emitter).unwrap();
        assert!(
            matches!(output.try_recv().unwrap(), ExecutionEvent::Order(OrderEventAny::Filled(event)) if event.trade_id == late.trade_id && event.last_qty == late.last_qty && event.client_order_id == ClientOrderId::from("client-a"))
        );
        assert_eq!(output.len(), 0);
        assert_eq!(
            state
                .orders
                .get(&ClientOrderId::from("client-a"))
                .unwrap()
                .order
                .status(),
            OrderStatus::Filled
        );
        assert_eq!(state.positions[&instrument.id], Decimal::from(2));
        assert!(
            state
                .plan_order(&stale, &[], &instrument, &emitter, UnixNanos::from(545))
                .unwrap()
                .is_none()
        );
    }

    #[rstest]
    #[case::order_notice(true)]
    #[case::fill_notice(false)]
    fn canceled_order_waits_for_its_own_notified_fills(#[case] order_notice: bool) {
        let instrument = instrument();
        let mut lagging = source(&instrument, OrderSide::Buy);
        lagging.status = VenueStatus::Canceled;
        lagging.remaining_count_fp = FixedPoint(Decimal::ZERO);
        let mut complete = lagging.clone();
        complete.fill_count_fp = FixedPoint(Decimal::new(125, 2));
        let mut other = lagging.clone();
        other.order_id = "order-b".to_string();
        other.client_order_id = "client-b".to_string();
        other.fill_count_fp = FixedPoint(Decimal::ZERO);
        let mut state = state(
            submitted(&instrument, OrderSide::Buy, "client-a"),
            &instrument,
        );
        state.restore(submitted(&instrument, OrderSide::Buy, "client-b"));
        let (emitter, _output) = emitter();
        let first = report(&lagging, &instrument, emitter.account_id());
        let mut second = first.clone();
        second.trade_id = TradeId::from("fill-b");
        second.last_qty = Quantity::from("0.50");
        second.ts_event = UnixNanos::from(first.ts_event.as_u64() + 1);
        let messages: Value =
            serde_json::from_str(include_str!("../../test_data/websocket_messages.json")).unwrap();

        if order_notice {
            let mut notice = messages["order_updated_payload"].clone();
            notice["order_id"] = serde_json::json!(lagging.order_id);
            notice["fill_count_fp"] = serde_json::json!("1.25");
            state.notice_order(&notice, false).unwrap();
        } else {
            let mut notice = messages["fill_native"]["msg"].clone();
            notice["trade_id"] = serde_json::json!(second.trade_id.as_str());
            notice["fill_id"] = serde_json::json!(second.trade_id.as_str());
            notice["order_id"] = serde_json::json!(lagging.order_id);
            notice["market_ticker"] = serde_json::json!(lagging.ticker);
            state.notice_fill(&notice).unwrap();
        }

        let plan = |source: &VenueOrder, fills: &[FillReport]| {
            state
                .plan_order(source, fills, &instrument, &emitter, UnixNanos::from(543))
                .unwrap()
                .unwrap()
        };

        let trades = |plan: &OrderPlan| {
            plan.fresh
                .iter()
                .map(|(_, fill)| fill.trade_id)
                .collect::<Vec<_>>()
        };

        let held = plan(&lagging, std::slice::from_ref(&first));
        let unrelated = plan(&other, &[]);
        let covered = plan(&complete, &[first.clone(), second.clone()]);

        assert_eq!(trades(&held), [first.trade_id]);
        assert!(held.after.is_empty());
        assert_eq!(held.result.status(), OrderStatus::PartiallyFilled);
        assert!(matches!(
            unrelated.after.as_slice(),
            [OrderEventAny::Canceled(_)]
        ));
        assert_eq!(trades(&covered), [first.trade_id, second.trade_id]);
        assert!(matches!(
            covered.after.as_slice(),
            [OrderEventAny::Canceled(_)]
        ));
    }

    #[rstest]
    fn acknowledgement_after_planning_makes_the_plan_stale() {
        let instrument = instrument();
        let mut source = source(&instrument, OrderSide::Buy);
        source.fill_count_fp = FixedPoint(Decimal::ZERO);
        source.remaining_count_fp = FixedPoint(Decimal::from(2));
        let mut state = state(
            submitted(&instrument, OrderSide::Buy, "client-a"),
            &instrument,
        );
        let (emitter, _output) = emitter();
        let planned = state
            .plan_order(&source, &[], &instrument, &emitter, UnixNanos::from(543))
            .unwrap()
            .unwrap();
        let current_before = state.plan_is_current(&planned);

        state
            .acknowledge(
                ClientOrderId::from("client-a"),
                VenueOrderId::from(source.order_id.as_str()),
                UnixNanos::from(600),
                Decimal::ZERO,
                &emitter,
            )
            .unwrap();
        let replanned = state
            .plan_order(&source, &[], &instrument, &emitter, UnixNanos::from(544))
            .unwrap()
            .unwrap();

        assert!(current_before);
        assert!(!state.plan_is_current(&planned));
        assert!(state.plan_is_current(&replanned));
    }

    #[rstest]
    #[case(true)]
    #[case(false)]
    fn uncertain_amendment_or_cancellation_is_retained_until_authoritative_terminal_evidence(
        #[case] amendment: bool,
    ) {
        let instrument = instrument();
        let mut source = source(&instrument, OrderSide::Buy);
        source.fill_count_fp = FixedPoint(Decimal::ZERO);
        source.remaining_count_fp = FixedPoint(Decimal::from(2));
        let mut state = state(
            submitted(&instrument, OrderSide::Buy, "client-a"),
            &instrument,
        );
        let (emitter, mut output) = emitter();
        let plan = state
            .plan_order(&source, &[], &instrument, &emitter, UnixNanos::from(543))
            .unwrap()
            .unwrap();
        state.apply_plans(vec![plan], &emitter).unwrap();

        while output.try_recv().is_ok() {}
        let mut order = state.orders[&ClientOrderId::from("client-a")].order.clone();

        let pending = if amendment {
            OrderEventAny::PendingUpdate(OrderPendingUpdate::new(
                order.trader_id(),
                order.strategy_id(),
                instrument.id,
                order.client_order_id(),
                order.account_id(),
                UUID4::new(),
                UnixNanos::from(timestamp(&source.last_update_time).unwrap().as_u64() + 1),
                UnixNanos::from(544),
                false,
                order.venue_order_id(),
            ))
        } else {
            OrderEventAny::PendingCancel(OrderPendingCancel::new(
                order.trader_id(),
                order.strategy_id(),
                instrument.id,
                order.client_order_id(),
                order.account_id(),
                UUID4::new(),
                UnixNanos::from(timestamp(&source.last_update_time).unwrap().as_u64() + 1),
                UnixNanos::from(544),
                false,
                order.venue_order_id(),
            ))
        };

        order.apply(pending).unwrap();
        let status = order.status();
        state.restore(order);
        assert!(
            state
                .plan_order(&source, &[], &instrument, &emitter, UnixNanos::from(545))
                .unwrap()
                .is_none()
        );
        assert_eq!(
            state.orders[&ClientOrderId::from("client-a")]
                .order
                .status(),
            status
        );

        if amendment {
            assert_eq!(
                state.check_amendments(&[]).unwrap_err().to_string(),
                "uncertain amendment lacks authoritative terms"
            );
        } else {
            state.check_amendments(&[]).unwrap();
        }

        assert_eq!(output.len(), 0);
        source.status = VenueStatus::Canceled;
        source.remaining_count_fp = FixedPoint(Decimal::ZERO);
        source.last_update_time = Field::Value("2026-10-16T08:08:08.800000008Z".parse().unwrap());
        let plan = state
            .plan_order(&source, &[], &instrument, &emitter, UnixNanos::from(546))
            .unwrap()
            .unwrap();
        state.check_amendments(std::slice::from_ref(&plan)).unwrap();
        state.apply_plans(vec![plan], &emitter).unwrap();
        assert!(
            matches!(output.try_recv().unwrap(), ExecutionEvent::Order(OrderEventAny::Canceled(event)) if event.client_order_id == ClientOrderId::from("client-a") && event.ts_event == timestamp(&source.last_update_time).unwrap())
        );
        assert_eq!(output.len(), 0);
        assert_eq!(
            state
                .orders
                .get(&ClientOrderId::from("client-a"))
                .unwrap()
                .order
                .status(),
            OrderStatus::Canceled
        );
        assert_eq!(state.positions[&instrument.id], Decimal::ZERO);
    }

    #[rstest]
    fn successfully_routed_position_evidence_prevents_an_older_settlement() {
        let instrument = instrument();
        let mut state = state(
            submitted(&instrument, OrderSide::Buy, "client-a"),
            &instrument,
        );
        state.positions.insert(instrument.id, Decimal::new(75, 2));
        state
            .positions_ts
            .insert(instrument.id, UnixNanos::from(100));
        let (closed, output) = emitter();

        let report = PositionStatusReport::new(
            closed.account_id(),
            instrument.id,
            PositionSide::Long,
            Quantity::from("0.75"),
            UnixNanos::from(200),
            UnixNanos::from(210),
            None,
            None,
            None,
        );

        drop(output);
        assert!(state.apply_position(report.clone(), &closed).is_err());
        assert_eq!(state.positions_ts[&instrument.id], UnixNanos::from(100));
        let (emitter, mut output) = emitter();
        state.apply_position(report.clone(), &emitter).unwrap();

        let ExecutionEvent::Report(ExecutionReport::Position(actual)) = output.try_recv().unwrap()
        else {
            panic!("expected current position report");
        };

        assert_eq!(*actual, report);
        assert_eq!(state.positions_ts[&instrument.id], UnixNanos::from(200));
        assert_eq!(
            state
                .preview(
                    &[],
                    &state.positions,
                    &[Settlement {
                        instrument_id: instrument.id,
                        value: Decimal::ONE,
                        ts_event: UnixNanos::from(150),
                        net: None
                    }],
                )
                .unwrap_err()
                .to_string(),
            "settlement precedes collected execution evidence"
        );
        assert_eq!(
            state
                .settle(
                    &instrument,
                    Decimal::ONE,
                    UnixNanos::from(150),
                    UnixNanos::from(211),
                    &emitter
                )
                .unwrap_err()
                .to_string(),
            "settlement precedes collected execution evidence"
        );
        assert_eq!(state.positions[&instrument.id], Decimal::new(75, 2));
        assert_eq!(output.len(), 0);
    }

    #[rstest]
    fn authoritative_reduction_to_already_filled_quantity_closes_without_another_fill() {
        let instrument = instrument();
        let mut source = source(&instrument, OrderSide::Buy);
        let mut state = state(
            submitted(&instrument, OrderSide::Buy, "client-a"),
            &instrument,
        );
        let (emitter, mut output) = emitter();
        let fill = report(&source, &instrument, emitter.account_id());
        let plan = state
            .plan_order(
                &source,
                std::slice::from_ref(&fill),
                &instrument,
                &emitter,
                UnixNanos::from(543),
            )
            .unwrap()
            .unwrap();
        state.apply_plans(vec![plan], &emitter).unwrap();

        while output.try_recv().is_ok() {}
        let id = ClientOrderId::from("client-a");
        let total: Decimal = "99.550024".parse().unwrap();
        state
            .ledger
            .refresh(
                total,
                HashMap::from([(ReservationId::Client(id), Decimal::new(5, 1))]),
            )
            .unwrap();
        source.status = VenueStatus::Executed;
        source.remaining_count_fp = FixedPoint(Decimal::ZERO);
        source.last_update_time = Field::Value("2026-10-16T08:08:08.800000008Z".parse().unwrap());
        let plan = state
            .plan_order(
                &source,
                &[fill],
                &instrument,
                &emitter,
                UnixNanos::from(544),
            )
            .unwrap()
            .unwrap();
        state.apply_plans(vec![plan], &emitter).unwrap();
        assert!(
            matches!(output.try_recv().unwrap(), ExecutionEvent::Order(OrderEventAny::Updated(event)) if event.quantity == Quantity::from("0.75") && event.reconciliation)
        );
        assert_eq!(output.len(), 0);
        assert!(state.orders[&id].order.is_closed());
        assert_eq!(
            state.orders.get(&id).unwrap().order.status(),
            OrderStatus::Filled
        );
        assert_eq!(
            state.orders.get(&id).unwrap().order.filled_qty(),
            Quantity::from("0.75")
        );
        assert_eq!(state.positions[&instrument.id], Decimal::new(75, 2));
        let balance = state.ledger.balance().unwrap();
        assert_eq!(balance.total.as_decimal(), total);
        assert_eq!(balance.locked.as_decimal(), Decimal::ZERO);
        assert_eq!(balance.free.as_decimal(), total);
    }

    #[rstest]
    fn position_notice_counts_new_and_retained_plans_once() {
        let instrument = instrument();
        let owned = submitted(&instrument, OrderSide::Buy, "buy");
        let mut state = state(owned, &instrument);
        let (emitter, _output) = emitter();
        let mut plans = Vec::new();

        for (side, id) in [(OrderSide::Buy, "buy"), (OrderSide::Sell, "sell")] {
            let mut source = source(&instrument, side);
            source.client_order_id = id.into();
            source.order_id = format!("venue-{id}");
            source.status = VenueStatus::Executed;
            source.remaining_count_fp = FixedPoint(Decimal::ZERO);
            let mut fill = report(&source, &instrument, emitter.account_id());
            fill.trade_id = TradeId::from(id);
            fill.commission = Money::from("0 USD");

            if id == "buy" {
                let plan = state
                    .plan_order(
                        &source,
                        std::slice::from_ref(&fill),
                        &instrument,
                        &emitter,
                        UnixNanos::from(543),
                    )
                    .unwrap()
                    .unwrap();
                state.apply_plans(vec![plan], &emitter).unwrap();
            }

            plans.push(
                state
                    .plan_order(
                        &source,
                        &[fill],
                        &instrument,
                        &emitter,
                        UnixNanos::from(543),
                    )
                    .unwrap()
                    .unwrap(),
            );
        }

        let fixtures: Value =
            serde_json::from_str(include_str!("../../test_data/rest_responses.json")).unwrap();
        let mut position: MarketPosition =
            serde_json::from_value(fixtures["positions"]["market_positions"][0].clone()).unwrap();
        position.ticker = instrument.id.symbol.to_string();
        position.position_fp = FixedPoint(Decimal::ZERO);
        position.realized_pnl_dollars = FixedPoint(Decimal::ZERO);
        position.fees_paid_dollars = FixedPoint(Decimal::ZERO);
        state.notices_positions.insert(
            instrument.id,
            PositionNotice {
                volume: Decimal::new(150, 2),
                economics: Some(PositionEconomics {
                    position_fp: position.position_fp,
                    realized_pnl_dollars: position.realized_pnl_dollars,
                    fees_paid_dollars: position.fees_paid_dollars,
                }),
                sequence: 0,
            },
        );

        let snapshot = super::super::KalshiExecutionSnapshot {
            orders: Vec::new(),
            fills: Vec::new(),
            positions: vec![position],
            positions_settled: Vec::new(),
            cutoff: serde_json::from_value(fixtures["cutoff"].clone()).unwrap(),
            lookback_start: Some(state.start),
            ts_init: UnixNanos::from(543),
        };

        assert_eq!(
            state
                .check_notices(
                    &snapshot,
                    &plans[..1],
                    &RecoveryNotices::default(),
                    u64::MAX
                )
                .result
                .unwrap_err()
                .to_string(),
            "REST recovery does not yet cover notified traded volume"
        );
        state
            .check_notices(&snapshot, &plans, &RecoveryNotices::default(), u64::MAX)
            .result
            .unwrap();
        assert_eq!(state.orders.len(), 1);
        state
            .notices_positions
            .get_mut(&instrument.id)
            .unwrap()
            .volume = Decimal::new(225, 2);
        assert_eq!(
            state
                .check_notices(&snapshot, &plans, &RecoveryNotices::default(), u64::MAX)
                .result
                .unwrap_err()
                .to_string(),
            "REST recovery does not yet cover notified traded volume"
        );
        state
            .notices_positions
            .get_mut(&instrument.id)
            .unwrap()
            .volume = Decimal::new(150, 2);
        state.apply_plans(plans, &emitter).unwrap();
        state
            .check_notices(&snapshot, &[], &RecoveryNotices::default(), u64::MAX)
            .result
            .unwrap();
        state
            .notices_positions
            .get_mut(&instrument.id)
            .unwrap()
            .volume = Decimal::new(225, 2);
        assert_eq!(
            state
                .check_notices(&snapshot, &[], &RecoveryNotices::default(), u64::MAX)
                .result
                .unwrap_err()
                .to_string(),
            "REST recovery does not yet cover notified traded volume"
        );
    }

    #[rstest]
    fn fill_notice_requires_market_identity() {
        let mut state = PrivateState::new();
        let notice =
            serde_json::from_str::<Value>(include_str!("../../test_data/websocket_messages.json"))
                .unwrap()["fill_without_market"]
                .clone();
        let notice = serde_json::from_value(notice).unwrap();

        let error = state.notice(&notice, false).unwrap_err();

        assert_eq!(
            error.to_string(),
            "private fill notification lacks market identity"
        );
        assert_eq!(state.notices_fills.len(), 1);
        assert!(
            state.notices_fills[&TradeId::from("current-fill")]
                .instrument
                .is_none(),
            "malformed fill must retain identity without an instrument bypass"
        );
        assert_eq!(state.start, UnixNanos::from(1_792_112_523_000_000_000));
        let fixtures: Value =
            serde_json::from_str(include_str!("../../test_data/rest_responses.json")).unwrap();

        let snapshot = super::super::KalshiExecutionSnapshot {
            orders: Vec::new(),
            fills: Vec::new(),
            positions: Vec::new(),
            positions_settled: Vec::new(),
            cutoff: serde_json::from_value(fixtures["cutoff"].clone()).unwrap(),
            lookback_start: Some(state.start),
            ts_init: UnixNanos::from(u64::MAX - 1000),
        };

        assert_eq!(
            state
                .check_notices(&snapshot, &[], &RecoveryNotices::default(), u64::MAX)
                .result
                .unwrap_err()
                .to_string(),
            "REST recovery does not yet cover received fill identities"
        );
    }

    #[rstest]
    #[case::matching_terms(None, false, VenueStatus::Resting, VenueStatus::Resting, true)]
    #[case::unversioned_amendment(None, true, VenueStatus::Resting, VenueStatus::Resting, false)]
    #[case::same_millisecond_amendment(
        Some(0),
        true,
        VenueStatus::Resting,
        VenueStatus::Resting,
        false
    )]
    #[case::newer_rest_order(Some(1), true, VenueStatus::Resting, VenueStatus::Resting, true)]
    #[case::unknown_matching_terms(None, false, VenueStatus::Unknown, VenueStatus::Resting, true)]
    #[case::unknown_conflicting_terms(
        None,
        true,
        VenueStatus::Unknown,
        VenueStatus::Resting,
        false
    )]
    #[case::unmapped_rest_matches(None, false, VenueStatus::Unknown, VenueStatus::Unknown, true)]
    #[case::unmapped_rest_conflicts(None, true, VenueStatus::Unknown, VenueStatus::Unknown, false)]
    fn concurrent_order_notice_requires_fresh_reservation_terms(
        #[case] notice_age_ms: Option<u64>,
        #[case] amended: bool,
        #[case] notice_status: VenueStatus,
        #[case] rest_status: VenueStatus,
        #[case] covered: bool,
    ) {
        let mut order = source(&instrument(), OrderSide::Buy);
        order.status = rest_status;
        let mut wire = serde_json::to_value(&order).unwrap();
        wire["status"] = serde_json::to_value(notice_status).unwrap();
        if amended {
            wire["remaining_count_fp"] = serde_json::json!("2.00");
            wire["yes_price_dollars"] = serde_json::json!("0.7000");
        }

        let updated = timestamp(&order.last_update_time).unwrap().as_millis();

        if let Some(age) = notice_age_ms {
            wire["last_updated_ts_ms"] = serde_json::json!(updated - age);
        }

        let notice = KalshiWsMessage::UserOrder(KalshiDataMessage {
            id: None,
            sid: 1,
            seq: None,
            sending_ts_ms: None,
            msg: wire,
        });

        let fixtures: Value =
            serde_json::from_str(include_str!("../../test_data/rest_responses.json")).unwrap();

        let snapshot = super::super::KalshiExecutionSnapshot {
            orders: vec![order],
            fills: Vec::new(),
            positions: Vec::new(),
            positions_settled: Vec::new(),
            cutoff: serde_json::from_value(fixtures["cutoff"].clone()).unwrap(),
            lookback_start: None,
            ts_init: UnixNanos::from(543),
        };

        let mut state = PrivateState::new();
        state.notice(&notice, true).unwrap();
        let mut concurrent = RecoveryNotices::default();
        concurrent.record(&notice).unwrap();

        let result = state
            .check_notices(&snapshot, &[], &concurrent, u64::MAX)
            .result
            .map_err(|e| e.to_string());

        assert_eq!(
            result,
            if covered {
                Ok(())
            } else {
                Err("REST order does not yet cover notified order terms".to_owned())
            }
        );
    }

    #[rstest]
    #[case::inflight_notice(false, None)]
    #[case::triggering_notice(true, None)]
    #[case::conflicts_resolved_by_cancel(false, Some(VenueStatus::Canceled))]
    #[case::conflicts_resolved_by_fill(false, Some(VenueStatus::Executed))]
    fn order_terms_remain_pending_across_recovery_attempts(
        #[case] triggers_recovery: bool,
        #[case] terminal: Option<VenueStatus>,
    ) {
        let instrument = instrument();
        let mut resting = source(&instrument, OrderSide::Buy);
        resting.status = VenueStatus::Resting;
        resting.yes_price_dollars = FixedPoint(Decimal::new(40, 2));
        let mut unrelated = resting.clone();
        unrelated.order_id = "unrelated-order".into();
        unrelated.client_order_id = "unrelated-client".into();
        let fixtures: Value =
            serde_json::from_str(include_str!("../../test_data/rest_responses.json")).unwrap();

        let mut snapshot = super::super::KalshiExecutionSnapshot {
            orders: vec![resting.clone(), unrelated.clone()],
            fills: Vec::new(),
            positions: Vec::new(),
            positions_settled: Vec::new(),
            cutoff: serde_json::from_value(fixtures["cutoff"].clone()).unwrap(),
            lookback_start: None,
            ts_init: UnixNanos::from(543),
        };

        let notice = |order: &VenueOrder| {
            KalshiWsMessage::UserOrder(KalshiDataMessage {
                id: None,
                sid: 1,
                seq: None,
                sending_ts_ms: None,
                msg: serde_json::to_value(order).unwrap(),
            })
        };

        let mut state = PrivateState::new();

        let amend = {
            let mut amended = resting;
            amended.yes_price_dollars = FixedPoint(Decimal::new(60, 2));
            amended
        };

        let amended = notice(&amend);
        state.notice(&amended, !triggers_recovery).unwrap();

        assert_eq!(
            state
                .check_notices(&snapshot, &[], &RecoveryNotices::default(), u64::MAX)
                .result
                .unwrap_err()
                .to_string(),
            "REST order does not yet cover notified order terms",
        );

        state.invalidate();
        let mut retry = RecoveryNotices::default();
        let unrelated = notice(&unrelated);
        state.notice(&unrelated, true).unwrap();
        retry.record(&unrelated).unwrap();

        assert_eq!(
            state
                .check_notices(&snapshot, &[], &retry, u64::MAX)
                .result
                .unwrap_err()
                .to_string(),
            "REST order does not yet cover notified order terms",
        );

        snapshot.orders[0] = amend;
        if let Some(terminal) = terminal {
            let mut another = snapshot.orders[0].clone();
            another.yes_price_dollars = FixedPoint(Decimal::new(70, 2));
            let later = notice(&another);
            state.notice(&later, true).unwrap();
            retry.record(&later).unwrap();

            assert_eq!(
                state
                    .check_notices(&snapshot, &[], &retry, u64::MAX)
                    .result
                    .unwrap_err()
                    .to_string(),
                "REST order does not yet cover notified order terms",
            );

            let confirmed = timestamp(&another.last_update_time).unwrap();
            snapshot.orders[0].last_update_time = Field::Value(
                jiff::Timestamp::from_nanosecond(i128::from(confirmed.as_u64()) - 1).unwrap(),
            );
            assert_eq!(
                state
                    .check_notices(&snapshot, &[], &retry, u64::MAX)
                    .result
                    .unwrap_err()
                    .to_string(),
                "REST order does not yet cover notified update time",
            );

            snapshot.orders[0] = another;
            assert_eq!(
                state
                    .check_notices(&snapshot, &[], &retry, u64::MAX)
                    .result
                    .unwrap_err()
                    .to_string(),
                "REST order does not yet cover notified order terms",
            );
            snapshot.orders[0].status = terminal;
            snapshot.orders[0].client_order_id = "amended-client-id".into();
            if terminal == VenueStatus::Executed {
                snapshot.orders[0].fill_count_fp = FixedPoint(Decimal::ONE);
            }

            snapshot.orders[0].remaining_count_fp = FixedPoint(Decimal::ZERO);
        }

        state
            .check_notices(&snapshot, &[], &retry, u64::MAX)
            .result
            .unwrap();
    }

    #[rstest]
    #[case::client_conflict("client", false)]
    #[case::matching_client("client", true)]
    #[case::alias_conflict("alias", false)]
    #[case::matching_alias("alias", true)]
    #[case::numeric_order("numeric_order", false)]
    fn independent_review_sparse_sequence(#[case] kind: &str, #[case] valid: bool) {
        let instrument = instrument();
        let source = source(&instrument, OrderSide::Buy);
        let (emitter, _events) = emitter();
        let mut state = state(bound_buy(&instrument, &source), &instrument);
        let report = report(&source, &instrument, emitter.account_id());
        let fixtures: Value =
            serde_json::from_str(include_str!("../../test_data/rest_responses.json")).unwrap();
        let mut fill: Fill = serde_json::from_value(fixtures["fills"]["fills"][0].clone()).unwrap();
        fill.ticker.clone_from(&source.ticker);
        fill.market_ticker.clone_from(&source.ticker);
        fill.order_id.clone_from(&source.order_id);
        let trade = report.trade_id;
        let venue = report.venue_order_id;
        let mut wire = serde_json::json!({
            "trade_id": trade.as_str(),
            "market_ticker": source.ticker,
        });

        wire["client_order_id"] = source.client_order_id.clone().into();
        let snapshot = super::super::KalshiExecutionSnapshot {
            orders: Vec::new(),
            fills: vec![fill],
            positions: Vec::new(),
            positions_settled: Vec::new(),
            cutoff: serde_json::from_value(fixtures["cutoff"].clone()).unwrap(),
            lookback_start: None,
            ts_init: report.ts_init,
        };
        let notices = RecoveryNotices::default();
        state.notice_fill(&wire).unwrap();
        let cutoff = state.begin_recovery();
        let coverage = state.check_notices(&snapshot, &[], &notices, cutoff);

        coverage.result.unwrap();
        let gaps = PositionGaps::from([(instrument.id, Default::default())]);
        state.clear_notices(cutoff, &gaps, |seq| coverage.covered.contains(&seq));
        assert_eq!(state.notices_fills[&trade].rest_order, Some(venue));
        match (kind, valid) {
            ("client", false) => wire["client_order_id"] = "wrong-client".into(),
            ("client", true) => {}
            ("alias", true) => wire["fill_id"] = trade.as_str().into(),
            ("alias", false) => wire["fill_id"] = "other-fill".into(),
            ("numeric_order", false) => wire["order_id"] = 17.into(),
            _ => unreachable!(),
        }
        let ingestion = state.notice_fill(&wire);
        let new = state.begin_recovery();
        let observed = state.check_notices(&snapshot, &[], &notices, new);
        let plan = state
            .plan_order(&source, &[report], &instrument, &emitter, snapshot.ts_init)
            .unwrap()
            .unwrap();
        state.apply_plans(vec![plan], &emitter).unwrap();
        state.clear_notices(new, &PositionGaps::new(), |seq| {
            observed.covered.contains(&seq)
        });
        let held = state.notices_fills.contains_key(&trade);
        assert!(
            new > cutoff && held != valid && observed.result.is_ok() == valid,
            "kind={kind} valid={valid} old={cutoff} new={new} ingestion={ingestion:?} coverage={:?} held={held}",
            observed.result,
        );
    }
    // NEW SPEC TESTS — precise R2 rules (2026-12-08 investigation).
    // Insert immediately after `independent_review_sparse_sequence` in
    // crates/adapters/kalshi/src/execution/context.rs `mod tests`.
    // These tests assert the STORED notice fields (not only coverage outcome):
    // rule (a) a new sequence carries only its own supplied identities,
    // rule (b) a conflicting sequence stays pending,
    // rule (c) a present-but-malformed identity is supplied INVALID, not absent,
    // rule (d) a validation error before sequence assignment retains the notice
    // as a pending sequence instead of leaving the previous binding in place.

    #[rstest]
    #[case::client_conflict_keeps_own_identity("client_conflict")]
    #[case::venue_order_conflict_keeps_own_identity("venue_order_conflict")]
    #[case::venue_order_omitted_stays_omitted("venue_order_omitted")]
    #[case::numeric_order_is_invalid_not_absent("numeric_order")]
    #[case::alias_error_retains_pending_sequence("alias_error")]
    fn r2_precise_identity_rules(#[case] kind: &str) {
        let instrument = instrument();
        let source = source(&instrument, OrderSide::Buy);
        let (emitter, _events) = emitter();
        let mut state = state(bound_buy(&instrument, &source), &instrument);
        let report = report(&source, &instrument, emitter.account_id());
        let fixtures: Value =
            serde_json::from_str(include_str!("../../test_data/rest_responses.json")).unwrap();
        let mut fill: Fill = serde_json::from_value(fixtures["fills"]["fills"][0].clone()).unwrap();
        fill.ticker.clone_from(&source.ticker);
        fill.market_ticker.clone_from(&source.ticker);
        fill.order_id.clone_from(&source.order_id);
        let trade = report.trade_id;
        let venue = report.venue_order_id;
        // First notice carries the full identity so the previous sequence binds it.
        let mut wire = serde_json::json!({
            "trade_id": trade.as_str(),
            "market_ticker": source.ticker,
            "order_id": source.order_id,
            "client_order_id": source.client_order_id,
        });
        let snapshot = super::super::KalshiExecutionSnapshot {
            orders: Vec::new(),
            fills: vec![fill],
            positions: Vec::new(),
            positions_settled: Vec::new(),
            cutoff: serde_json::from_value(fixtures["cutoff"].clone()).unwrap(),
            lookback_start: None,
            ts_init: report.ts_init,
        };
        let notices = RecoveryNotices::default();
        state.notice_fill(&wire).unwrap();
        let cutoff = state.begin_recovery();
        let coverage = state.check_notices(&snapshot, &[], &notices, cutoff);
        coverage.result.unwrap();
        let gaps = PositionGaps::from([(instrument.id, Default::default())]);
        state.clear_notices(cutoff, &gaps, |seq| coverage.covered.contains(&seq));
        assert_eq!(state.notices_fills[&trade].rest_order, Some(venue));

        // Second notice for the same trade and ticker.
        match kind {
            "client_conflict" => wire["client_order_id"] = "wrong-client".into(),
            "venue_order_conflict" => wire["order_id"] = "other-order".into(),
            "venue_order_omitted" => {
                wire.as_object_mut().unwrap().remove("order_id");
            }
            "numeric_order" => wire["order_id"] = 17.into(),
            "alias_error" => wire["fill_id"] = "other-fill".into(),
            _ => unreachable!(),
        }
        let ingestion = state.notice_fill(&wire);
        let new = state.begin_recovery();

        match kind {
            "client_conflict" => {
                ingestion.unwrap();
                assert_eq!(
                    state.notices_fills[&trade].client,
                    Some(ClientOrderId::from("wrong-client")),
                    "new sequence must carry its own supplied client, not the previous one"
                );
                assert!(state.notices_fills[&trade].conflicted);
            }
            "venue_order_conflict" => {
                ingestion.unwrap();
                assert_eq!(
                    state.notices_fills[&trade].order,
                    Some(VenueOrderId::from("other-order")),
                    "new sequence must carry its own supplied venue order, not the previous one"
                );
                assert!(state.notices_fills[&trade].conflicted);
            }
            "venue_order_omitted" => {
                ingestion.unwrap();
                assert_eq!(
                    state.notices_fills[&trade].order, None,
                    "an omitted venue order stays omitted, never inherited"
                );
                assert_eq!(
                    state.notices_fills[&trade].rest_order, None,
                    "a new sequence starts with no REST binding"
                );
            }
            "numeric_order" => {
                ingestion.unwrap();
                assert!(
                    state.notices_fills[&trade].invalid_identity,
                    "a present numeric order_id is a supplied INVALID identity, not absent"
                );
            }
            "alias_error" => {
                assert!(
                    ingestion.is_err(),
                    "a conflicting fill_id alias must error at ingestion"
                );
                assert!(
                    new > cutoff,
                    "the errored notice must still be retained as a new pending sequence"
                );
                assert!(
                    state.notices_fills[&trade].conflicted,
                    "the validation result must be recorded on the retained sequence"
                );
            }
            _ => unreachable!(),
        }

        let observed = state.check_notices(&snapshot, &[], &notices, new);
        if kind == "venue_order_omitted" {
            // Omission is coverable: the sparse notice binds on its own evidence.
            observed.result.unwrap();
            assert!(observed.covered.contains(&new));
            assert_eq!(state.notices_fills[&trade].rest_order, Some(venue));
            state.clear_notices(new, &PositionGaps::new(), |seq| {
                observed.covered.contains(&seq)
            });
            assert!(
                !state.notices_fills.contains_key(&trade),
                "a covered sparse notice clears normally"
            );
            return;
        }
        assert!(
            observed.result.is_err(),
            "kind={kind} coverage must fail for the conflicting/invalid sequence"
        );
        assert!(
            !observed.covered.contains(&new),
            "kind={kind} the new sequence must not be covered"
        );
        state.clear_notices(new, &PositionGaps::new(), |seq| {
            observed.covered.contains(&seq)
        });
        assert!(
            state.notices_fills.contains_key(&trade),
            "kind={kind} the conflicting/invalid notice must stay held pending"
        );
    }
    #[rstest]
    #[case::retained_plan(false, None)]
    #[case::accounted_execution(true, None)]
    #[case::conflicting_order(false, Some(("order_id", "other-order")))]
    #[case::conflicting_client(false, Some(("client_order_id", "other-client")))]
    #[case::conflicting_ticker(false, Some(("market_ticker", "OTHER-MARKET")))]
    fn sparse_fill_notice_binds_and_covers_its_own_sequence(
        #[case] accounted: bool,
        #[case] conflict: Option<(&str, &str)>,
    ) {
        let instrument = instrument();
        let source = source(&instrument, OrderSide::Buy);
        let (emitter, mut output) = emitter();
        let mut state = state(bound_buy(&instrument, &source), &instrument);
        let report = report(&source, &instrument, emitter.account_id());
        let fixtures: Value =
            serde_json::from_str(include_str!("../../test_data/rest_responses.json")).unwrap();
        let mut fill: Fill = serde_json::from_value(fixtures["fills"]["fills"][0].clone()).unwrap();
        fill.ticker.clone_from(&source.ticker);
        fill.market_ticker.clone_from(&source.ticker);
        fill.order_id.clone_from(&source.order_id);
        let trade = report.trade_id;
        let venue = report.venue_order_id;
        let mut wire = serde_json::json!({
            "trade_id": trade.as_str(),
            "market_ticker": source.ticker,
        });
        if let Some((key, value)) = conflict {
            wire[key] = value.into();
        }

        let mut snapshot = super::super::KalshiExecutionSnapshot {
            orders: Vec::new(),
            fills: vec![fill],
            positions: Vec::new(),
            positions_settled: Vec::new(),
            cutoff: serde_json::from_value(fixtures["cutoff"].clone()).unwrap(),
            lookback_start: None,
            ts_init: report.ts_init,
        };
        let notices = RecoveryNotices::default();
        state.notice_fill(&wire).unwrap();
        let cutoff = state.begin_recovery();
        let coverage = state.check_notices(&snapshot, &[], &notices, cutoff);

        if conflict.is_some() {
            assert!(coverage.result.is_err());
            assert!(!coverage.covered.contains(&cutoff));
            assert_eq!(state.notices_fills[&trade].rest_order, None);
            return;
        }

        coverage.result.unwrap();
        assert!(coverage.covered.contains(&cutoff));
        assert_eq!(state.notices_fills[&trade].order, None);
        assert_eq!(state.notices_fills[&trade].rest_order, Some(venue));
        let gaps = PositionGaps::from([(instrument.id, Default::default())]);
        state.clear_notices(cutoff, &gaps, |seq| coverage.covered.contains(&seq));
        assert_eq!(state.notices_fills[&trade].sequence, cutoff);

        let plan = state
            .plan_order(&source, &[report], &instrument, &emitter, snapshot.ts_init)
            .unwrap()
            .unwrap();
        let mut plans = vec![plan];
        if accounted {
            state
                .apply_plans(std::mem::take(&mut plans), &emitter)
                .unwrap();
        }
        let rest = std::mem::take(&mut snapshot.fills);
        let coverage = state.check_notices(&snapshot, &plans, &notices, cutoff);
        coverage.result.unwrap();
        assert!(coverage.covered.contains(&cutoff));

        state.notice_fill(&wire).unwrap();
        let newer = state.begin_recovery();
        assert!(newer > cutoff);
        assert_eq!(state.notices_fills[&trade].rest_order, None);
        state.clear_notices(cutoff, &PositionGaps::new(), |seq| {
            coverage.covered.contains(&seq)
        });
        let uncovered = state.check_notices(&snapshot, &plans, &notices, newer);
        assert!(uncovered.result.is_err());
        assert!(!uncovered.covered.contains(&newer));

        snapshot.fills = rest;
        let coverage = state.check_notices(&snapshot, &plans, &notices, newer);
        coverage.result.unwrap();
        state.apply_plans(plans, &emitter).unwrap();
        state.clear_notices(newer, &PositionGaps::new(), |seq| {
            coverage.covered.contains(&seq)
        });
        assert!(!state.notices_fills.contains_key(&trade));
        assert_eq!(
            std::iter::from_fn(|| output.try_recv().ok())
                .filter(|event| matches!(event, ExecutionEvent::Order(OrderEventAny::Filled(fill)) if fill.trade_id == trade))
                .count(),
            1,
        );
    }

    #[rstest]
    #[case::covered_fills(false)]
    #[case::missing_fill(true)]
    fn confirmed_order_terms_accept_a_newer_rest_version_across_retries(
        #[case] missing_fill: bool,
    ) {
        let mut order = source(&instrument(), OrderSide::Buy);
        order.status = VenueStatus::Resting;
        let wire = serde_json::to_value(&order).unwrap();
        let fixtures: Value =
            serde_json::from_str(include_str!("../../test_data/rest_responses.json")).unwrap();

        let mut snapshot = super::super::KalshiExecutionSnapshot {
            orders: vec![order.clone()],
            fills: Vec::new(),
            positions: Vec::new(),
            positions_settled: Vec::new(),
            cutoff: serde_json::from_value(fixtures["cutoff"].clone()).unwrap(),
            lookback_start: None,
            ts_init: UnixNanos::from(543),
        };

        let mut state = PrivateState::new();
        state.notice_order(&wire, false).unwrap();
        let notices = RecoveryNotices::default();

        if missing_fill {
            let fill: Fill = serde_json::from_value(fixtures["fills"]["fills"][0].clone()).unwrap();
            state
                .notice_fill(&serde_json::json!({
                    "trade_id": fill.fill_id,
                    "market_ticker": fill.ticker,
                }))
                .unwrap();
            assert_eq!(
                state
                    .check_notices(&snapshot, &[], &notices, u64::MAX)
                    .result
                    .unwrap_err()
                    .to_string(),
                "REST recovery does not yet cover received fill identities",
            );
            snapshot.fills.push(fill);
        } else {
            state
                .check_notices(&snapshot, &[], &notices, u64::MAX)
                .result
                .unwrap();
        }

        state.invalidate();

        snapshot.orders[0].yes_price_dollars = FixedPoint(Decimal::new(70, 2));
        assert_eq!(
            state
                .check_notices(&snapshot, &[], &notices, u64::MAX)
                .result
                .unwrap_err()
                .to_string(),
            "REST order does not yet cover notified order terms",
        );

        let first_version = timestamp(&order.last_update_time).unwrap();
        snapshot.orders[0].last_update_time = Field::Value(
            jiff::Timestamp::from_nanosecond(i128::from(first_version.as_u64()) + 1).unwrap(),
        );
        snapshot.orders[0].client_order_id = "amended-client-id".into();
        state
            .check_notices(&snapshot, &[], &notices, u64::MAX)
            .result
            .unwrap();
        state.invalidate();

        let newer = std::mem::replace(&mut snapshot.orders[0], order);
        assert_eq!(
            state
                .check_notices(&snapshot, &[], &notices, u64::MAX)
                .result
                .unwrap_err()
                .to_string(),
            "REST order does not yet cover notified update time",
        );

        state.notice_order(&wire, false).unwrap();
        snapshot.orders[0] = newer;
        assert_eq!(
            state
                .check_notices(&snapshot, &[], &notices, u64::MAX)
                .result
                .unwrap_err()
                .to_string(),
            "REST order does not yet cover notified order terms",
        );
    }

    #[rstest]
    #[case::new_terms(false, false, false)]
    #[case::repeated_terms(true, false, false)]
    #[case::partial_notice(false, true, false)]
    #[case::partial_notice_same_millisecond(false, true, true)]
    fn stale_rest_does_not_confirm_terms_after_an_uncovered_notice(
        #[case] repeat: bool,
        #[case] partial: bool,
        #[case] same_millisecond: bool,
    ) {
        let mut original = source(&instrument(), OrderSide::Buy);
        original.status = VenueStatus::Resting;
        original.yes_price_dollars = FixedPoint(Decimal::new(40, 2));
        let mut amended = original.clone();
        amended.yes_price_dollars = FixedPoint(Decimal::new(60, 2));

        let mut state = PrivateState::new();
        if repeat {
            state
                .notice_order(&serde_json::to_value(&amended).unwrap(), true)
                .unwrap();
        }

        let version = timestamp(&original.last_update_time).unwrap();

        let first = if partial {
            serde_json::json!({
                "order_id": original.order_id,
                "fill_count_fp": "0.00",
                "last_updated_ts_ms": version.as_millis() + u64::from(!same_millisecond),
            })
        } else {
            serde_json::to_value(&original).unwrap()
        };

        state.notice_order(&first, false).unwrap();
        let mut wire = serde_json::to_value(&amended).unwrap();
        if same_millisecond {
            wire["last_updated_ts_ms"] = serde_json::json!(version.as_millis());
        }

        state.notice_order(&wire, true).unwrap();

        let fixtures: Value =
            serde_json::from_str(include_str!("../../test_data/rest_responses.json")).unwrap();

        let mut snapshot = super::super::KalshiExecutionSnapshot {
            orders: vec![amended.clone()],
            fills: Vec::new(),
            positions: Vec::new(),
            positions_settled: Vec::new(),
            cutoff: serde_json::from_value(fixtures["cutoff"].clone()).unwrap(),
            lookback_start: None,
            ts_init: UnixNanos::from(543),
        };

        let notices = RecoveryNotices::default();
        assert_eq!(
            state
                .check_notices(&snapshot, &[], &notices, u64::MAX)
                .result
                .unwrap_err()
                .to_string(),
            if partial && !same_millisecond {
                "REST order does not yet cover notified update time"
            } else {
                "REST order does not yet cover notified order terms"
            },
        );

        state.invalidate();

        let next_version = if same_millisecond { 1 } else { 1_000_000 };
        original.last_update_time = Field::Value(
            jiff::Timestamp::from_nanosecond(i128::from(version.as_u64()) + next_version).unwrap(),
        );
        snapshot.orders[0] = original;
        assert_eq!(
            state
                .check_notices(&snapshot, &[], &notices, u64::MAX)
                .result
                .unwrap_err()
                .to_string(),
            "REST order does not yet cover notified order terms",
        );

        amended.last_update_time = Field::Value(
            jiff::Timestamp::from_nanosecond(i128::from(version.as_u64()) + 2_000_000).unwrap(),
        );
        snapshot.orders[0] = amended;
        state
            .check_notices(&snapshot, &[], &notices, u64::MAX)
            .result
            .unwrap();
    }

    #[rstest]
    #[case::unversioned(false)]
    #[case::after_versioned(true)]
    fn unversioned_partial_notice_prevents_confirmation_across_retries(#[case] versioned: bool) {
        let mut latest = source(&instrument(), OrderSide::Buy);
        latest.status = VenueStatus::Resting;
        latest.yes_price_dollars = FixedPoint(Decimal::new(60, 2));
        let mut state = PrivateState::new();
        let stale_version = timestamp(&latest.last_update_time).unwrap();
        let sparse = serde_json::json!({
            "order_id": latest.order_id,
            "fill_count_fp": latest.fill_count_fp,
        });

        if versioned {
            let mut earlier = sparse.clone();
            earlier["last_updated_ts_ms"] = serde_json::json!(stale_version.as_millis());
            assert!(state.notice_order(&earlier, true).is_err());
        }

        assert!(state.notice_order(&sparse, true).is_err());
        state
            .notice_order(&serde_json::to_value(&latest).unwrap(), true)
            .unwrap();

        // The failed pass can see an exact match from before either amendment
        let covered = state.check_order_notices([&latest], u64::MAX, &mut HashSet::new());

        if versioned {
            assert_eq!(
                covered.unwrap_err().to_string(),
                "REST order does not yet cover notified order terms",
            );
        } else {
            covered.unwrap();
        }

        state.invalidate();

        let stale_version = i128::from(stale_version.as_u64());
        let mut intermediate = latest.clone();
        intermediate.yes_price_dollars = FixedPoint(Decimal::new(40, 2));
        intermediate.last_update_time =
            Field::Value(jiff::Timestamp::from_nanosecond(stale_version + 1_000_000).unwrap());
        assert_eq!(
            state
                .check_order_notices([&intermediate], u64::MAX, &mut HashSet::new())
                .unwrap_err()
                .to_string(),
            "REST order does not yet cover notified order terms",
        );

        latest.last_update_time =
            Field::Value(jiff::Timestamp::from_nanosecond(stale_version + 2_000_000).unwrap());
        state
            .check_order_notices([&latest], u64::MAX, &mut HashSet::new())
            .unwrap();
    }

    #[rstest]
    #[case::unversioned(false)]
    #[case::versioned(true)]
    fn older_order_terms_are_confirmed_while_a_newer_fill_is_missing(#[case] versioned: bool) {
        let mut original = source(&instrument(), OrderSide::Buy);
        original.status = VenueStatus::Resting;
        original.yes_price_dollars = FixedPoint(Decimal::new(40, 2));
        original.fill_count_fp = FixedPoint(Decimal::ZERO);
        original.remaining_count_fp = FixedPoint(Decimal::ONE);
        let mut amended = original.clone();
        amended.yes_price_dollars = FixedPoint(Decimal::new(60, 2));
        amended.fill_count_fp = FixedPoint(Decimal::new(50, 2));
        amended.remaining_count_fp = FixedPoint(Decimal::new(50, 2));

        let mut state = PrivateState::new();
        state
            .notice_order(&serde_json::to_value(&original).unwrap(), true)
            .unwrap();
        let mut wire = serde_json::to_value(&amended).unwrap();
        if versioned {
            let version = timestamp(&amended.last_update_time).unwrap().as_millis();
            wire["last_updated_ts_ms"] = serde_json::json!(version + 1);
        }

        state.notice_order(&wire, true).unwrap();

        let fixtures: Value =
            serde_json::from_str(include_str!("../../test_data/rest_responses.json")).unwrap();

        let mut snapshot = super::super::KalshiExecutionSnapshot {
            orders: vec![original],
            fills: Vec::new(),
            positions: Vec::new(),
            positions_settled: Vec::new(),
            cutoff: serde_json::from_value(fixtures["cutoff"].clone()).unwrap(),
            lookback_start: None,
            ts_init: UnixNanos::from(543),
        };

        let notices = RecoveryNotices::default();
        assert_eq!(
            state
                .check_notices(&snapshot, &[], &notices, u64::MAX)
                .result
                .unwrap_err()
                .to_string(),
            "REST order does not yet cover notified fills",
        );

        state.invalidate();
        let version = timestamp(&amended.last_update_time).unwrap();
        amended.last_update_time = Field::Value(
            jiff::Timestamp::from_nanosecond(i128::from(version.as_u64()) + 1_000_000).unwrap(),
        );
        snapshot.orders[0] = amended;
        state
            .check_notices(&snapshot, &[], &notices, u64::MAX)
            .result
            .unwrap();
    }

    #[rstest]
    #[case::later_partial_fill(VenueStatus::Resting, "0.50", "0.50", "0.6001", true)]
    #[case::terminal_fill(VenueStatus::Executed, "1.00", "0.00", "0.6001", true)]
    #[case::quantity_changed(VenueStatus::Resting, "0.50", "0.75", "0.6001", false)]
    #[case::price_changed(VenueStatus::Resting, "0.50", "0.50", "0.7000", false)]
    #[case::older_fill_count(VenueStatus::Resting, "0.00", "1.00", "0.6001", false)]
    fn later_fill_counts_cover_unchanged_reservation_terms(
        #[case] status: VenueStatus,
        #[case] filled: &str,
        #[case] remaining: &str,
        #[case] price: &str,
        #[case] covered: bool,
    ) {
        let mut order = source(&instrument(), OrderSide::Buy);
        order.status = VenueStatus::Resting;
        order.fill_count_fp = FixedPoint("0.25".parse().unwrap());
        order.remaining_count_fp = FixedPoint("0.75".parse().unwrap());
        order.yes_price_dollars = FixedPoint("0.6001".parse().unwrap());
        let wire = serde_json::to_value(&order).unwrap();
        let notice = RecoveryOrderTerms::deserialize(&wire).unwrap();
        order.status = status;
        order.fill_count_fp = FixedPoint(filled.parse().unwrap());
        order.remaining_count_fp = FixedPoint(remaining.parse().unwrap());
        order.yes_price_dollars = FixedPoint(price.parse().unwrap());

        assert_eq!(notice.covered_by(&order, None).unwrap(), covered);
    }

    #[rstest]
    fn explicit_fill_notice_covers_position_with_older_traded_volume() {
        let instrument = instrument();
        let owned = submitted(&instrument, OrderSide::Buy, "current");
        let mut state = state(owned, &instrument);
        let (emitter, _output) = emitter();
        let mut source = source(&instrument, OrderSide::Buy);
        source.client_order_id = "current".into();
        source.order_id = "venue-current".into();
        source.status = VenueStatus::Executed;
        source.remaining_count_fp = FixedPoint(Decimal::ZERO);
        let fixtures: Value =
            serde_json::from_str(include_str!("../../test_data/rest_responses.json")).unwrap();
        let mut fill: Fill = serde_json::from_value(fixtures["fills"]["fills"][0].clone()).unwrap();
        fill.fill_id = "current-fill".into();
        fill.trade_id = "current-fill".into();
        fill.order_id = source.order_id.clone();
        fill.ticker = source.ticker.clone();
        fill.market_ticker = source.ticker.clone();
        fill.book_side = source.book_side;
        fill.outcome_side = source.outcome_side;
        fill.count_fp = source.fill_count_fp;
        fill.yes_price_dollars = source.yes_price_dollars;
        fill.no_price_dollars = source.no_price_dollars;
        fill.fee_cost = FixedPoint(Decimal::ZERO);
        let report = reports::fill(
            &fill,
            &instrument,
            emitter.account_id(),
            &source,
            UnixNanos::from(543),
        )
        .unwrap();
        let plan = state
            .plan_order(
                &source,
                &[report],
                &instrument,
                &emitter,
                UnixNanos::from(543),
            )
            .unwrap()
            .unwrap();

        let mut fill_notice =
            serde_json::from_str::<Value>(include_str!("../../test_data/websocket_messages.json"))
                .unwrap()["fill"]
                .clone();
        fill_notice["msg"]["trade_id"] = serde_json::json!(fill.fill_id);
        fill_notice["msg"]["market_ticker"] = serde_json::json!(fill.ticker);
        let fill_notice = serde_json::from_value(fill_notice).unwrap();
        state.notice(&fill_notice, false).unwrap();
        let mut position: MarketPosition =
            serde_json::from_value(fixtures["positions"]["market_positions"][0].clone()).unwrap();
        position.ticker = instrument.id.symbol.to_string();
        position.position_fp = FixedPoint(Decimal::new(75, 2));
        position.realized_pnl_dollars = FixedPoint(Decimal::ZERO);
        position.fees_paid_dollars = FixedPoint(Decimal::ZERO);

        let mut position_notice =
            serde_json::from_str::<Value>(include_str!("../../test_data/websocket_messages.json"))
                .unwrap()["position_pending"]
                .clone();
        position_notice["msg"]["market_ticker"] = serde_json::json!(position.ticker);
        let position_notice = serde_json::from_value(position_notice).unwrap();
        state.notice(&position_notice, false).unwrap();

        let mut snapshot = super::super::KalshiExecutionSnapshot {
            orders: vec![source],
            fills: vec![fill],
            positions: vec![position],
            positions_settled: Vec::new(),
            cutoff: serde_json::from_value(fixtures["cutoff"].clone()).unwrap(),
            lookback_start: Some(state.start),
            ts_init: UnixNanos::from(543),
        };

        let plans = vec![plan];
        let mut concurrent = RecoveryNotices::default();
        concurrent.record(&position_notice).unwrap();
        assert_eq!(
            state
                .check_notices(&snapshot, &plans, &concurrent, u64::MAX)
                .result
                .unwrap_err()
                .to_string(),
            "REST recovery does not yet cover notified traded volume"
        );
        state
            .check_notices(&snapshot, &plans, &RecoveryNotices::default(), u64::MAX)
            .result
            .unwrap();

        let mut future =
            serde_json::from_str::<Value>(include_str!("../../test_data/websocket_messages.json"))
                .unwrap()["fill_future"]
                .clone();
        future["msg"]["market_ticker"] = serde_json::json!(instrument.id.symbol.as_str());
        let future = serde_json::from_value(future).unwrap();
        state.notice(&future, false).unwrap();
        state
            .check_notices(&snapshot, &plans, &RecoveryNotices::default(), u64::MAX)
            .result
            .unwrap();
        state.record_execution(&plans);
        assert_eq!(
            state.notices_fills[&TradeId::from("current-fill")].ts_event,
            plans[0].source_ts
        );

        snapshot.positions[0].position_fp = FixedPoint(Decimal::ZERO);
        assert_eq!(
            state
                .check_notices(&snapshot, &plans, &RecoveryNotices::default(), u64::MAX)
                .result
                .unwrap_err()
                .to_string(),
            "REST position does not yet cover notified economics"
        );

        snapshot.positions[0].position_fp = FixedPoint(Decimal::new(75, 2));
        let other = InstrumentId::from("OTHER.KALSHI");
        let mut other_position = snapshot.positions[0].clone();
        other_position.ticker = other.symbol.to_string();
        state.notices_positions.insert(
            other,
            PositionNotice {
                volume: Decimal::ONE,
                economics: Some(PositionEconomics {
                    position_fp: other_position.position_fp,
                    realized_pnl_dollars: other_position.realized_pnl_dollars,
                    fees_paid_dollars: other_position.fees_paid_dollars,
                }),
                sequence: 0,
            },
        );

        snapshot.positions.push(other_position);
        assert_eq!(
            state
                .check_notices(&snapshot, &plans, &RecoveryNotices::default(), u64::MAX)
                .result
                .unwrap_err()
                .to_string(),
            "REST recovery does not yet cover notified traded volume"
        );

        let mut mismatched =
            serde_json::from_str::<Value>(include_str!("../../test_data/websocket_messages.json"))
                .unwrap()["fill"]
                .clone();
        mismatched["msg"]["market_ticker"] = serde_json::json!(other.symbol.as_str());
        let mismatched = serde_json::from_value(mismatched).unwrap();
        state.notice(&mismatched, false).unwrap();
        assert_eq!(
            state
                .check_notices(&snapshot, &plans, &RecoveryNotices::default(), u64::MAX)
                .result
                .unwrap_err()
                .to_string(),
            "REST recovery does not yet cover received fill identities"
        );

        state.notice(&fill_notice, false).unwrap();
        state.notices_positions.clear();
        state
            .check_notices(&snapshot, &plans, &RecoveryNotices::default(), u64::MAX)
            .result
            .unwrap();
        state.clear_notices(u64::MAX, &PositionGaps::new(), |_| true);
        state.notice(&fill_notice, false).unwrap();
        let position_updated = snapshot.positions[0].last_updated_ts;
        snapshot.positions[0].last_updated_ts = "2100-01-01T00:00:00Z".parse().unwrap();

        let (position_fp, realized_pnl, fees_paid) = (
            snapshot.positions[0].position_fp,
            snapshot.positions[0].realized_pnl_dollars,
            snapshot.positions[0].fees_paid_dollars,
        );

        let position_economics = || PositionEconomics {
            position_fp,
            realized_pnl_dollars: realized_pnl,
            fees_paid_dollars: fees_paid,
        };

        state.notices_positions.clear();
        state.notices_positions.insert(
            instrument.id,
            PositionNotice {
                volume: Decimal::new(300, 2),
                economics: Some(position_economics()),
                sequence: 0,
            },
        );

        state
            .check_notices(&snapshot, &plans, &RecoveryNotices::default(), u64::MAX)
            .result
            .unwrap();
        state.clear_notices(u64::MAX, &PositionGaps::new(), |_| true);
        state.notice(&fill_notice, false).unwrap();
        state.notices_positions.clear();
        state.clear_notices(u64::MAX, &PositionGaps::new(), |_| true);
        assert!(state.has_fill_notice(instrument.id));
        assert_eq!(
            state.covered_fills[&instrument.id],
            UnixNanos::from(1_792_112_523_000_000_000)
        );
        state.notices_positions.insert(
            instrument.id,
            PositionNotice {
                volume: Decimal::new(300, 2),
                economics: Some(position_economics()),
                sequence: 0,
            },
        );

        assert_eq!(
            state
                .check_notices(&snapshot, &plans, &RecoveryNotices::default(), u64::MAX)
                .result
                .unwrap_err()
                .to_string(),
            "REST recovery does not yet cover notified traded volume"
        );

        snapshot.positions[0].last_updated_ts = position_updated;
        state
            .check_notices(&snapshot, &plans, &RecoveryNotices::default(), u64::MAX)
            .result
            .unwrap();
        state.clear_notices(u64::MAX, &PositionGaps::new(), |_| true);
        assert!(!state.has_fill_notice(instrument.id));

        state.notices_positions.insert(
            instrument.id,
            PositionNotice {
                volume: Decimal::new(300, 2),
                economics: Some(position_economics()),
                sequence: 0,
            },
        );

        assert_eq!(
            state
                .check_notices(&snapshot, &plans, &RecoveryNotices::default(), u64::MAX)
                .result
                .unwrap_err()
                .to_string(),
            "REST recovery does not yet cover notified traded volume"
        );
    }

    #[rstest]
    fn final_close_waits_for_each_offsetting_fill_in_the_canonical_cache() {
        use nautilus_common::{cache::Cache, live::sender::EventSender};
        use nautilus_model::{
            accounts::AccountAny, data::InstrumentClose, enums::InstrumentCloseType,
            events::AccountState,
        };

        use super::super::settlement::{Registration, publish_close};

        let instrument = instrument();
        let buy = submitted(&instrument, OrderSide::Buy, "buy");
        let sell = submitted(&instrument, OrderSide::Sell, "sell");
        let mut cache = Cache::default();
        cache.add_order(buy.clone(), None, None, false).unwrap();
        cache.add_order(sell.clone(), None, None, false).unwrap();
        let mut state = state(buy, &instrument);
        state.restore(sell);
        let (emitter, mut output) = emitter();
        let (sender, mut closes) = tokio::sync::mpsc::unbounded_channel();
        let sender: EventSender<_> = sender.into();
        let _registration = Registration::new(sender.clone(), &state.barrier);

        let mut plans = Vec::new();

        for (side, id, venue) in [
            (OrderSide::Buy, "buy", "venue-buy"),
            (OrderSide::Sell, "sell", "venue-sell"),
        ] {
            let mut source = source(&instrument, side);
            source.client_order_id = id.into();
            source.order_id = venue.into();
            source.status = VenueStatus::Canceled;
            source.remaining_count_fp = FixedPoint(Decimal::ZERO);
            let mut fill = report(&source, &instrument, emitter.account_id());
            fill.trade_id = TradeId::from(id);
            fill.commission = Money::from("0 USD");
            plans.push(
                state
                    .plan_order(
                        &source,
                        &[fill],
                        &instrument,
                        &emitter,
                        UnixNanos::from(543),
                    )
                    .unwrap()
                    .unwrap(),
            );
        }

        let mut notice =
            serde_json::from_str::<Value>(include_str!("../../test_data/websocket_messages.json"))
                .unwrap()["position_flat"]
                .clone();
        notice["msg"]["market_ticker"] = serde_json::json!(instrument.id.symbol.as_str());
        let notice = serde_json::from_value(notice).unwrap();
        state.notice(&notice, false).unwrap();
        let fixtures: Value =
            serde_json::from_str(include_str!("../../test_data/rest_responses.json")).unwrap();
        let mut position: MarketPosition =
            serde_json::from_value(fixtures["positions"]["market_positions"][0].clone()).unwrap();
        position.ticker = instrument.id.symbol.to_string();
        position.position_fp = FixedPoint(Decimal::ZERO);
        position.realized_pnl_dollars = FixedPoint(Decimal::ZERO);
        position.fees_paid_dollars = FixedPoint(Decimal::ZERO);

        let snapshot = super::super::KalshiExecutionSnapshot {
            orders: Vec::new(),
            fills: Vec::new(),
            positions: vec![position],
            positions_settled: Vec::new(),
            cutoff: serde_json::from_value(fixtures["cutoff"].clone()).unwrap(),
            lookback_start: Some(state.start),
            ts_init: UnixNanos::from(u64::MAX - 1000),
        };

        assert_eq!(
            state
                .check_notices(&snapshot, &[], &RecoveryNotices::default(), u64::MAX)
                .result
                .unwrap_err()
                .to_string(),
            "REST recovery does not yet cover notified traded volume"
        );
        state
            .check_notices(&snapshot, &plans, &RecoveryNotices::default(), u64::MAX)
            .result
            .unwrap();
        state.apply_plans(plans, &emitter).unwrap();
        state
            .check_notices(&snapshot, &[], &RecoveryNotices::default(), u64::MAX)
            .result
            .unwrap();
        state.clear_notices(u64::MAX, &PositionGaps::new(), |_| true);
        assert_eq!(state.positions[&instrument.id], Decimal::ZERO);
        assert!(
            state
                .orders
                .values()
                .all(|context| context.order.is_closed())
        );
        let ts_event = UnixNanos::from(u64::MAX - 1000);
        state
            .settle(&instrument, Decimal::ONE, ts_event, ts_event, &emitter)
            .unwrap();

        let close = InstrumentClose::new(
            instrument.id,
            Price::from("1.000000"),
            InstrumentCloseType::ContractExpired,
            ts_event,
            ts_event,
        );

        let mut account = AccountState::new(
            emitter.account_id(),
            AccountType::Cash,
            Vec::new(),
            Vec::new(),
            true,
            UUID4::new(),
            ts_event,
            ts_event,
            Some(Currency::USD()),
        );

        account.info = Some(nautilus_core::Params::new(
            [(
                "kalshi_session".into(),
                Value::String(state.session.clone()),
            )]
            .into(),
        ));
        cache.add_account(AccountAny::from(account)).unwrap();

        state
            .barrier
            .lock()
            .unwrap()
            .observe(&cache, emitter.account_id());
        assert!(!publish_close(&sender, close).unwrap());

        while let Ok(ExecutionEvent::Order(event)) = output.try_recv() {
            cache.update_order(&event).unwrap();
            state
                .barrier
                .lock()
                .unwrap()
                .observe(&cache, emitter.account_id());

            if event.client_order_id().as_str() == "buy" {
                assert!(!publish_close(&sender, close).unwrap());
            }
        }

        state
            .barrier
            .lock()
            .unwrap()
            .observe(&cache, emitter.account_id());
        assert!(publish_close(&sender, close).unwrap());
        assert!(
            matches!(closes.try_recv().unwrap(), DataEvent::Data(Data::InstrumentClose(actual)) if actual == close)
        );
        assert!(closes.try_recv().is_err());
        assert_eq!(
            cache
                .order_ref(&ClientOrderId::from("buy"))
                .unwrap()
                .trade_ids(),
            vec![&TradeId::from("buy")]
        );
        assert_eq!(
            cache
                .order_ref(&ClientOrderId::from("sell"))
                .unwrap()
                .trade_ids(),
            vec![&TradeId::from("sell")]
        );

        state.invalidate();
        assert!(!publish_close(&sender, close).unwrap());
        assert!(state.barrier.lock().unwrap().sealed(instrument.id));
        assert!(
            state
                .barrier
                .lock()
                .unwrap()
                .prepare(instrument.id, Decimal::ZERO, ts_event, Decimal::ZERO)
                .is_err()
        );
        assert!(state.barrier.lock().unwrap().is_blocked());
    }

    #[rstest]
    fn settled_context_rejects_unapplied_fill_replays_and_report_admission() {
        use nautilus_common::cache::Cache;
        let instrument = instrument();
        let mut source = source(&instrument, OrderSide::Buy);
        source.status = VenueStatus::Canceled;
        source.remaining_count_fp = FixedPoint(Decimal::ZERO);
        let order = submitted(&instrument, OrderSide::Buy, "client-a");
        let mut state = state(order.clone(), &instrument);
        let (emitter, mut output) = emitter();
        let mut fill = report(&source, &instrument, emitter.account_id());
        let plan = state
            .plan_order(
                &source,
                std::slice::from_ref(&fill),
                &instrument,
                &emitter,
                UnixNanos::from(543),
            )
            .unwrap()
            .unwrap();
        state.apply_plans(vec![plan], &emitter).unwrap();
        let mut cache = Cache::default();
        cache.add_order(order, None, None, false).unwrap();
        while let Ok(ExecutionEvent::Order(event)) = output.try_recv() {
            cache.update_order(&event).unwrap();
        }

        let timestamp = UnixNanos::from(u64::MAX - 1000);
        state
            .settle(&instrument, Decimal::ONE, timestamp, timestamp, &emitter)
            .unwrap();
        let prior_trade = fill.trade_id;
        fill.trade_id = TradeId::from("late-unapplied");
        fill.last_qty = Quantity::from("0.25");
        source.fill_count_fp = FixedPoint(Decimal::ONE);
        assert_eq!(
            state
                .plan_order(
                    &source,
                    std::slice::from_ref(&fill),
                    &instrument,
                    &emitter,
                    timestamp
                )
                .err()
                .unwrap()
                .to_string(),
            "unapplied execution evidence after settlement"
        );
        assert!(!state.fill_accounted(ClientOrderId::from("client-a"), fill.trade_id));
        assert!(state.fill_accounted(ClientOrderId::from("client-a"), prior_trade));
        assert_eq!(state.positions[&instrument.id], Decimal::ZERO);
        assert!(state.admit_reports(&cache, &[], &[fill], None).is_err());
        assert!(state.barrier.lock().unwrap().is_blocked());
    }

    #[rstest]
    #[case::absent(false)]
    #[case::restored_order_only(true)]
    fn missing_opening_evidence_is_fatal_even_when_order_restore_seeds_zero(
        #[case] restored_order: bool,
    ) {
        let instrument = instrument();
        let mut state = PrivateState::new();
        if restored_order {
            state.restore(submitted(&instrument, OrderSide::Buy, "client-a"));
        }

        state.seed_positions([]).unwrap();

        let error = state
            .openings(
                &[],
                &[],
                &[Settlement {
                    instrument_id: instrument.id,
                    value: Decimal::ONE,
                    ts_event: UnixNanos::default(),
                    net: Some(Decimal::ONE),
                }],
                &PositionGaps::new(),
                &HashSet::new(),
            )
            .err()
            .unwrap();
        assert!(matches!(
            error.downcast_ref::<RecoveryContextError>(),
            Some(RecoveryContextError::Position)
        ));
        assert_eq!(
            state.positions.get(&instrument.id),
            restored_order.then_some(&Decimal::ZERO)
        );
    }

    #[rstest]
    fn retained_opening_mismatch_remains_retryable() {
        let instrument = instrument();
        let mut state = PrivateState::new();
        state
            .seed_positions([(instrument.id, Decimal::ONE, UnixNanos::from(123))])
            .unwrap();

        let error = state
            .openings(
                &[],
                &[],
                &[Settlement {
                    instrument_id: instrument.id,
                    value: Decimal::ONE,
                    ts_event: UnixNanos::default(),
                    net: Some(Decimal::TWO),
                }],
                &PositionGaps::new(),
                &HashSet::new(),
            )
            .err()
            .unwrap();
        assert!(error.downcast_ref::<RecoveryContextError>().is_none());
        assert_eq!(
            error.to_string(),
            "position cycle lacks cached opening authority"
        );
        assert_eq!(state.positions[&instrument.id], Decimal::ONE);
        assert_eq!(state.positions_ts[&instrument.id], UnixNanos::from(123));
    }

    #[rstest]
    fn restored_unfilled_orders_seed_a_flat_cycle_and_settlement_requires_resolution() {
        let instrument = instrument();
        let mut state = PrivateState::new();
        state.restore(submitted(&instrument, OrderSide::Buy, "client-a"));
        state.seed_positions([]).unwrap();
        assert_eq!(state.positions[&instrument.id], Decimal::ZERO);

        let settlement = Settlement {
            instrument_id: instrument.id,
            value: Decimal::ONE,
            ts_event: UnixNanos::from(u64::MAX - 1000),
            net: None,
        };

        assert_eq!(
            state
                .check_settlements(&[], &[settlement], &PositionGaps::new(), &HashSet::new())
                .unwrap_err()
                .to_string(),
            "settlement has unresolved orders"
        );
    }

    #[rstest]
    #[case(false)]
    #[case(true)]
    fn final_report_admission_fences_a_close_and_rejects_a_close_that_won_the_race(
        #[case] cached_close: bool,
        #[values(false, true)] omitted: bool,
    ) {
        use nautilus_common::cache::Cache;
        let instrument = instrument();
        let source = source(&instrument, OrderSide::Buy);
        let order = submitted(&instrument, OrderSide::Buy, "client-a");
        let mut cache = Cache::default();
        cache.add_order(order.clone(), None, None, false).unwrap();
        let mut state = state(order, &instrument);
        let (emitter, _) = emitter();
        let fill = report(&source, &instrument, emitter.account_id());
        state.epoch = Some((1, 2));
        let session = state.session.clone();
        state
            .admit_reports(&cache, &[], std::slice::from_ref(&fill), None)
            .unwrap();
        assert_ne!(state.session, session);
        assert_eq!(state.epoch, None);
        assert!(state.reports_admitted);
        assert!(!state.fill_accounted(ClientOrderId::from("client-a"), fill.trade_id));

        if cached_close {
            cache
                .add_instrument_close(InstrumentClose::new(
                    instrument.id,
                    Price::from("1.000000"),
                    InstrumentCloseType::ContractExpired,
                    UnixNanos::from(u64::MAX - 1000),
                    UnixNanos::from(u64::MAX - 999),
                ))
                .unwrap();
        } else {
            state
                .barrier
                .lock()
                .unwrap()
                .prepare(
                    instrument.id,
                    Decimal::ONE,
                    UnixNanos::from(u64::MAX - 1000),
                    Decimal::ZERO,
                )
                .unwrap();
        }

        let omissions = HashSet::from([fill.venue_order_id]);
        assert_eq!(
            state
                .admit_reports(
                    &cache,
                    &[],
                    std::slice::from_ref(&fill),
                    omitted.then_some((&omissions, fill.ts_event)),
                )
                .unwrap_err()
                .to_string(),
            "unapplied fill report after settlement"
        );
        assert!(!state.fill_accounted(ClientOrderId::from("client-a"), fill.trade_id));
        assert!(state.barrier.lock().unwrap().is_blocked());
    }

    #[rstest]
    fn terminal_ownership_survives_more_than_ten_thousand_unobserved_completions() {
        let instrument = instrument();
        let mut state = PrivateState::new();
        state.positions.insert(instrument.id, Decimal::ZERO);
        state
            .ledger
            .refresh(Decimal::from(100_000), HashMap::new())
            .unwrap();
        let (emitter, _output) = emitter();
        let original = submitted(&instrument, OrderSide::Buy, "client-a");
        let mut first = source(&instrument, OrderSide::Buy);
        first.status = VenueStatus::Executed;
        first.fill_count_fp = FixedPoint(Decimal::from(2));
        first.remaining_count_fp = FixedPoint(Decimal::ZERO);
        for index in 0..10_001 {
            let mut current = first.clone();

            let id = if index == 0 {
                "client-a".to_string()
            } else {
                format!("completed-{index}")
            };

            current.client_order_id = id.clone();

            current.order_id = if index == 0 {
                first.order_id.clone()
            } else {
                format!("venue-{index}")
            };

            state.restore(submitted(&instrument, OrderSide::Buy, &id));
            let mut fill = report(&current, &instrument, emitter.account_id());
            fill.trade_id = TradeId::new(format!("completed-fill-{index}"));
            let plan = state
                .plan_order(
                    &current,
                    &[fill],
                    &instrument,
                    &emitter,
                    UnixNanos::from(543),
                )
                .unwrap()
                .unwrap();
            state.apply_plans(vec![plan], &emitter).unwrap();
        }

        state.restore(original);
        let retained = state.source_order(&first).unwrap().unwrap();
        assert_eq!(retained.client_order_id(), ClientOrderId::from("client-a"));
        assert_eq!(retained.status(), OrderStatus::Filled);
        assert_eq!(retained.filled_qty(), Quantity::from("2.00"));
        assert_eq!(
            retained.trade_ids(),
            vec![&TradeId::from("completed-fill-0")]
        );
        assert_eq!(state.positions[&instrument.id], Decimal::from(20_002));
    }

    #[rstest]
    fn recovery_window_waits_for_canonical_receipts_and_reopens_for_old_notices() {
        use nautilus_common::cache::Cache;

        let instrument = instrument();
        let source = source(&instrument, OrderSide::Buy);
        let original = submitted(&instrument, OrderSide::Buy, "client-a");
        let mut state = state(original.clone(), &instrument);
        let (emitter, mut output) = emitter();
        let fill = report(&source, &instrument, emitter.account_id());
        let plan = state
            .plan_order(
                &source,
                std::slice::from_ref(&fill),
                &instrument,
                &emitter,
                UnixNanos::from(543),
            )
            .unwrap()
            .unwrap();
        state.apply_plans(vec![plan], &emitter).unwrap();
        let next = UnixNanos::from(u64::MAX - 1000);
        state.advance_recovery(next);
        assert_eq!(state.start, original.ts_init());
        let mut cache = Cache::default();
        cache
            .add_order(original.clone(), None, None, false)
            .unwrap();
        state
            .barrier
            .lock()
            .unwrap()
            .observe(&cache, emitter.account_id());
        state.advance_recovery(next);
        assert_eq!(state.start, original.ts_init());

        while let Ok(event) = output.try_recv() {
            let ExecutionEvent::Order(event) = event else {
                panic!("expected order event");
            };

            cache.update_order(&event).unwrap();
        }

        state
            .barrier
            .lock()
            .unwrap()
            .observe(&cache, emitter.account_id());
        state.advance_recovery(next);
        assert_eq!(
            state.start, next,
            "an observed resting GTC order must not pin broad history"
        );

        if let Some(plan) = state
            .plan_order(
                &source,
                std::slice::from_ref(&fill),
                &instrument,
                &emitter,
                UnixNanos::from(544),
            )
            .unwrap()
        {
            state.apply_plans(vec![plan], &emitter).unwrap();
        }

        assert!(output.try_recv().is_err());
        state.advance_recovery(next);
        assert_eq!(
            state.start, next,
            "a no-op replay must not recreate a receipt"
        );
        let mut notice =
            serde_json::from_str::<Value>(include_str!("../../test_data/websocket_messages.json"))
                .unwrap()["order_partial_payload"]
                .clone();
        notice["order_id"] = serde_json::json!(source.order_id);
        state.notice_order(&notice, false).unwrap();
        assert_eq!(
            state.start,
            original.ts_init(),
            "a replayed notice must reopen order coverage even without another fill"
        );
        let fixtures: Value =
            serde_json::from_str(include_str!("../../test_data/rest_responses.json")).unwrap();

        let snapshot = super::super::KalshiExecutionSnapshot {
            orders: vec![source],
            fills: Vec::new(),
            positions: Vec::new(),
            positions_settled: Vec::new(),
            cutoff: serde_json::from_value(fixtures["cutoff"].clone()).unwrap(),
            lookback_start: Some(state.start),
            ts_init: next,
        };

        state
            .check_notices(&snapshot, &[], &RecoveryNotices::default(), u64::MAX)
            .result
            .unwrap();
    }

    #[rstest]
    fn notice_clearing_waits_for_gap_coverage_and_respects_the_cutoff() {
        let mut state = PrivateState::new();
        let affected = InstrumentId::from("A.KALSHI");
        let independent = InstrumentId::from("B.KALSHI");
        let unknown_order = VenueOrderId::from("unattributed");
        let late_order = VenueOrderId::from("late");
        let affected_fill = TradeId::from("affected");
        let independent_fill = TradeId::from("independent");
        for (trade, instrument) in [(affected_fill, affected), (independent_fill, independent)] {
            state.notices_fills.insert(
                trade,
                FillNotice {
                    instrument: Some(instrument),
                    order: None,
                    client: None,
                    ts_event: 10.into(),
                    sequence: 1,
                    conflicted: false,
                    invalid_identity: false,
                    emitted: None,
                    rest_order: None,
                },
            );
            state.notices_positions.insert(
                instrument,
                PositionNotice {
                    sequence: 1,
                    ..Default::default()
                },
            );
        }
        state.notices_orders.insert(
            unknown_order,
            OrderNotice {
                sequence: 1,
                ..Default::default()
            },
        );
        state.notices_orders.insert(
            late_order,
            OrderNotice {
                sequence: 2,
                instrument: Some(independent),
                ..Default::default()
            },
        );

        state.clear_notices(
            1,
            &PositionGaps::from([(affected, PositionGap::default())]),
            |_| true,
        );
        assert!(state.notices_fills.contains_key(&affected_fill));
        assert!(!state.notices_fills.contains_key(&independent_fill));
        assert!(state.notices_positions.contains_key(&affected));
        assert!(!state.notices_positions.contains_key(&independent));
        assert!(state.notices_orders.contains_key(&unknown_order));
        assert!(state.notices_orders.contains_key(&late_order));

        state.clear_notices(1, &PositionGaps::new(), |_| true);
        assert!(state.notices_fills.is_empty());
        assert!(state.notices_positions.is_empty());
        assert!(!state.notices_orders.contains_key(&unknown_order));
        assert!(state.notices_orders.contains_key(&late_order));

        state.clear_notices(2, &PositionGaps::new(), |_| true);
        assert!(state.notices_orders.is_empty());
    }

    #[rstest]
    #[case::fill(
        "fill_native",
        "REST recovery does not yet cover received fill identities",
        true
    )]
    #[case::order("order_updated_payload", "REST recovery lacks a notified order", true)]
    #[case::position("position_notice", "REST recovery lacks a notified position", false)]
    fn covered_notices_advance_the_window_past_later_notices(
        #[case] late: &str,
        #[case] error: &str,
        #[case] rewinds: bool,
    ) {
        let instrument = instrument();
        let ticker = instrument.id.symbol.as_str();
        let mut state = PrivateState::new();
        let messages: Value =
            serde_json::from_str(include_str!("../../test_data/websocket_messages.json")).unwrap();
        let mut covered = messages["fill_native"]["msg"].clone();
        covered["trade_id"] = "covered-fill".into();
        covered["fill_id"] = "covered-fill".into();
        covered["market_ticker"] = ticker.into();
        covered["ts_ms"] = 1_000.into();
        state.notice_fill(&covered).unwrap();

        let cutoff = state.begin_recovery();
        let mut notice = messages[late].get("msg").unwrap_or(&messages[late]).clone();
        notice["market_ticker"] = ticker.into();
        notice["ticker"] = ticker.into();
        notice["trade_id"] = "late-fill".into();
        notice["fill_id"] = "late-fill".into();
        notice["ts_ms"] = 2_000.into();
        notice["created_ts_ms"] = 2_000.into();
        match late {
            "fill_native" => state.notice_fill(&notice).unwrap(),
            "order_updated_payload" => state.notice_order(&notice, false).unwrap(),
            _ => state.notice_position(&notice).unwrap(),
        }

        let fixtures: Value =
            serde_json::from_str(include_str!("../../test_data/rest_responses.json")).unwrap();
        let mut fill: Fill = serde_json::from_value(fixtures["fills"]["fills"][0].clone()).unwrap();
        fill.fill_id = "covered-fill".into();
        fill.ticker = ticker.into();
        fill.market_ticker = ticker.into();
        let covered_at = timestamp(&fill.created_time).unwrap();
        let next = UnixNanos::from(u64::MAX - 1000);

        let snapshot = super::super::KalshiExecutionSnapshot {
            orders: Vec::new(),
            fills: vec![fill],
            positions: Vec::new(),
            positions_settled: Vec::new(),
            cutoff: serde_json::from_value(fixtures["cutoff"].clone()).unwrap(),
            lookback_start: Some(state.start),
            ts_init: next,
        };

        let concurrent = RecoveryNotices::default();
        let incomplete = state
            .check_notices(&snapshot, &[], &concurrent, u64::MAX)
            .result
            .unwrap_err()
            .to_string();
        let covered = state
            .check_notices(&snapshot, &[], &concurrent, cutoff)
            .result;
        state.clear_notices(cutoff, &PositionGaps::new(), |_| true);
        state.advance_recovery(next);

        assert_eq!(incomplete, error);
        covered.unwrap();
        assert_eq!(
            state.start,
            if rewinds {
                UnixNanos::from(2_000_000_000)
            } else {
                next
            }
        );
        assert!(
            !state
                .notices_fills
                .contains_key(&TradeId::from("covered-fill"))
        );
        assert_eq!(state.covered_fills.get(&instrument.id), Some(&covered_at));
        assert!(state.has_market_notice_after(instrument.id, 0));
        assert!(!state.has_market_notice_after(parse_instrument_id("OTHER-MARKET").unwrap(), 0));
    }

    #[rstest]
    #[case(0, "REST recovery lacks a notified order")]
    #[case(1, "REST order does not yet cover notified fills")]
    #[case(2, "REST order does not yet cover notified update time")]
    #[case(3, "")]
    fn received_order_evidence_waits_for_rest_identity_quantity_and_time(
        #[case] evidence: u8,
        #[case] error: &str,
    ) {
        let instrument = instrument();
        let mut source = source(&instrument, OrderSide::Buy);
        let mut state = state(
            submitted(&instrument, OrderSide::Buy, "client-a"),
            &instrument,
        );
        let updated = timestamp(&source.last_update_time).unwrap();
        let mut notice =
            serde_json::from_str::<Value>(include_str!("../../test_data/websocket_messages.json"))
                .unwrap()["order_updated_payload"]
                .clone();
        notice["order_id"] = serde_json::json!(source.order_id);
        notice["last_updated_ts_ms"] = serde_json::json!(updated.as_u64() / 1_000_000 + 1);
        state.notice_order(&notice, false).unwrap();

        if evidence == 1 {
            source.fill_count_fp = FixedPoint(Decimal::ZERO);
        }

        if evidence == 3 {
            let time =
                jiff::Timestamp::from_nanosecond(i128::from(updated.as_u64()) + 1_000_000).unwrap();
            source.last_update_time = Field::Value(time);
        }

        let fixtures: Value =
            serde_json::from_str(include_str!("../../test_data/rest_responses.json")).unwrap();

        let snapshot = super::super::KalshiExecutionSnapshot {
            orders: if evidence == 0 {
                Vec::new()
            } else {
                vec![source]
            },
            fills: Vec::new(),
            positions: Vec::new(),
            positions_settled: Vec::new(),
            cutoff: serde_json::from_value(fixtures["cutoff"].clone()).unwrap(),
            lookback_start: Some(state.start),
            ts_init: updated,
        };

        let result = state
            .check_notices(&snapshot, &[], &RecoveryNotices::default(), u64::MAX)
            .result;
        if error.is_empty() {
            result.unwrap();
        } else {
            assert_eq!(result.unwrap_err().to_string(), error);
        }
    }

    #[rstest]
    #[case::external(true)]
    #[case::same_text_client(false)]
    fn held_external_order_notices_preserve_the_fill_window(#[case] external: bool) {
        let mut state = PrivateState::new();
        state.start = UnixNanos::from(20_000_000_000);
        let id = VenueOrderId::from("old-order");
        let reservation = if external {
            ReservationId::Venue(id)
        } else {
            ReservationId::Client(ClientOrderId::from(id.as_str()))
        };

        state
            .ledger
            .refresh(
                Decimal::ONE,
                HashMap::from([(reservation, Decimal::new(1, 1))]),
            )
            .unwrap();
        let mut notice =
            serde_json::from_str::<Value>(include_str!("../../test_data/websocket_messages.json"))
                .unwrap()["order_created_payload"]
                .clone();
        notice["order_id"] = serde_json::json!(id.as_str());
        state.notice_order(&notice, false).unwrap();
        assert_eq!(
            state.start,
            UnixNanos::from(if external {
                20_000_000_000
            } else {
                1_000_000_000
            })
        );
        assert_eq!(
            state.external_order_notices(),
            if external { vec![id] } else { Vec::new() }
        );
    }

    #[rstest]
    #[case(false, true)]
    #[case(true, true)]
    #[case(true, false)]
    fn admitted_historical_reports_reopen_coverage_until_canonical_consumption(
        #[case] include_order: bool,
        #[case] include_fill: bool,
    ) {
        use nautilus_common::cache::Cache;

        let instrument = instrument();
        let source = source(&instrument, OrderSide::Buy);
        let (emitter, mut output) = emitter();
        let mut original = submitted(&instrument, OrderSide::Buy, "client-a");
        let accepted = timestamp(&source.created_time).unwrap();

        let event = OrderAccepted::new(
            original.trader_id(),
            original.strategy_id(),
            instrument.id,
            original.client_order_id(),
            source.order_id.as_str().into(),
            emitter.account_id(),
            UUID4::new(),
            accepted,
            accepted,
            false,
        );

        original.apply(OrderEventAny::Accepted(event)).unwrap();
        let mut cache = Cache::default();
        cache
            .add_order(original.clone(), None, None, false)
            .unwrap();
        let mut state = state(original.clone(), &instrument);
        let next = UnixNanos::from(u64::MAX - 1000);
        state.start = next;
        let fill = report(&source, &instrument, emitter.account_id());

        let orders = if include_order {
            vec![
                reports::order(
                    &source,
                    &instrument,
                    emitter.account_id(),
                    Some(&original),
                    next,
                )
                .unwrap()
                .unwrap(),
            ]
        } else {
            Vec::new()
        };

        state
            .admit_reports(
                &cache,
                &orders,
                if include_fill {
                    std::slice::from_ref(&fill)
                } else {
                    &[]
                },
                None,
            )
            .unwrap();

        assert_eq!(state.start, accepted.min(fill.ts_event));
        assert!(!state.fill_accounted(original.client_order_id(), fill.trade_id));
        assert_eq!(state.positions[&instrument.id], Decimal::ZERO);
        state.advance_recovery(next);
        assert_eq!(state.start, accepted.min(fill.ts_event));
        state
            .barrier
            .lock()
            .unwrap()
            .observe(&cache, emitter.account_id());
        state.advance_recovery(next);
        assert_eq!(state.start, accepted.min(fill.ts_event));
        let plan = state
            .plan_order(
                &source,
                std::slice::from_ref(&fill),
                &instrument,
                &emitter,
                next,
            )
            .unwrap()
            .unwrap();
        state.apply_plans(vec![plan], &emitter).unwrap();

        while let Ok(event) = output.try_recv() {
            let ExecutionEvent::Order(event) = event else {
                panic!("expected order event");
            };

            cache.update_order(&event).unwrap();
        }

        state
            .barrier
            .lock()
            .unwrap()
            .observe(&cache, emitter.account_id());
        state.advance_recovery(next);
        assert_eq!(state.start, next);
        assert_eq!(state.positions[&instrument.id], Decimal::new(75, 2));
        assert!(state.fill_accounted(original.client_order_id(), fill.trade_id));
    }

    #[rstest]
    #[case("missing", false)]
    #[case("net", false)]
    #[case("pnl", false)]
    #[case("fees", false)]
    #[case("covered", false)]
    #[case("covered", true)]
    fn position_notifications_require_matching_rest_economics(
        #[case] evidence: &str,
        #[case] settled: bool,
    ) {
        let instrument = instrument();
        let mut state = state(
            submitted(&instrument, OrderSide::Buy, "client-a"),
            &instrument,
        );
        let fixtures: Value =
            serde_json::from_str(include_str!("../../test_data/rest_responses.json")).unwrap();
        let mut position: MarketPosition =
            serde_json::from_value(fixtures["positions"]["market_positions"][0].clone()).unwrap();
        position.ticker = instrument.id.symbol.to_string();
        position.position_fp = FixedPoint(Decimal::new(75, 2));
        position.realized_pnl_dollars = FixedPoint(Decimal::new(-37, 4));
        position.fees_paid_dollars = FixedPoint(Decimal::new(23, 4));

        let mut notice =
            serde_json::from_str::<Value>(include_str!("../../test_data/websocket_messages.json"))
                .unwrap()["position_economics"]
                .clone();
        notice["msg"]["market_ticker"] = serde_json::json!(position.ticker);
        let notice = serde_json::from_value(notice).unwrap();
        state.advance_recovery(UnixNanos::from(u64::MAX - 1000));
        state.notice(&notice, false).unwrap();
        state.invalidate();
        assert_eq!(state.start, UnixNanos::from(0));

        match evidence {
            "net" => position.position_fp = FixedPoint(Decimal::ZERO),
            "pnl" => position.realized_pnl_dollars = FixedPoint(Decimal::ZERO),
            "fees" => position.fees_paid_dollars = FixedPoint(Decimal::ZERO),
            _ => {}
        }

        let positions = if evidence == "missing" {
            Vec::new()
        } else {
            vec![position]
        };

        let snapshot = super::super::KalshiExecutionSnapshot {
            orders: Vec::new(),
            fills: Vec::new(),
            positions: if settled {
                Vec::new()
            } else {
                positions.clone()
            },
            positions_settled: if settled { positions } else { Vec::new() },
            cutoff: serde_json::from_value(fixtures["cutoff"].clone()).unwrap(),
            lookback_start: Some(state.start),
            ts_init: UnixNanos::from(u64::MAX - 1000),
        };

        let result = state
            .check_notices(&snapshot, &[], &RecoveryNotices::default(), u64::MAX)
            .result;
        if evidence == "covered" {
            result.unwrap();
        } else {
            assert!(
                result.is_err(),
                "stale {evidence} evidence covered a position notification"
            );
        }

        state.clear_notices(u64::MAX, &PositionGaps::new(), |_| true);
        state
            .check_notices(&snapshot, &[], &RecoveryNotices::default(), u64::MAX)
            .result
            .unwrap();
    }

    #[rstest]
    fn position_only_notice_keeps_a_flat_final_close_withheld() {
        use nautilus_common::{cache::Cache, live::sender::EventSender};
        use nautilus_model::{
            accounts::AccountAny, data::InstrumentClose, enums::InstrumentCloseType,
            events::AccountState,
        };

        use super::super::settlement::{Registration, publish_close};
        let instrument = instrument();
        let original = submitted(&instrument, OrderSide::Buy, "client-a");
        let mut state = state(original.clone(), &instrument);
        let (emitter, mut output) = emitter();
        let mut source = source(&instrument, OrderSide::Buy);
        source.status = VenueStatus::Canceled;
        source.fill_count_fp = FixedPoint(Decimal::ZERO);
        source.remaining_count_fp = FixedPoint(Decimal::ZERO);
        let plan = state
            .plan_order(&source, &[], &instrument, &emitter, UnixNanos::from(543))
            .unwrap()
            .unwrap();
        state.apply_plans(vec![plan], &emitter).unwrap();
        let mut cache = Cache::default();
        cache.add_order(original, None, None, false).unwrap();
        while let Ok(ExecutionEvent::Order(event)) = output.try_recv() {
            cache.update_order(&event).unwrap();
        }

        assert!(
            state.orders[&ClientOrderId::from("client-a")]
                .order
                .is_closed()
        );
        state
            .barrier
            .lock()
            .unwrap()
            .observe(&cache, emitter.account_id());
        let (sender, mut closes) = tokio::sync::mpsc::unbounded_channel();
        let sender: EventSender<_> = sender.into();
        let _registration = Registration::new(sender.clone(), &state.barrier);
        let next = UnixNanos::from(u64::MAX - 1000);
        state.advance_recovery(next);
        assert_eq!(state.start, next);

        let mut notice =
            serde_json::from_str::<Value>(include_str!("../../test_data/websocket_messages.json"))
                .unwrap()["position_economics"]
                .clone();
        notice["msg"]["market_ticker"] = serde_json::json!(instrument.id.symbol.as_str());
        let notice = serde_json::from_value(notice).unwrap();
        state.notice(&notice, false).unwrap();
        let fixtures: Value =
            serde_json::from_str(include_str!("../../test_data/rest_responses.json")).unwrap();

        let snapshot = super::super::KalshiExecutionSnapshot {
            orders: vec![source],
            fills: Vec::new(),
            positions: Vec::new(),
            positions_settled: Vec::new(),
            cutoff: serde_json::from_value(fixtures["cutoff"].clone()).unwrap(),
            lookback_start: Some(state.start),
            ts_init: next,
        };

        assert_eq!(
            state
                .check_notices(&snapshot, &[], &RecoveryNotices::default(), u64::MAX)
                .result
                .unwrap_err()
                .to_string(),
            "REST recovery lacks a notified position"
        );
        assert_eq!(state.start, next);

        let close = InstrumentClose::new(
            instrument.id,
            Price::from("1.000000"),
            InstrumentCloseType::ContractExpired,
            next,
            next,
        );

        let account = AccountState::new(
            emitter.account_id(),
            AccountType::Cash,
            Vec::new(),
            Vec::new(),
            true,
            UUID4::new(),
            next,
            next,
            Some(Currency::USD()),
        );

        cache.add_account(AccountAny::from(account)).unwrap();
        state
            .barrier
            .lock()
            .unwrap()
            .observe(&cache, emitter.account_id());
        assert!(!publish_close(&sender, close).unwrap());
        assert!(closes.try_recv().is_err());
    }

    #[rstest]
    fn malformed_position_economics_remain_pending_until_valid_replay() {
        let instrument = instrument();
        let mut state = state(
            submitted(&instrument, OrderSide::Buy, "client-a"),
            &instrument,
        );
        let fixtures: Value =
            serde_json::from_str(include_str!("../../test_data/rest_responses.json")).unwrap();
        let mut position: MarketPosition =
            serde_json::from_value(fixtures["positions"]["market_positions"][0].clone()).unwrap();
        position.ticker = instrument.id.symbol.to_string();
        position.position_fp = FixedPoint(Decimal::ZERO);
        position.realized_pnl_dollars = FixedPoint(Decimal::new(-42000, 6));
        position.fees_paid_dollars = FixedPoint(Decimal::new(1700, 6));

        let mut message =
            serde_json::from_str::<Value>(include_str!("../../test_data/websocket_messages.json"))
                .unwrap()["position_malformed_fees"]
                .clone();
        message["msg"]["market_ticker"] = serde_json::json!(position.ticker);
        message["msg"]["position_fp"] = serde_json::json!(position.position_fp);
        message["msg"]["realized_pnl_dollars"] = serde_json::json!(FixedPoint(
            position.realized_pnl_dollars.0 - position.fees_paid_dollars.0
        ));

        assert!(
            state
                .notice(&serde_json::from_value(message.clone()).unwrap(), false)
                .is_err()
        );
        state.invalidate();

        let mut snapshot = super::super::KalshiExecutionSnapshot {
            orders: Vec::new(),
            fills: Vec::new(),
            positions: vec![position.clone()],
            positions_settled: Vec::new(),
            cutoff: serde_json::from_value(fixtures["cutoff"].clone()).unwrap(),
            lookback_start: Some(state.start),
            ts_init: UnixNanos::from(u64::MAX - 1000),
        };

        assert_eq!(
            state
                .check_notices(&snapshot, &[], &RecoveryNotices::default(), u64::MAX)
                .result
                .unwrap_err()
                .to_string(),
            "private position notification remains malformed"
        );
        assert_eq!(state.recovery_targets(), vec![instrument.id]);
        message["msg"]["fees_paid_dollars"] =
            serde_json::to_value(position.fees_paid_dollars).unwrap();
        state
            .notice(&serde_json::from_value(message.clone()).unwrap(), false)
            .unwrap();
        state
            .check_notices(&snapshot, &[], &RecoveryNotices::default(), u64::MAX)
            .result
            .unwrap();
        message["msg"]["position_fp"] = "-0.37".into();
        state
            .notice(&serde_json::from_value(message).unwrap(), false)
            .unwrap();
        assert_eq!(
            state
                .check_notices(&snapshot, &[], &RecoveryNotices::default(), u64::MAX)
                .result
                .unwrap_err()
                .to_string(),
            "REST position does not yet cover notified economics"
        );
        snapshot.positions[0].position_fp = FixedPoint(Decimal::new(-37, 2));
        state
            .check_notices(&snapshot, &[], &RecoveryNotices::default(), u64::MAX)
            .result
            .unwrap();
        state.clear_notices(u64::MAX, &PositionGaps::new(), |_| true);
        assert!(state.recovery_targets().is_empty());
    }

    #[rstest]
    #[case(false)]
    #[case(true)]
    fn position_volume_requirement_survives_older_and_malformed_notices(#[case] malformed: bool) {
        let instrument = instrument();
        let mut state = state(
            submitted(&instrument, OrderSide::Buy, "client-a"),
            &instrument,
        );
        let (emitter, _output) = emitter();
        let mut source = source(&instrument, OrderSide::Buy);
        source.fill_count_fp = FixedPoint(Decimal::new(150, 2));
        source.remaining_count_fp = FixedPoint(Decimal::new(50, 2));
        let mut fill = report(&source, &instrument, emitter.account_id());
        fill.commission = Money::from("0 USD");
        let plan = state
            .plan_order(
                &source,
                &[fill],
                &instrument,
                &emitter,
                UnixNanos::from(543),
            )
            .unwrap()
            .unwrap();
        state.apply_plans(vec![plan], &emitter).unwrap();
        let fixtures: Value =
            serde_json::from_str(include_str!("../../test_data/rest_responses.json")).unwrap();
        let mut position: MarketPosition =
            serde_json::from_value(fixtures["positions"]["market_positions"][0].clone()).unwrap();
        position.ticker = instrument.id.symbol.to_string();
        position.position_fp = FixedPoint(Decimal::new(150, 2));
        position.realized_pnl_dollars = FixedPoint(Decimal::ZERO);
        position.fees_paid_dollars = FixedPoint(Decimal::ZERO);

        let mut message =
            serde_json::from_str::<Value>(include_str!("../../test_data/websocket_messages.json"))
                .unwrap()["position_volume"]
                .clone();
        message["msg"]["market_ticker"] = serde_json::json!(position.ticker);
        message["msg"]["fees_paid_dollars"] =
            serde_json::json!(if malformed { "malformed" } else { "0.000000" });

        let result = state.notice(&serde_json::from_value(message.clone()).unwrap(), false);
        assert_eq!(result.is_err(), malformed);
        state.invalidate();
        message["msg"]["volume_fp"] = "1.50".into();
        message["msg"]["fees_paid_dollars"] = "0.000000".into();
        state
            .notice(&serde_json::from_value(message).unwrap(), false)
            .unwrap();

        let snapshot = super::super::KalshiExecutionSnapshot {
            orders: Vec::new(),
            fills: Vec::new(),
            positions: vec![position],
            positions_settled: Vec::new(),
            cutoff: serde_json::from_value(fixtures["cutoff"].clone()).unwrap(),
            lookback_start: Some(state.start),
            ts_init: UnixNanos::from(u64::MAX - 1000),
        };

        assert_eq!(
            state
                .check_notices(&snapshot, &[], &RecoveryNotices::default(), u64::MAX)
                .result
                .unwrap_err()
                .to_string(),
            "REST recovery does not yet cover notified traded volume"
        );
    }

    #[rstest]
    #[case("2.50", OrderSide::Sell, "1.25", "0", true)]
    #[case("-2.50", OrderSide::Buy, "1.25", "0", true)]
    #[case("2.50", OrderSide::Buy, "1.25", "0", false)]
    #[case("-2.50", OrderSide::Sell, "1.25", "0", false)]
    #[case("0", OrderSide::Sell, "1.25", "0", false)]
    #[case("2.50", OrderSide::Sell, "2.51", "0", false)]
    #[case("2.50", OrderSide::Sell, "1.25", "1.25", false)]
    #[case("2.50", OrderSide::Sell, "1.26", "1.25", false)]
    fn reduction_uses_account_net_and_external_remaining_quantity(
        #[case] net: &str,
        #[case] side: OrderSide,
        #[case] qty: &str,
        #[case] external: &str,
        #[case] admitted: bool,
    ) {
        let instrument = instrument();
        let mut state = PrivateState::new();
        state.positions.insert(instrument.id, net.parse().unwrap());
        state
            .external_leaves
            .insert((instrument.id, side), external.parse().unwrap());
        let other = InstrumentId::from("OTHER.KALSHI");
        state
            .external_leaves
            .insert((other, side), Decimal::from(100));
        let order = OrderTestBuilder::new(OrderType::Limit)
            .instrument_id(instrument.id)
            .strategy_id("REDUCE-002".into())
            .side(side)
            .quantity(Quantity::from(qty))
            .price(Price::from("0.600000"))
            .time_in_force(TimeInForce::Ioc)
            .reduce_only(true)
            .build();
        assert_eq!(
            state
                .check_reduction(&order, Some(net.parse().unwrap()))
                .is_ok(),
            admitted
        );
    }

    #[rstest]
    #[case(OrderSide::Sell, "2.50")]
    #[case(OrderSide::Buy, "-2.50")]
    fn concurrent_reductions_retain_quantity_until_definitive_rejection(
        #[case] side: OrderSide,
        #[case] net: &str,
        #[values(false, true)] same_strategy: bool,
    ) {
        let instrument = instrument();
        let position_qty: Decimal = net.parse().unwrap();
        let mut state = PrivateState::new();
        state.positions.insert(instrument.id, net.parse().unwrap());
        state
            .ledger
            .refresh(Decimal::from(10), HashMap::new())
            .unwrap();
        let state = Arc::new(Mutex::new(state));
        let barrier = Arc::new(std::sync::Barrier::new(3));
        let (emitter, mut output) = emitter();

        #[allow(
            clippy::needless_collect,
            reason = "both workers must start before the admission barrier"
        )]
        let threads: Vec<_> = (0..2)
            .map(|i| {
                let state = Arc::clone(&state);
                let barrier = Arc::clone(&barrier);
                let emitter = emitter.clone();

                let mut order = OrderTestBuilder::new(OrderType::Limit)
                    .instrument_id(instrument.id)
                    .strategy_id(if same_strategy {
                        "REDUCE-001".into()
                    } else {
                        format!("REDUCE-00{i}").into()
                    })
                    .client_order_id(format!("reduction-{i}").into())
                    .quantity(Quantity::from("1.50"))
                    .price(Price::from("0.600000"))
                    .side(side)
                    .time_in_force(TimeInForce::Ioc)
                    .reduce_only(true)
                    .build();

                std::thread::spawn(move || {
                    barrier.wait();
                    let result = state.lock().unwrap().submit(
                        &mut order,
                        Decimal::ONE,
                        Some(position_qty),
                        &emitter,
                    );
                    (order, result.is_ok())
                })
            })
            .collect();

        barrier.wait();
        let outcomes: Vec<_> = threads
            .into_iter()
            .map(|thread| thread.join().unwrap())
            .collect();
        let mut state = state.lock().unwrap();
        let successful = outcomes
            .iter()
            .find(|(_, success)| *success)
            .unwrap()
            .0
            .clone();
        let mut denied = outcomes
            .iter()
            .find(|(_, success)| !*success)
            .unwrap()
            .0
            .clone();
        assert_eq!(outcomes.iter().filter(|(_, success)| *success).count(), 1);
        assert_eq!(state.orders.len(), 1);
        assert_eq!(
            state.ledger.balance().unwrap().locked.as_decimal(),
            Decimal::ONE
        );
        assert_eq!(denied.status(), OrderStatus::Initialized);
        assert!(state.check_reduction(&denied, Some(position_qty)).is_err());
        state
            .reject_submission(
                successful.client_order_id(),
                "definitive venue rejection",
                false,
                &emitter,
            )
            .unwrap();
        state
            .submit(&mut denied, Decimal::ONE, Some(position_qty), &emitter)
            .unwrap();
        assert_eq!(
            state.ledger.balance().unwrap().locked.as_decimal(),
            Decimal::ONE
        );
        assert_eq!(
            state.positions[&instrument.id],
            net.parse::<Decimal>().unwrap()
        );
        let mut events = Vec::new();

        while let Ok(event) = output.try_recv() {
            if let ExecutionEvent::Order(event) = event {
                events.push(event);
            }
        }

        assert_eq!(
            events
                .iter()
                .filter(|event| matches!(event, OrderEventAny::Submitted(_)))
                .count(),
            2
        );
        assert_eq!(
            events
                .iter()
                .filter(|event| matches!(event, OrderEventAny::Rejected(_)))
                .count(),
            1
        );
    }

    #[rstest]
    fn unknown_cash_does_not_block_submission_or_rejection() {
        let instrument = instrument();
        let mut order = OrderTestBuilder::new(OrderType::Limit)
            .instrument_id(instrument.id)
            .client_order_id("client-a".into())
            .quantity(Quantity::from("2.00"))
            .price(Price::from("0.600100"))
            .build();
        let mut state = PrivateState::new();
        let (emitter, mut output) = emitter();

        state
            .submit(&mut order, Decimal::ONE, None, &emitter)
            .unwrap();
        state
            .reject_submission(order.client_order_id(), "rejected", false, &emitter)
            .unwrap();

        assert!(matches!(
            output.try_recv().unwrap(),
            ExecutionEvent::Order(OrderEventAny::Submitted(_))
        ));
        assert!(matches!(
            output.try_recv().unwrap(),
            ExecutionEvent::Order(OrderEventAny::Rejected(_))
        ));
        assert!(output.try_recv().is_err());
        assert_eq!(
            state.orders[&order.client_order_id()].order.status(),
            OrderStatus::Rejected
        );
    }

    #[rstest]
    #[case::recovered(true)]
    #[case::pending(false)]
    fn admission_marks_account_state_only_for_a_recovered_session(#[case] recovered: bool) {
        let instrument = instrument();
        let mut order = OrderTestBuilder::new(OrderType::Limit)
            .instrument_id(instrument.id)
            .client_order_id("client-a".into())
            .quantity(Quantity::from("2.00"))
            .price(Price::from("0.600100"))
            .build();
        let mut state = PrivateState::new();
        state
            .ledger
            .refresh(Decimal::from(10), HashMap::new())
            .unwrap();
        state.epoch = recovered.then_some((1, 2));
        let (emitter, mut output) = emitter();

        state
            .submit(&mut order, Decimal::ONE, None, &emitter)
            .unwrap();

        let ExecutionEvent::Account(account) = output.try_recv().unwrap() else {
            panic!("expected account state");
        };

        assert_eq!(
            account.info.map(|info| info["kalshi_session"].clone()),
            recovered.then(|| Value::String(state.session.clone()))
        );
        assert_eq!(account.balances[0].locked.as_decimal(), Decimal::ONE);
    }

    #[rstest]
    fn immediate_terminal_evidence_precedes_local_submission_and_ack(
        #[values(false, true)] ack_first: bool,
        #[values(TimeInForce::Ioc, TimeInForce::Fok)] tif: TimeInForce,
    ) {
        let instrument = instrument();
        let mut order = OrderTestBuilder::new(OrderType::Limit)
            .instrument_id(instrument.id)
            .client_order_id("client-a".into())
            .quantity(Quantity::from("2.00"))
            .price(Price::from("0.600100"))
            .time_in_force(tif)
            .build();
        let mut state = PrivateState::new();
        state
            .ledger
            .refresh(Decimal::from(10), HashMap::new())
            .unwrap();
        let (emitter, mut output) = emitter();
        state
            .submit(&mut order, Decimal::ONE, None, &emitter)
            .unwrap();
        let mut source = source(&instrument, OrderSide::Buy);
        source.status = VenueStatus::Canceled;
        source.fill_count_fp = FixedPoint(Decimal::ZERO);
        source.remaining_count_fp = FixedPoint(Decimal::ZERO);
        let before_submit =
            jiff::Timestamp::from_nanosecond(i128::from(order.ts_last().as_u64() - 2_000_000_000))
                .unwrap();
        source.created_time = Field::Value(before_submit);
        source.last_update_time = Field::Value(before_submit);
        let venue_id = VenueOrderId::from(source.order_id.as_str());

        if ack_first {
            state
                .acknowledge(
                    order.client_order_id(),
                    venue_id,
                    UnixNanos::from(order.ts_last().as_u64() + 1_000_000_000),
                    Decimal::ZERO,
                    &emitter,
                )
                .unwrap();
        }

        let plan = state
            .plan_order(&source, &[], &instrument, &emitter, order.ts_last())
            .unwrap();
        assert!(
            plan.is_some(),
            "terminal venue evidence was discarded as stale"
        );
        state.apply_plans(vec![plan.unwrap()], &emitter).unwrap();
        state
            .acknowledge(
                order.client_order_id(),
                venue_id,
                order.ts_last(),
                Decimal::ZERO,
                &emitter,
            )
            .unwrap();
        assert_eq!(
            state.orders[&order.client_order_id()].order.status(),
            OrderStatus::Canceled
        );
        assert_eq!(
            state.ledger.balance().unwrap().locked.as_decimal(),
            Decimal::ZERO
        );
        let mut events = Vec::new();

        while let Ok(event) = output.try_recv() {
            if let ExecutionEvent::Order(event) = event {
                events.push(event);
            }
        }

        assert_eq!(events.len(), 3);

        let OrderEventAny::Canceled(canceled) = &events[2] else {
            panic!("expected Canceled")
        };

        assert_eq!(
            canceled.ts_event,
            timestamp(&source.last_update_time).unwrap()
        );
    }

    #[rstest]
    #[case(
        None,
        "Kalshi reduce-only requires a strategy-owned canonical position"
    )]
    #[case(
        Some("-2.00"),
        "Kalshi reduce-only side does not reduce the canonical position"
    )]
    #[case(
        Some("1.00"),
        "Kalshi reduce-only quantity exceeds the canonical position"
    )]
    fn canonical_reduction_capacity_is_independent_of_account_capacity(
        #[case] canonical: Option<&str>,
        #[case] reason: &str,
    ) {
        let instrument = instrument();
        let mut state = PrivateState::new();
        state.positions.insert(instrument.id, Decimal::from(5));
        let order = OrderTestBuilder::new(OrderType::Limit)
            .instrument_id(instrument.id)
            .side(OrderSide::Sell)
            .quantity(Quantity::from("1.25"))
            .price(Price::from("0.600000"))
            .time_in_force(TimeInForce::Ioc)
            .reduce_only(true)
            .build();
        let error = state
            .check_reduction(&order, canonical.map(|qty| qty.parse().unwrap()))
            .unwrap_err();
        assert_eq!(error.to_string(), reason);
    }

    #[rstest]
    #[case(false)]
    #[case(true)]
    fn externally_claimable_orders_cannot_consume_canonical_reduction_capacity(
        #[case] tracked: bool,
    ) {
        let instrument = instrument();
        let mut state = PrivateState::new();
        state.positions.insert(instrument.id, Decimal::from(5));

        if tracked {
            let pending = OrderTestBuilder::new(OrderType::Limit)
                .instrument_id(instrument.id)
                .client_order_id("external-pending".into())
                .strategy_id(StrategyId::external())
                .side(OrderSide::Sell)
                .quantity(Quantity::from("1.00"))
                .price(Price::from("0.600000"))
                .build();
            state.restore(pending);
        } else {
            state
                .external_leaves
                .insert((instrument.id, OrderSide::Sell), Decimal::ONE);
        }

        let order = OrderTestBuilder::new(OrderType::Limit)
            .instrument_id(instrument.id)
            .strategy_id("OWNER-001".into())
            .side(OrderSide::Sell)
            .quantity(Quantity::from("1.25"))
            .price(Price::from("0.600000"))
            .time_in_force(TimeInForce::Ioc)
            .reduce_only(true)
            .build();
        let error = state
            .check_reduction(&order, Some(Decimal::from(2)))
            .unwrap_err();
        assert_eq!(
            error.to_string(),
            "Kalshi reduce-only requires resolved external orders on its reducing side"
        );
    }

    #[rstest]
    #[case(false, true)]
    #[case(true, false)]
    fn unresolved_strategy_order_excludes_competing_reduction_flow(
        #[case] pending_reduce: bool,
        #[case] next_reduce: bool,
    ) {
        let instrument = instrument();
        let mut state = PrivateState::new();
        state.positions.insert(instrument.id, Decimal::from(5));
        let pending = OrderTestBuilder::new(OrderType::Limit)
            .instrument_id(instrument.id)
            .client_order_id("flow-pending".into())
            .quantity(Quantity::from("0.25"))
            .price(Price::from("0.600000"))
            .side(OrderSide::Sell)
            .time_in_force(TimeInForce::Ioc)
            .reduce_only(pending_reduce)
            .build();
        let next = OrderTestBuilder::new(OrderType::Limit)
            .instrument_id(instrument.id)
            .client_order_id("flow-next".into())
            .quantity(Quantity::from("0.25"))
            .price(Price::from("0.600000"))
            .side(OrderSide::Buy)
            .time_in_force(TimeInForce::Ioc)
            .reduce_only(next_reduce)
            .build();
        state.restore(pending);
        assert_eq!(
            state.check_position_flow(&next).unwrap_err().to_string(),
            "Kalshi reduce-only requires exclusive strategy-instrument order flow"
        );
    }

    #[rstest]
    fn late_mutation_rejection_preserves_the_current_command() {
        let definition = instrument();
        let order = submitted(&definition, OrderSide::Buy, "change-correlation");
        let mut private = state(order.clone(), &definition);
        let (emitter, mut output) = emitter();
        private
            .acknowledge(
                order.client_order_id(),
                "venue-a".into(),
                UnixNanos::from(3),
                Decimal::ZERO,
                &emitter,
            )
            .unwrap();
        output.try_recv().unwrap();
        let current = private.orders[&order.client_order_id()].order.clone();

        let old = CancelOrder::new(
            order.trader_id(),
            None,
            order.strategy_id(),
            order.instrument_id(),
            order.client_order_id(),
            current.venue_order_id(),
            UUID4::new(),
            UnixNanos::from(4),
            None,
            None,
        );

        let mut next = old.clone();
        next.command_id = UUID4::new();
        private.mutations.insert(
            order.client_order_id(),
            PendingMutation {
                command_id: next.command_id,
                started: UnixNanos::from(5),
                dispatched: true,
                acknowledgement: None,
                terms: None,
            },
        );

        let old_id = old.command_id;
        private
            .resolve_mutation(
                &Command::Cancel(old),
                &current,
                "Old failure",
                false,
                &emitter,
            )
            .unwrap();

        // #276 spec correction: the late rejection for the superseded
        // command now routes to its own command instead of dropping
        // silently. The bound order and the pending mutation (pointing at
        // `next`) are untouched; only the outcome delivery changed.
        let ExecutionEvent::Order(OrderEventAny::CancelRejected(event)) =
            output.try_recv().unwrap()
        else {
            panic!("expected cancel rejection for the superseded command")
        };
        assert_eq!(event.causation_id, Some(old_id));
        assert_eq!(event.trader_id, current.trader_id());
        assert_eq!(event.strategy_id, current.strategy_id());
        assert_eq!(event.instrument_id, current.instrument_id());
        assert_eq!(event.client_order_id, current.client_order_id());
        assert_eq!(event.venue_order_id, current.venue_order_id());
        assert_eq!(event.account_id, Some(emitter.account_id()));
        assert_eq!(event.reason.as_str(), "Old failure");
        assert_eq!(private.orders[&order.client_order_id()].order, current);
        assert_eq!(
            private.mutations[&order.client_order_id()].command_id,
            next.command_id
        );
        private
            .resolve_mutation(
                &Command::Cancel(next.clone()),
                &current,
                "Invalid parameters",
                false,
                &emitter,
            )
            .unwrap();

        let ExecutionEvent::Order(OrderEventAny::CancelRejected(event)) =
            output.try_recv().unwrap()
        else {
            panic!("expected cancel rejection")
        };

        assert_eq!(event.causation_id, Some(next.command_id));
        assert_eq!(event.trader_id, current.trader_id());
        assert_eq!(event.strategy_id, current.strategy_id());
        assert_eq!(event.instrument_id, current.instrument_id());
        assert_eq!(event.client_order_id, current.client_order_id());
        assert_eq!(event.venue_order_id, current.venue_order_id());
        assert_eq!(event.account_id, Some(emitter.account_id()));
        assert_eq!(event.reason.as_str(), "Invalid parameters");
        assert_eq!(
            private.orders[&order.client_order_id()].order.status(),
            OrderStatus::Accepted
        );
        assert!(!private.mutations.contains_key(&order.client_order_id()));
    }

    #[rstest]
    fn mutation_outcome_preserves_venue_freshness(#[values(false, true)] denied: bool) {
        let definition = instrument();
        let order = submitted(&definition, OrderSide::Buy, "change-freshness");
        let mut private = state(order.clone(), &definition);
        let (emitter, mut output) = emitter();
        let id = order.client_order_id();
        private.ledger.reserve(id, Decimal::new(12, 1)).unwrap();
        private
            .acknowledge(
                id,
                "venue-a".into(),
                UnixNanos::from(3),
                Decimal::ZERO,
                &emitter,
            )
            .unwrap();
        output.try_recv().unwrap();
        let accepted = private.orders[&id].order.clone();

        let command_id = UUID4::new();

        let mut pending = OrderPendingCancel::new(
            order.trader_id(),
            order.strategy_id(),
            definition.id,
            id,
            Some(emitter.account_id()),
            UUID4::new(),
            UnixNanos::from(20),
            UnixNanos::from(20),
            false,
            accepted.venue_order_id(),
        );

        pending.causation_id = Some(command_id);
        private
            .orders
            .get_mut(&id)
            .unwrap()
            .order
            .apply(OrderEventAny::PendingCancel(pending))
            .unwrap();
        let command = Command::Cancel(CancelOrder::new(
            order.trader_id(),
            None,
            order.strategy_id(),
            definition.id,
            id,
            accepted.venue_order_id(),
            command_id,
            UnixNanos::from(20),
            None,
            None,
        ));
        private.mutations.insert(
            id,
            PendingMutation {
                command_id: command.id(),
                started: UnixNanos::from(20),
                dispatched: false,
                acknowledgement: None,
                terms: None,
            },
        );

        private
            .resolve_mutation(&command, &accepted, "Not ready", denied, &emitter)
            .unwrap();

        let ExecutionEvent::Order(event) = output.try_recv().unwrap() else {
            panic!("expected rejection")
        };

        let mut cached = accepted;
        cached.apply(event.clone()).unwrap();
        private.restore(cached);
        let mut venue = source(&definition, OrderSide::Buy);
        venue.order_id = "venue-a".into();
        venue.client_order_id = id.to_string();
        venue.status = VenueStatus::Canceled;
        venue.fill_count_fp = FixedPoint(Decimal::ZERO);
        venue.remaining_count_fp = FixedPoint(Decimal::ZERO);
        venue.yes_price_dollars = FixedPoint(Decimal::new(6, 1));
        venue.no_price_dollars = FixedPoint(Decimal::new(4, 1));
        venue.created_time = Field::Value(jiff::Timestamp::from_nanosecond(2).unwrap());
        venue.last_update_time = Field::Value(jiff::Timestamp::from_nanosecond(4).unwrap());
        let plan = private
            .plan_order(&venue, &[], &definition, &emitter, UnixNanos::from(30))
            .unwrap();
        assert_eq!(event.ts_event(), UnixNanos::from(3));
        assert_eq!(private.orders[&id].order.ts_last(), UnixNanos::from(3));
        assert!(
            plan.is_some(),
            "venue cancellation was discarded after rejection"
        );
        private.apply_plans(vec![plan.unwrap()], &emitter).unwrap();
        assert_eq!(private.orders[&id].order.status(), OrderStatus::Canceled);
        assert_eq!(
            private.ledger.balance().unwrap().locked.as_decimal(),
            Decimal::ZERO
        );
    }

    // NEW SPEC TESTS — direct OrderUpdated delivery (#276).
    // The adapter receives WS UserOrders and REST amend acknowledgements but only
    // emits OrderUpdated from a later full REST reconciliation pass (~1.7s). These
    // tests pin the required direct-delivery behavior: emit immediately from the
    // authoritative venue event, order emissions by venue timestamp only (never
    // by runner wall clock), route a definitive rejection to its own command,
    // and keep reconciliation as gap-fill only. A test that FAILS today names the
    // missing behavior in its assertion message; the implementation must make it
    // pass without weakening the assertion.

    fn live_update(
        order: &OrderAny,
        instrument: &BinaryOption,
        price: &str,
        ts_event: UnixNanos,
    ) -> OrderEventAny {
        OrderEventAny::Updated(nautilus_model::events::OrderUpdated::new(
            order.trader_id(),
            order.strategy_id(),
            instrument.id,
            order.client_order_id(),
            order.quantity(),
            UUID4::new(),
            ts_event,
            ts_event,
            false,
            order.venue_order_id(),
            order.account_id(),
            Some(Price::from(price)),
            None,
            None,
            false,
        ))
    }

    #[rstest]
    fn direct_276_late_rejection_routes_to_own_command() {
        let definition = instrument();
        let order = submitted(&definition, OrderSide::Buy, "direct-rejection-a");
        let mut private = state(order.clone(), &definition);
        let (emitter, mut output) = emitter();
        private
            .acknowledge(
                order.client_order_id(),
                "venue-a".into(),
                UnixNanos::from(3),
                Decimal::ZERO,
                &emitter,
            )
            .unwrap();
        output.try_recv().unwrap();
        let current = private.orders[&order.client_order_id()].order.clone();

        let old = nautilus_common::messages::execution::ModifyOrder::new(
            order.trader_id(),
            None,
            order.strategy_id(),
            order.instrument_id(),
            order.client_order_id(),
            current.venue_order_id(),
            None,
            Some(Price::from("0.500000")),
            None,
            UUID4::new(),
            UnixNanos::from(4),
            None,
            None,
        );
        let mut next = old.clone();
        next.command_id = UUID4::new();
        private.mutations.insert(
            order.client_order_id(),
            PendingMutation {
                command_id: next.command_id,
                started: UnixNanos::from(5),
                dispatched: true,
                acknowledgement: None,
                terms: None,
            },
        );

        private
            .resolve_mutation(
                &Command::Modify(old.clone()),
                &current,
                "Venue rejected the amend",
                false,
                &emitter,
            )
            .unwrap();

        let ExecutionEvent::Order(OrderEventAny::ModifyRejected(event)) =
            output.try_recv().unwrap()
        else {
            panic!("a definitive rejection must reach Nautilus with its own command id");
        };
        assert_eq!(event.causation_id, Some(old.command_id));
        assert_eq!(event.client_order_id, current.client_order_id());
        assert!(output.try_recv().is_err());
        assert_eq!(
            private.mutations[&order.client_order_id()].command_id,
            next.command_id,
            "the newer claim must be retained"
        );
        assert_eq!(
            private.orders[&order.client_order_id()].order.status(),
            OrderStatus::Accepted
        );
    }

    #[rstest]
    fn direct_276_recovery_skips_live_reported_order() {
        let instrument = instrument();
        let mut source = source(&instrument, OrderSide::Buy);
        source.created_time = Field::Value(jiff::Timestamp::from_nanosecond(2).unwrap());
        source.last_update_time = Field::Value(jiff::Timestamp::from_nanosecond(4).unwrap());
        let (emitter, mut output) = emitter();
        let mut state = state(bound_buy(&instrument, &source), &instrument);
        let id = ClientOrderId::from(source.client_order_id.as_str());

        // The WS path already reported the live terms (price 0.51 at ts 10).
        let mut live = state.orders[&id].order.clone();
        live.apply(live_update(
            &live,
            &instrument,
            "0.510000",
            UnixNanos::from(10),
        ))
        .unwrap();
        state.orders.get_mut(&id).unwrap().order = live;

        // A recovery snapshot carrying exactly those terms must not re-emit,
        // even though its own timestamp is newer: the terms are already live.
        // (plan_order still returns a plan object for the order; the spec is
        // that applying it emits no OrderUpdated event.)
        let _cutoff = state.begin_recovery();
        let mut snapshot = source.clone();
        snapshot.yes_price_dollars = FixedPoint(Decimal::new(51, 2));
        snapshot.no_price_dollars = FixedPoint(Decimal::new(49, 2));
        snapshot.fill_count_fp = FixedPoint(Decimal::ZERO);
        snapshot.remaining_count_fp = FixedPoint(Decimal::from(2));
        snapshot.last_update_time = Field::Value(jiff::Timestamp::from_nanosecond(20).unwrap());
        let plan = state
            .plan_order(&snapshot, &[], &instrument, &emitter, UnixNanos::from(30))
            .unwrap()
            .expect("recovery still plans the order object");
        state.apply_plans(vec![plan], &emitter).unwrap();
        assert!(
            output.try_recv().is_err(),
            "recovery must not re-emit terms already reported live in this cycle"
        );
    }

    #[rstest]
    fn direct_276_older_snapshot_emits_nothing() {
        let instrument = instrument();
        let mut source = source(&instrument, OrderSide::Buy);
        source.created_time = Field::Value(jiff::Timestamp::from_nanosecond(2).unwrap());
        source.last_update_time = Field::Value(jiff::Timestamp::from_nanosecond(4).unwrap());
        let (emitter, _output) = emitter();
        let mut state = state(bound_buy(&instrument, &source), &instrument);
        let id = ClientOrderId::from(source.client_order_id.as_str());

        let mut live = state.orders[&id].order.clone();
        live.apply(live_update(
            &live,
            &instrument,
            "0.510000",
            UnixNanos::from(10),
        ))
        .unwrap();
        state.orders.get_mut(&id).unwrap().order = live;

        let mut snapshot = source.clone();
        snapshot.yes_price_dollars = FixedPoint(Decimal::new(55, 2));
        snapshot.no_price_dollars = FixedPoint(Decimal::new(45, 2));
        snapshot.fill_count_fp = FixedPoint(Decimal::ZERO);
        snapshot.remaining_count_fp = FixedPoint(Decimal::from(2));
        snapshot.last_update_time = Field::Value(jiff::Timestamp::from_nanosecond(6).unwrap());
        let plan = state
            .plan_order(&snapshot, &[], &instrument, &emitter, UnixNanos::from(30))
            .unwrap();
        assert!(
            plan.is_none(),
            "an older snapshot must not overwrite fresher live terms"
        );
    }

    #[rstest]
    fn direct_276_sparse_notice_blocks_nothing() {
        let instrument = instrument();
        let source = source(&instrument, OrderSide::Buy);
        let (emitter, mut output) = emitter();
        let mut state = state(bound_buy(&instrument, &source), &instrument);
        let venue = VenueOrderId::from(source.order_id.as_str());

        let sparse = serde_json::json!({"order_id": source.order_id, "fill_count_fp": "0.00"});
        state.notice_order(&sparse, false).unwrap();
        assert!(
            state.notices_orders.contains_key(&venue),
            "the sparse notice must be retained, not dropped"
        );

        let mut fresh = source.clone();
        fresh.yes_price_dollars = FixedPoint(Decimal::new(61, 2));
        fresh.no_price_dollars = FixedPoint(Decimal::new(39, 2));
        fresh.fill_count_fp = FixedPoint(Decimal::ZERO);
        fresh.remaining_count_fp = FixedPoint(Decimal::from(2));
        let plan = state
            .plan_order(&fresh, &[], &instrument, &emitter, UnixNanos::from(30))
            .unwrap()
            .expect("fresh REST terms must plan after a sparse notice");
        state.apply_plans(vec![plan], &emitter).unwrap();

        let mut updated = None;
        while let Ok(event) = output.try_recv() {
            if let ExecutionEvent::Order(OrderEventAny::Updated(event)) = event {
                updated = Some(event);
            }
        }
        let updated = updated.expect("fresh REST terms must reach the strategy");
        assert_eq!(updated.price, Some(Price::from("0.610000")));
        assert!(updated.reconciliation);
    }

    #[rstest]
    fn direct_276_same_ms_tie_accounts_once() {
        let instrument = instrument();
        let source = source(&instrument, OrderSide::Buy);
        let (emitter, mut output) = emitter();
        let mut state = PrivateState::new();
        let order = bound_buy(&instrument, &source);
        let id = order.client_order_id();
        state.restore(order);
        state.positions.insert(instrument.id, Decimal::ZERO);
        state
            .ledger
            .refresh(Decimal::new(10, 0), HashMap::new())
            .unwrap();
        let venue = VenueOrderId::from(source.order_id.as_str());

        let mut first = serde_json::to_value(&source).unwrap();
        first["last_updated_ts_ms"] = serde_json::json!(100u64);
        first["fill_count_fp"] = serde_json::json!("0.00");
        first["remaining_count_fp"] = serde_json::json!("2.00");
        state.notice_order(&first, false).unwrap();
        let mut second = serde_json::to_value(&source).unwrap();
        second["last_updated_ts_ms"] = serde_json::json!(100u64);
        second["fill_count_fp"] = serde_json::json!("0.55");
        second["remaining_count_fp"] = serde_json::json!("1.45");
        state.notice_order(&second, false).unwrap();
        assert_eq!(
            state.notices_orders[&venue].filled,
            Decimal::new(55, 2),
            "a tie must retain the maximum cumulative fill, never a sum"
        );

        let mut snapshot = source.clone();
        snapshot.fill_count_fp = FixedPoint(Decimal::new(55, 2));
        snapshot.remaining_count_fp = FixedPoint(Decimal::new(145, 2));
        let report = report(&snapshot, &instrument, emitter.account_id());
        let trade_id = report.trade_id;
        let plan = state
            .plan_order(
                &snapshot,
                &[report.clone()],
                &instrument,
                &emitter,
                UnixNanos::from(30),
            )
            .unwrap()
            .expect("cumulative fill evidence must plan");
        state.apply_plans(vec![plan], &emitter).unwrap();

        let mut filled_once = false;
        while let Ok(event) = output.try_recv() {
            if let ExecutionEvent::Order(OrderEventAny::Filled(event)) = event {
                assert_eq!(event.trade_id, trade_id);
                assert!(
                    !filled_once,
                    "cumulative fill evidence must be accounted exactly once"
                );
                filled_once = true;
            }
        }
        assert!(
            filled_once,
            "cumulative fill evidence must reach accounting"
        );
        // The adapter ledger is a reservation ledger: its cash total moves only
        // on a venue balance refresh, so the fill's accounting is the order's
        // filled quantity plus the single emitted OrderFilled event.
        let filled_after_first = state.orders[&id].order.filled_qty();
        assert!(
            filled_after_first.as_decimal() > Decimal::ZERO,
            "the fill must reach the order"
        );

        let replay = state
            .plan_order(
                &snapshot,
                &[report],
                &instrument,
                &emitter,
                UnixNanos::from(30),
            )
            .unwrap();
        if let Some(replay) = replay {
            state.apply_plans(vec![replay], &emitter).unwrap();
        }
        while let Ok(event) = output.try_recv() {
            assert!(
                !matches!(event, ExecutionEvent::Order(OrderEventAny::Filled(_))),
                "replaying the same cumulative evidence must not emit a second fill"
            );
        }
        assert_eq!(
            state.orders[&id].order.filled_qty(),
            filled_after_first,
            "replaying the same cumulative evidence must not fill twice"
        );
        let _ = id;
    }

    #[rstest]
    fn direct_276_ws_observation_keeps_pending_command() {
        let instrument = instrument();
        let source = source(&instrument, OrderSide::Buy);
        let (emitter, _output) = emitter();
        let mut state = state(bound_buy(&instrument, &source), &instrument);
        let id = ClientOrderId::from(source.client_order_id.as_str());
        let command_id = UUID4::new();
        state.mutations.insert(
            id,
            PendingMutation {
                command_id,
                started: UnixNanos::from(1_000_000_000),
                dispatched: true,
                acknowledgement: None,
                terms: Some((Quantity::from("2.00"), Price::from("0.510000"))),
            },
        );

        let mut wire = serde_json::to_value(&source).unwrap();
        wire["last_updated_ts_ms"] = serde_json::json!(1000u64);
        wire["yes_price_dollars"] = serde_json::json!("0.510000");
        state.notice_order(&wire, false).unwrap();

        assert_eq!(
            state.mutations[&id].command_id, command_id,
            "a WS observation must not retire a pending command on timestamp alone"
        );
        assert_eq!(state.orders[&id].order.status(), OrderStatus::Accepted);
        let _ = emitter;
    }

    // #278: whether recovery_terms() returned a plan or None (and why)
    // must be readable from INFO logs; today both paths are silent, so a
    // duplicate second OrderUpdated cannot be explained from the log.
    #[tokio::test]
    async fn logging_278_recovery_terms_plan_and_none_decisions_logged() {
        let _guard = crate::common::test_support::log_test_guard().await;
        let instrument = instrument();
        let (emitter, _output) = emitter();

        // Changed terms: recovery_terms returns Some((quantity, price)).
        let mut changed = source(&instrument, OrderSide::Buy);
        changed.order_id = "logging-278-terms-some-venue".into();
        changed.client_order_id = "logging-278-terms-some".into();
        changed.status = VenueStatus::Resting;
        changed.fill_count_fp = FixedPoint(Decimal::ZERO);
        changed.remaining_count_fp = FixedPoint(Decimal::from(2));
        let changed_state = state(bound_buy(&instrument, &changed), &instrument);
        let mark = crate::common::test_support::log_mark();
        let plan = changed_state
            .plan_order(&changed, &[], &instrument, &emitter, UnixNanos::from(543))
            .unwrap()
            .unwrap();
        assert!(plan.has_events());
        let logs = crate::common::test_support::logs_since(mark);
        assert!(
            logs.iter().any(|line| {
                let line = line.to_ascii_lowercase();
                line.starts_with("info ")
                    && line.contains("recovery")
                    && line.contains("decision")
                    && line.contains("logging-278-terms-some")
                    && (line.contains("recovery_terms=some") || line.contains("plan=some"))
                    && line.contains("reason=")
            }),
            "missing INFO recovery_terms=some decision log; logs: {logs:?}"
        );

        // Unchanged terms: recovery_terms returns None.
        let mut unchanged = source(&instrument, OrderSide::Buy);
        unchanged.order_id = "logging-278-terms-none-venue".into();
        unchanged.client_order_id = "logging-278-terms-none".into();
        unchanged.status = VenueStatus::Resting;
        unchanged.yes_price_dollars = FixedPoint(Decimal::new(6, 1));
        unchanged.no_price_dollars = FixedPoint(Decimal::new(4, 1));
        unchanged.fill_count_fp = FixedPoint(Decimal::ZERO);
        unchanged.remaining_count_fp = FixedPoint(Decimal::from(2));
        let unchanged_state = state(bound_buy(&instrument, &unchanged), &instrument);
        let mark = crate::common::test_support::log_mark();
        let _plan = unchanged_state
            .plan_order(&unchanged, &[], &instrument, &emitter, UnixNanos::from(543))
            .unwrap();
        let logs = crate::common::test_support::logs_since(mark);
        assert!(
            logs.iter().any(|line| {
                let line = line.to_ascii_lowercase();
                line.starts_with("info ")
                    && line.contains("recovery")
                    && line.contains("decision")
                    && line.contains("logging-278-terms-none")
                    && (line.contains("recovery_terms=none") || line.contains("plan=none"))
                    && line.contains("reason=")
            }),
            "missing INFO recovery_terms=none decision log; logs: {logs:?}"
        );
    }
}
