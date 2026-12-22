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

//! Causal attribution for the L2 queue of one matching engine.

use std::collections::{BTreeMap, HashSet};

use indexmap::IndexMap;
use nautilus_core::UnixNanos;
use nautilus_model::{
    data::{OrderBookDelta, TradeTick},
    enums::{AggressorSide, BookAction, LiquiditySide, OrderSide, RecordFlag},
    events::OrderFilled,
    identifiers::{ClientOrderId, TradeId},
    instruments::Instrument,
    orders::{Order, OrderAny, OrderCore},
    types::{Price, price::PriceRaw, quantity::QuantityRaw},
};
use num_rational::BigRational;
use serde::Serialize;

use super::{OrderMatchingEngine, config::L2QueuePolicy};

pub(super) const fn exchange_ms(ts: UnixNanos) -> u64 {
    ts.as_u64() / 1_000_000
}

pub(super) const fn maker_side(side: AggressorSide) -> Option<OrderSide> {
    match side {
        AggressorSide::Sell => Some(OrderSide::Buy),
        AggressorSide::Buy => Some(OrderSide::Sell),
        AggressorSide::NoAggressor => None,
    }
}

#[derive(Debug, Clone, Copy, Serialize)]
pub(super) struct QueueInterval {
    pub id: u64,
    pub order_id: ClientOrderId,
    pub side: OrderSide,
    pub price: PriceRaw,
    pub start_ordinal: u64,
    pub start_ts_init: UnixNanos,
    pub start_book_snapshot: u64,
    #[serde(skip)]
    start_book_snapshot_ms: u64,
    pub known_depth: bool,
}

impl QueueInterval {
    fn snapshot_allows_stale_print(&self, print: QueuePrint) -> bool {
        // Compare venue time because a replacement can arrive after a newer print
        exchange_ms(print.tick.ts_event) >= self.start_book_snapshot_ms
    }
}

#[derive(Debug, Clone, Copy)]
pub(super) struct QueuePrint {
    pub tick: TradeTick,
    pub ordinal: u64,
}

#[derive(Debug, Clone, Copy)]
enum DecreaseKind {
    Observed,
    ConfirmedExecution,
    ReservationOnly,
}

#[derive(Debug, Clone, Copy)]
struct Decrease {
    ordinal: u64,
    ts_init: UnixNanos,
    side: OrderSide,
    before: QuantityRaw,
    size: QuantityRaw,
    kind: DecreaseKind,
}

#[derive(Debug, Default)]
struct LevelEvents {
    drops: Vec<Decrease>,
    prints: Vec<QueuePrint>,
}

#[derive(Debug)]
struct Association {
    drop: usize,
    print: usize,
    size: QuantityRaw,
}

#[derive(Debug)]
struct Allocation {
    matched: Vec<Association>,
    drops_left: Vec<(usize, QuantityRaw)>,
    prints_left: Vec<(usize, QuantityRaw)>,
}

impl LevelEvents {
    fn has_unknown_aggressor(&self) -> bool {
        self.prints
            .iter()
            .any(|print| maker_side(print.tick.aggressor_side).is_none())
    }

    fn equal_matches(&self, side: OrderSide) -> Allocation {
        let mut drops_left: Vec<_> = self
            .drops
            .iter()
            .enumerate()
            .filter(|(_, drop)| drop.side == side)
            .map(|(index, drop)| (index, drop.size))
            .collect();
        let mut prints_left = Vec::new();
        let mut matched = Vec::new();

        for (print, trade) in self.prints.iter().enumerate() {
            if maker_side(trade.tick.aggressor_side) != Some(side) {
                continue;
            }

            let size = trade.tick.size.raw();
            if let Some((drop, available)) = drops_left.iter_mut().find(|(_, qty)| *qty == size) {
                matched.push(Association {
                    drop: *drop,
                    print,
                    size,
                });
                *available = 0;
            } else {
                prints_left.push((print, size));
            }
        }

        drops_left.retain(|(_, qty)| *qty > 0);
        Allocation {
            matched,
            drops_left,
            prints_left,
        }
    }

    fn allocate(&self, side: OrderSide) -> Allocation {
        let mut allocation = self.equal_matches(side);
        let Allocation {
            matched,
            drops_left,
            prints_left,
        } = &mut allocation;

        // A singleton can determine a split if it covers every remaining part.
        // Two singletons also determine the executed portion of a net decrease.
        let drops_total: u128 = drops_left.iter().map(|&(_, q)| u128::from(q)).sum();
        let prints_total: u128 = prints_left.iter().map(|&(_, q)| u128::from(q)).sum();
        let unique = matches!((drops_left.len(), prints_left.len()), (1, 1))
            || (drops_left.len() == 1 && drops_total >= prints_total)
            || (prints_left.len() == 1 && prints_total >= drops_total);

        if unique {
            for (drop, drop_size) in drops_left.iter_mut() {
                for (print, print_size) in prints_left.iter_mut() {
                    let size = (*drop_size).min(*print_size);
                    if size > 0 {
                        matched.push(Association {
                            drop: *drop,
                            print: *print,
                            size,
                        });
                        *drop_size -= size;
                        *print_size -= size;
                    }
                }
            }
            drops_left.retain(|(_, qty)| *qty > 0);
            prints_left.retain(|(_, qty)| *qty > 0);
        }

        allocation
    }
}

#[derive(Debug, Clone, Copy)]
pub(super) struct ResolvedDecrease {
    pub side: OrderSide,
    pub price: PriceRaw,
    pub ordinal: u64,
    pub ts_init: UnixNanos,
    pub before: QuantityRaw,
    pub residual: QuantityRaw,
    pub stale_execution: QuantityRaw,
}

/// One observation from a simulated queue priority interval.
#[derive(Debug, Serialize)]
pub(super) struct QueueDiagnosticEvent {
    pub(super) kind: &'static str,
    pub(super) interval: QueueInterval,
    pub(super) ordinal: u64,
    pub(super) ts_init: UnixNanos,
    pub(super) ahead_before: Option<QuantityRaw>,
    pub(super) ahead: Option<QuantityRaw>,
    pub(super) displayed: Option<QuantityRaw>,
    pub(super) quantity: QuantityRaw,
    pub(super) delay_ns: Option<u64>,
    pub(super) trade_id: Option<TradeId>,
    pub(super) trade_quantity: Option<QuantityRaw>,
    pub(super) trade_price: Option<PriceRaw>,
    pub(super) trade_ts_event: Option<UnixNanos>,
}

#[derive(Debug, Serialize)]
pub(super) struct UnrankedMakerFill {
    pub(super) order_id: ClientOrderId,
    pub(super) side: OrderSide,
    pub(super) price: PriceRaw,
    pub(super) quantity: QuantityRaw,
    pub(super) ts_init: UnixNanos,
    pub(super) reason: &'static str,
}

#[derive(Debug, Serialize)]
struct LateEvent {
    kind: &'static str,
    ordinal: u64,
    ts_init: UnixNanos,
    venue_ms: u64,
    closed_before_ms: u64,
    price: PriceRaw,
    trade_id: Option<TradeId>,
}

/// Read-only observations and counters for an instrument queue.
#[derive(Debug, Serialize)]
pub struct QueueDiagnostics<'a> {
    pub(super) events: &'a [QueueDiagnosticEvent],
    #[serde(skip_serializing_if = "<[_]>::is_empty")]
    pub(super) unranked_maker_fills: &'a [UnrankedMakerFill],
    late_event_samples: &'a [LateEvent],
    pub(super) counters: &'a BTreeMap<&'static str, u128>,
    pub(super) pending_drop_count: usize,
    pub(super) pending_drop_quantity: u128,
    pub(super) pending_print_count: usize,
    pub(super) pending_print_quantity: u128,
}

#[derive(Debug, Default, PartialEq, Eq)]
enum BookDepth {
    #[default]
    Unknown,
    Rebuilding {
        incomplete: bool,
    },
    Complete,
}

#[derive(Debug, Default)]
pub(super) struct QueueState {
    groups: BTreeMap<(u64, PriceRaw), LevelEvents>,
    resolved_waiting: Vec<ResolvedDecrease>,
    seen_trades: HashSet<TradeId>,
    late_event_samples: Vec<LateEvent>,
    latest_book_ms: Option<u64>,
    latest_trade_ms: Option<u64>,
    closed_before_ms: u64,
    sequence: u64,
    depth: BookDepth,
    last_book_invalidation: u64,
    book_snapshot_ms: u64,
    pub book_snapshot: u64,
    pub ordinal: u64,
    pub ts_init: UnixNanos,
    pub current_print: Option<QueuePrint>,
    pub intervals: IndexMap<ClientOrderId, QueueInterval>,
    pub fractions: IndexMap<ClientOrderId, BigRational>,
    pub collect: bool,
    pub events: Vec<QueueDiagnosticEvent>,
    unranked_maker_fills: Vec<UnrankedMakerFill>,
    pub counters: BTreeMap<&'static str, u128>,
}

impl QueueState {
    pub(super) fn count(&mut self, key: &'static str, quantity: impl Into<u128>) {
        *self.counters.entry(key).or_default() += quantity.into();
    }

    pub(super) fn reset(&mut self) {
        *self = Self {
            collect: self.collect,
            ..Self::default()
        };
    }

    pub(super) fn invalidate_book(&mut self) {
        if !self.intervals.is_empty() {
            self.count("unreconciled_book_resets", 1_u64);
        }
        self.depth = BookDepth::Unknown;
        self.sequence = 0;
        self.last_book_invalidation = self.ordinal;

        for interval in self.intervals.values_mut() {
            interval.known_depth = false;
        }
    }

    pub(super) fn record_incomplete_depth(&mut self, ts_event: UnixNanos, ts_init: UnixNanos) {
        self.advance_ordinal(ts_init);
        self.latest_book_ms = self.latest_book_ms.max(Some(exchange_ms(ts_event)));
        self.invalidate_book();
    }

    fn mark_incomplete_depth(&mut self) {
        if !self.intervals.is_empty() {
            self.count("incomplete_depth_updates", 1_u64);
        }
        self.depth = if matches!(self.depth, BookDepth::Rebuilding { .. }) {
            BookDepth::Rebuilding { incomplete: true }
        } else {
            BookDepth::Unknown
        };
        self.last_book_invalidation = self.ordinal;
    }

    fn record_rejected_delta(
        &mut self,
        delta: &OrderBookDelta,
        before: QuantityRaw,
        after: QuantityRaw,
    ) {
        self.advance_ordinal(delta.ts_init);
        self.mark_incomplete_depth();
        // Rejected rows cannot advance the book watermark. A stated loss can
        // still explain a delayed print after depth has been restored.
        self.record_reservation(delta, before, before.saturating_sub(after));
    }

    fn record_reservation(
        &mut self,
        delta: &OrderBookDelta,
        before: QuantityRaw,
        size: QuantityRaw,
    ) {
        let ms = exchange_ms(delta.ts_event);
        if size > 0
            && ms >= self.closed_before_ms
            && !RecordFlag::F_SNAPSHOT.matches(delta.flags)
            && let Some(side) = delta.order.side
        {
            self.count("invalid_drop_quantity", size);
            self.groups
                .entry((ms, delta.order.price.raw()))
                .or_default()
                .drops
                .push(Decrease {
                    ordinal: self.ordinal,
                    ts_init: delta.ts_init,
                    side,
                    before,
                    size,
                    kind: DecreaseKind::ReservationOnly,
                });
        }
    }

    pub(super) fn advance_ordinal(&mut self, ts_init: UnixNanos) {
        self.ordinal += 1;
        self.ts_init = ts_init;
    }

    fn record_late_event(
        &mut self,
        kind: &'static str,
        venue_ms: u64,
        price: PriceRaw,
        trade_id: Option<TradeId>,
    ) {
        self.count(kind, 1_u64);
        if self.collect && self.late_event_samples.len() < 32 {
            self.late_event_samples.push(LateEvent {
                kind,
                ordinal: self.ordinal,
                ts_init: self.ts_init,
                venue_ms,
                closed_before_ms: self.closed_before_ms,
                price,
                trade_id,
            });
        }
    }

    pub(super) fn record_delta(
        &mut self,
        delta: &OrderBookDelta,
        side: Option<OrderSide>,
        before: QuantityRaw,
        after: QuantityRaw,
    ) -> Option<ResolvedDecrease> {
        self.advance_ordinal(delta.ts_init);
        let ms = exchange_ms(delta.ts_event);
        let late = ms < self.closed_before_ms;
        self.latest_book_ms = self.latest_book_ms.max(Some(ms));

        let snapshot = RecordFlag::F_SNAPSHOT.matches(delta.flags);
        let last = RecordFlag::F_LAST.matches(delta.flags);
        let rebuilding = matches!(self.depth, BookDepth::Rebuilding { .. });
        let clear = delta.action == BookAction::Clear;
        let top_only = RecordFlag::F_TOB.matches(delta.flags);
        let exposed = !self.intervals.is_empty();

        self.counters
            .entry("book_conflation_flag_unavailable")
            .or_insert(1);
        if delta.sequence == 0 {
            self.counters.entry("missing_book_sequence").or_insert(1);
            self.sequence = 0;
        } else {
            // An explicit CLEAR starts a new sequence. Within the replacement,
            // rows can share an update sequence or increment it by one.
            if !clear
                && self.sequence > 0
                && (delta.sequence > self.sequence.saturating_add(1)
                    || delta.sequence < self.sequence)
            {
                if exposed {
                    self.count("book_sequence_discontinuity", 1_u64);
                }
                self.mark_incomplete_depth();
            }

            self.sequence = delta.sequence;
        }

        if clear {
            if snapshot {
                self.depth = BookDepth::Rebuilding { incomplete: false };
            } else {
                self.depth = BookDepth::Unknown;
                self.last_book_invalidation = self.ordinal;

                if exposed {
                    self.count("unreconciled_book_resets", 1_u64);
                }
            }
        }

        if top_only {
            self.mark_incomplete_depth();
        }

        if snapshot
            && last
            && let BookDepth::Rebuilding { incomplete } = self.depth
        {
            self.depth = if incomplete {
                BookDepth::Unknown
            } else {
                BookDepth::Complete
            };
            self.book_snapshot = self.ordinal;
            self.book_snapshot_ms = ms;
        }

        let size = before.saturating_sub(after);
        if late {
            self.record_late_event("late_book_events", ms, delta.order.price.raw(), None);
            self.count("late_drop_quantity", size);
            return None;
        }

        if size == 0 || snapshot || clear {
            return None;
        }

        if rebuilding || self.depth != BookDepth::Complete {
            self.record_reservation(delta, before, size);
            return None;
        }

        let side = side?;
        let price = delta.order.price.raw();
        let group = self.groups.entry((ms, price)).or_default();
        let drop_index = group.drops.len();
        group.drops.push(Decrease {
            ordinal: self.ordinal,
            ts_init: delta.ts_init,
            side,
            before,
            size,
            kind: DecreaseKind::Observed,
        });

        let interval = self
            .intervals
            .values()
            .find(|i| i.price == price && i.side == side && i.known_depth)?;

        if !group
            .prints
            .iter()
            .any(|p| p.ordinal <= interval.start_ordinal)
        {
            return None;
        }

        // Later arrivals can only append to either stream. An earliest exact
        // pair is irrevocable, even if a residual split is still unresolved.
        let matched = group
            .equal_matches(side)
            .matched
            .into_iter()
            .find(|m| m.drop == drop_index)?;
        let print = group.prints[matched.print];
        if print.ordinal <= self.last_book_invalidation
            || print.ordinal > interval.start_ordinal
            || !interval.snapshot_allows_stale_print(print)
        {
            return None;
        }

        group.drops[drop_index].kind = DecreaseKind::ConfirmedExecution;
        Some(ResolvedDecrease {
            side,
            price,
            ordinal: self.ordinal,
            ts_init: delta.ts_init,
            before,
            residual: 0,
            stale_execution: size,
        })
    }

    /// Records a unique print, returning whether it can enter the matching iteration.
    pub(super) fn record_print(&mut self, tick: &TradeTick) -> bool {
        self.advance_ordinal(tick.ts_init);

        // The TradeTick schema carries no block or on-book provenance flag.
        self.counters
            .entry("trade_block_flag_unavailable")
            .or_insert(1);
        if !self.seen_trades.insert(tick.trade_id) {
            self.count("duplicate_prints", 1_u64);
            self.count("duplicate_print_quantity", tick.size.raw());
            return false;
        }

        let ms = exchange_ms(tick.ts_event);
        self.latest_trade_ms = self.latest_trade_ms.max(Some(ms));
        let print = QueuePrint {
            tick: *tick,
            ordinal: self.ordinal,
        };
        if ms < self.closed_before_ms {
            self.record_late_event("late_prints", ms, tick.price.raw(), Some(tick.trade_id));
            self.count("late_print_quantity", tick.size.raw());
        } else {
            if maker_side(tick.aggressor_side).is_none() {
                self.count("unknown_aggressor_prints", 1_u64);
                self.count("unknown_aggressor_quantity", tick.size.raw());
            } else {
                self.current_print = Some(print);
            }

            self.groups
                .entry((ms, tick.price.raw()))
                .or_default()
                .prints
                .push(print);
        }

        true
    }

    pub(super) fn eligible_volume(
        &self,
        print: QueuePrint,
        interval: QueueInterval,
    ) -> QuantityRaw {
        let key = (exchange_ms(print.tick.ts_event), print.tick.price.raw());
        let Some(group) = self.groups.get(&key) else {
            return 0;
        };
        let allocation = group.equal_matches(interval.side);

        let exact = allocation
            .matched
            .iter()
            .find(|m| group.prints[m.print].ordinal == print.ordinal);
        if let Some(matched) = exact {
            let drop = group.drops[matched.drop];
            return if drop.ordinal <= interval.start_ordinal
                || matches!(drop.kind, DecreaseKind::ReservationOnly)
            {
                0
            } else {
                matched.size
            };
        }

        // The final split can depend on later messages. Reserve any currently
        // possible pre-insertion portion before allowing this print to execute.
        let mut available = print.tick.size.raw();
        for (index, size) in allocation.drops_left {
            let drop = group.drops[index];
            if drop.ordinal <= interval.start_ordinal
                || matches!(drop.kind, DecreaseKind::ReservationOnly)
            {
                available = available.saturating_sub(size);
            }
        }
        available
    }

    pub(super) fn close_groups(&mut self) -> Vec<ResolvedDecrease> {
        let (Some(book_ms), Some(trade_ms)) = (self.latest_book_ms, self.latest_trade_ms) else {
            return Vec::new();
        };
        self.closed_before_ms = book_ms.min(trade_ms);

        // Advance the watermark even during CLEAR, then settle against the live
        // interval and valid depth after the replacement's last row.
        if matches!(self.depth, BookDepth::Rebuilding { .. }) {
            return Vec::new();
        }

        let mut resolved = Vec::new();

        while self
            .groups
            .first_key_value()
            .is_some_and(|(&(ms, _), _)| ms < self.closed_before_ms)
        {
            let ((ms, price), group) = self.groups.pop_first().unwrap();
            self.resolve_group(ms, price, &group, &mut resolved);
        }

        if resolved.is_empty() && self.resolved_waiting.is_empty() {
            return resolved;
        }

        // Only a possible cancellation can block book-order cancellation credit.
        let intervals: Vec<_> = self.intervals.values().copied().collect();
        let mut first_pending = BTreeMap::new();

        for ((_, price), events) in &self.groups {
            if events.has_unknown_aggressor() {
                continue;
            }

            for interval in intervals
                .iter()
                .filter(|i| i.known_depth && i.price == *price)
            {
                for (index, _) in events.equal_matches(interval.side).drops_left {
                    let drop = events.drops[index];
                    if matches!(drop.kind, DecreaseKind::Observed)
                        && interval.start_ordinal.max(self.last_book_invalidation) < drop.ordinal
                    {
                        let first = first_pending
                            .entry((*price, interval.side))
                            .or_insert(drop.ordinal);
                        *first = (*first).min(drop.ordinal);
                    }
                }
            }
        }
        resolved.append(&mut self.resolved_waiting);
        resolved.retain_mut(|drop| {
            if self.depth != BookDepth::Complete
                || drop.ordinal <= self.last_book_invalidation
                || !intervals.iter().any(|i| {
                    i.known_depth
                        && i.price == drop.price
                        && i.side == drop.side
                        && i.start_ordinal < drop.ordinal
                })
            {
                return false;
            }

            if drop.residual > 0
                && first_pending
                    .get(&(drop.price, drop.side))
                    .is_some_and(|&ordinal| ordinal < drop.ordinal)
            {
                self.resolved_waiting.push(ResolvedDecrease {
                    stale_execution: 0,
                    ..*drop
                });
                drop.residual = 0;
            }
            drop.residual > 0 || drop.stale_execution > 0
        });
        resolved.sort_unstable_by_key(|drop| drop.ordinal);
        resolved
    }

    fn resolve_group(
        &mut self,
        ms: u64,
        price: PriceRaw,
        group: &LevelEvents,
        resolved: &mut Vec<ResolvedDecrease>,
    ) {
        let unknown = group.has_unknown_aggressor();

        for side in [OrderSide::Buy, OrderSide::Sell] {
            let allocation = group.allocate(side);
            let ambiguous = !allocation.drops_left.is_empty() && !allocation.prints_left.is_empty();
            if ambiguous {
                self.count("ambiguous_partitions", 1_u64);
            }

            let interval = self
                .intervals
                .values()
                .find(|i| i.side == side && i.price == price)
                .copied();
            let mut matched_drops = vec![0; group.drops.len()];
            let mut matched_prints = vec![0; group.prints.len()];
            let mut stale_execution = vec![0; group.drops.len()];
            for m in allocation.matched {
                matched_drops[m.drop] += m.size;
                matched_prints[m.print] += m.size;
                self.count("matched_pair_count", 1_u64);
                if group.drops[m.drop].ordinal < group.prints[m.print].ordinal {
                    self.count("depth_first_pair_count", 1_u64);
                    self.count("depth_first_matched_quantity", m.size);
                }
                let drop = group.drops[m.drop];
                let print = group.prints[m.print];
                if matches!(drop.kind, DecreaseKind::Observed)
                    && self.depth == BookDepth::Complete
                    && let Some(interval) = interval
                    && interval.known_depth
                    && print.ordinal > self.last_book_invalidation
                    && print.ordinal <= interval.start_ordinal
                    && drop.ordinal > interval.start_ordinal
                {
                    if interval.snapshot_allows_stale_print(print) {
                        stale_execution[m.drop] += m.size;
                    } else {
                        self.count("stale_execution_across_snapshot", m.size);
                    }
                }
            }

            for (index, print) in group.prints.iter().enumerate() {
                if maker_side(print.tick.aggressor_side) == Some(side) {
                    self.count("resolved_print_count", 1_u64);
                    self.count("matched_print_quantity", matched_prints[index]);
                    self.count(
                        "unmatched_print_quantity",
                        print.tick.size.raw() - matched_prints[index],
                    );
                    if matched_prints[index] > 0 {
                        self.count("matched_print_count", 1_u64);
                    }
                    let remainder = print.tick.size.raw() - matched_prints[index];
                    if remainder > 0
                        && self.groups.get(&(ms + 1, price)).is_some_and(|events| {
                            events
                                .drops
                                .iter()
                                .any(|drop| drop.side == side && drop.size == remainder)
                        })
                    {
                        self.count("adjacent_ms_print_drop_candidates", 1_u64);
                        self.count("adjacent_ms_print_drop_candidate_quantity", remainder);
                    }
                }
            }

            for (index, drop) in group
                .drops
                .iter()
                .enumerate()
                .filter(|(_, d)| d.side == side)
            {
                let residual = drop.size - matched_drops[index];
                self.count("resolved_drop_count", 1_u64);
                self.count("matched_drop_quantity", matched_drops[index]);
                self.count("unmatched_drop_quantity", residual);
                if matched_drops[index] > 0 {
                    self.count("matched_drop_count", 1_u64);
                }

                if residual > 0 {
                    let adjacent_key = (ms + 1, price);
                    if self.groups.get(&adjacent_key).is_some_and(|events| {
                        events.prints.iter().any(|p| {
                            maker_side(p.tick.aggressor_side) == Some(side)
                                && p.tick.size.raw() == residual
                        })
                    }) {
                        self.count("adjacent_ms_drop_print_candidates", 1_u64);
                        self.count("adjacent_ms_drop_print_candidate_quantity", residual);
                    }
                }

                let residual =
                    if ambiguous || unknown || matches!(drop.kind, DecreaseKind::ReservationOnly) {
                        self.count("quarantined_drop_quantity", residual);
                        0
                    } else {
                        residual
                    };

                if (residual > 0 || stale_execution[index] > 0)
                    && interval.is_some_and(|i| i.known_depth && i.start_ordinal < drop.ordinal)
                {
                    resolved.push(ResolvedDecrease {
                        side,
                        price,
                        ordinal: drop.ordinal,
                        ts_init: drop.ts_init,
                        before: drop.before,
                        residual,
                        stale_execution: stale_execution[index],
                    });
                }
            }
        }
    }

    pub(super) fn record_censored(
        &mut self,
        interval: QueueInterval,
    ) -> Vec<(UnixNanos, QuantityRaw)> {
        let mut censored: Vec<_> = self
            .groups
            .iter()
            .filter(|((_, price), _)| *price == interval.price)
            .flat_map(|(_, events)| &events.drops)
            .filter(|drop| {
                matches!(drop.kind, DecreaseKind::Observed)
                    && drop.side == interval.side
                    && drop.ordinal > interval.start_ordinal
            })
            .map(|drop| (drop.ts_init, drop.size))
            .collect();
        self.resolved_waiting.retain(|drop| {
            if drop.price == interval.price
                && drop.side == interval.side
                && drop.ordinal > interval.start_ordinal
            {
                censored.push((drop.ts_init, drop.residual + drop.stale_execution));
                return false;
            }
            true
        });
        self.count("censored_drop_count", censored.len() as u64);

        for &(_, size) in &censored {
            self.count("censored_drop_quantity", size);
        }
        censored
    }

    pub(super) fn diagnostics(&self) -> QueueDiagnostics<'_> {
        QueueDiagnostics {
            events: &self.events,
            unranked_maker_fills: &self.unranked_maker_fills,
            late_event_samples: &self.late_event_samples,
            counters: &self.counters,
            pending_drop_count: self.groups.values().map(|g| g.drops.len()).sum(),
            pending_drop_quantity: self
                .groups
                .values()
                .flat_map(|g| &g.drops)
                .map(|d| u128::from(d.size))
                .sum(),
            pending_print_count: self.groups.values().map(|g| g.prints.len()).sum(),
            pending_print_quantity: self
                .groups
                .values()
                .flat_map(|g| &g.prints)
                .map(|p| u128::from(p.tick.size.raw()))
                .sum(),
        }
    }
}

pub(super) fn cancellation_credit(
    policy: L2QueuePolicy,
    residual: QuantityRaw,
    before: QuantityRaw,
    ahead: QuantityRaw,
    increment: QuantityRaw,
    fraction: &mut BigRational,
) -> QuantityRaw {
    if residual == 0 || before == 0 || ahead == 0 {
        return 0;
    }

    match policy {
        L2QueuePolicy::T => 0,
        L2QueuePolicy::F => residual.min(ahead),
        L2QueuePolicy::P => {
            // Carry exact sub-increment credit across drops at different displayed depths.
            let numerator = num_rational::BigRational::from_integer(residual.into())
                * BigRational::new(ahead.min(before).into(), before.into());
            *fraction += numerator / BigRational::from_integer(increment.into());
            let whole = fraction.to_integer();
            let units = QuantityRaw::try_from(whole.clone()).unwrap_or(QuantityRaw::MAX);
            *fraction -= BigRational::from_integer(whole);
            increment.saturating_mul(units).min(ahead)
        }
    }
}

impl OrderMatchingEngine {
    pub(super) fn has_executable_l2_depth(&self) -> bool {
        self.config.l2_queue_policy.is_none()
            || self
                .queue_state
                .as_ref()
                .is_some_and(|state| state.depth == BookDepth::Complete)
    }

    /// Enables queue event collection for this matching engine.
    pub fn enable_queue_diagnostics(&mut self) {
        self.queue_state.get_or_insert_with(Box::default).collect = true;
    }

    /// Returns collected events and current attribution counters, if enabled.
    #[must_use]
    pub fn queue_diagnostics(&self) -> Option<QueueDiagnostics<'_>> {
        self.queue_state.as_deref().map(QueueState::diagnostics)
    }

    fn displayed_queue_depth(&self, side: OrderSide, price: Price) -> QuantityRaw {
        self.book
            .get_quantity_at_level(
                price,
                OrderCore::opposite_side(side),
                self.instrument.size_precision(),
            )
            .raw()
    }

    pub(super) fn apply_l2_queue_delta(&mut self, delta: &OrderBookDelta) -> anyhow::Result<()> {
        let side = delta.order.side;
        let price = delta.order.price;
        let depth =
            |engine: &Self| side.map_or(0, |side| engine.displayed_queue_depth(side, price));
        let before = depth(self);

        if let Err(e) = self.book.apply_delta(delta) {
            if delta.instrument_id == self.book.instrument_id {
                self.reject_l2_queue_deltas(std::slice::from_ref(delta));
            }
            return Err(e.into());
        }
        let after = depth(self);
        let state = self.queue_state.as_mut().unwrap();
        let previous_snapshot = state.book_snapshot;
        let confirmed = state.record_delta(delta, side, before, after);

        if let Some(decrease) = confirmed {
            self.credit_l2_decrease(decrease);
        }
        let state = self.queue_state.as_ref().unwrap();
        if state.depth == BookDepth::Complete
            && state.book_snapshot != previous_snapshot
            && self.config.l2_queue_policy == Some(L2QueuePolicy::T)
        {
            let observations = state
                .intervals
                .values()
                .filter(|interval| {
                    interval.known_depth
                        && self.queue_ahead_total.get(&interval.order_id).is_some_and(
                            |&(_, ahead)| {
                                let price = Price::from_raw(
                                    interval.price,
                                    self.instrument.price_precision(),
                                );
                                ahead > self.displayed_queue_depth(interval.side, price)
                            },
                        )
                })
                .count();
            if observations > 0 {
                self.queue_state
                    .as_mut()
                    .unwrap()
                    .count("ahead_above_display_observations", observations as u64);
            }
        } else if let Some(side) = side {
            self.count_ahead_above_display(side, price.raw(), after);
        }
        self.credit_resolved_l2_decreases();
        Ok(())
    }

    pub(super) fn reject_l2_queue_deltas(&mut self, deltas: &[OrderBookDelta]) {
        // Track only stated levels so repeated rows use their own predecessor
        // without publishing any rejected depth or advancing the watermark.
        let mut levels = BTreeMap::new();
        let mut cleared = false;

        for delta in deltas
            .iter()
            .filter(|delta| delta.instrument_id == self.book.instrument_id)
        {
            if delta.action == BookAction::Clear {
                levels.clear();
                cleared = true;
            }
            let after = match delta.action {
                BookAction::Add | BookAction::Update => delta.order.size.raw(),
                BookAction::Delete | BookAction::Clear => 0,
            };
            let before = delta.order.side.map_or(0, |side| {
                levels
                    .insert((side, delta.order.price.raw()), after)
                    .unwrap_or_else(|| {
                        if cleared {
                            0
                        } else {
                            self.displayed_queue_depth(side, delta.order.price)
                        }
                    })
            });
            self.queue_state
                .as_mut()
                .unwrap()
                .record_rejected_delta(delta, before, after);
        }
        self.sync_l2_matching_quotes();
    }

    fn count_ahead_above_display(
        &mut self,
        side: OrderSide,
        price: PriceRaw,
        displayed: QuantityRaw,
    ) {
        let state = self.queue_state.as_mut().unwrap();
        if state.depth == BookDepth::Complete
            && state
                .intervals
                .values()
                .filter(|i| i.side == side && i.price == price && i.known_depth)
                .any(|i| {
                    self.queue_ahead_total
                        .get(&i.order_id)
                        .is_some_and(|&(_, ahead)| ahead > displayed)
                })
        {
            state.count("ahead_above_display_observations", 1_u64);
        }
    }

    pub(super) fn record_queue_snapshot(
        &mut self,
        order: &OrderAny,
        price: Price,
        displayed: QuantityRaw,
    ) {
        let state = self.queue_state.as_mut().unwrap();
        let selected = self.config.l2_queue_policy.is_some();
        let side = order.order_side();
        if selected {
            assert!(
                !state.intervals.values().any(|i| i.side == side),
                "L2 queue policy requires one resting simulated order per side",
            );
        }

        let now = state.ts_init.max(self.clock.borrow().timestamp_ns());
        state.advance_ordinal(now);
        let known_depth = !selected || state.depth == BookDepth::Complete;
        if !known_depth {
            state.count("unknown_insertion_depth", 1_u64);
        }

        let interval = QueueInterval {
            id: state.ordinal,
            order_id: order.client_order_id(),
            side,
            price: price.raw(),
            start_ordinal: state.ordinal,
            start_ts_init: now,
            start_book_snapshot: state.book_snapshot,
            start_book_snapshot_ms: state.book_snapshot_ms,
            known_depth,
        };
        state.intervals.insert(interval.order_id, interval);
        let ahead = known_depth.then_some(displayed);
        self.emit_queue_event(
            "snapshot",
            interval,
            None,
            ahead,
            ahead,
            order.leaves_qty().raw(),
            None,
        );
    }

    pub(super) fn record_queue_removal(&mut self, interval: QueueInterval) {
        let state = self.queue_state.as_mut().unwrap();
        let now = state.ts_init.max(self.clock.borrow().timestamp_ns());
        state.advance_ordinal(now);
        state.intervals.swap_remove(&interval.order_id);
        state.fractions.swap_remove(&interval.order_id);
        let censored = if self.config.l2_queue_policy.is_some() {
            state.record_censored(interval)
        } else {
            Vec::new()
        };
        let ahead = self
            .queue_ahead_total
            .get(&interval.order_id)
            .and_then(|&(_, ahead)| interval.known_depth.then_some(ahead));

        for (received, size) in censored {
            self.emit_queue_event(
                "credit_censored",
                interval,
                ahead,
                ahead,
                None,
                size,
                Some(now.as_u64().saturating_sub(received.as_u64())),
            );
        }
        self.emit_queue_event("remove", interval, ahead, None, None, 0, None);
    }

    pub(super) fn credit_resolved_l2_decreases(&mut self) {
        let decreases = self.queue_state.as_mut().unwrap().close_groups();
        for decrease in decreases {
            self.credit_l2_decrease(decrease);
        }
    }

    fn credit_l2_decrease(&mut self, decrease: ResolvedDecrease) {
        let policy = self.config.l2_queue_policy.unwrap();
        let Some(ids) = self.queue_ids_by_price.get(&decrease.price) else {
            return;
        };
        let state = self.queue_state.as_mut().unwrap();
        let Some(interval) = ids
            .iter()
            .filter_map(|id| state.intervals.get(id))
            .find(|interval| {
                interval.side == decrease.side
                    && interval.known_depth
                    && interval.start_ordinal < decrease.ordinal
            })
            .copied()
        else {
            return;
        };
        let id = interval.order_id;
        let (_, ahead) = self.queue_ahead_total[&id];
        let correction = ahead.min(decrease.stale_execution);
        let after_execution = ahead - correction;
        let delay = Some(
            state
                .ts_init
                .as_u64()
                .saturating_sub(decrease.ts_init.as_u64()),
        );

        if decrease.residual > 0 && decrease.before == 0 {
            state.count("positive_residual_at_empty_level", 1_u64);
        }

        let credit = cancellation_credit(
            policy,
            decrease.residual,
            decrease.before,
            after_execution,
            self.instrument.size_increment().raw(),
            state.fractions.entry(id).or_default(),
        );
        let new_ahead = after_execution - credit;
        self.reduce_queue_ahead(id, decrease.price, ahead, new_ahead);
        if correction > 0 {
            self.emit_queue_event(
                "stale_execution",
                interval,
                Some(ahead),
                Some(after_execution),
                Some(decrease.before),
                correction,
                delay,
            );
        }
        if decrease.residual > 0 {
            self.emit_queue_event(
                "cancellation_credit",
                interval,
                Some(after_execution),
                Some(new_ahead),
                Some(decrease.before),
                credit,
                delay,
            );
        }
    }

    pub(super) fn allocate_l2_queue_print(&mut self) {
        self.queue_excess.clear();
        let state = self.queue_state.as_mut().unwrap();
        let Some(print) = state.current_print else {
            return;
        };
        let Some(side) = maker_side(print.tick.aggressor_side) else {
            return;
        };
        let Some(interval) = state.intervals.values().find(|i| i.side == side).copied() else {
            return;
        };

        let price = print.tick.price.raw();
        let through = match side {
            OrderSide::Buy => price < interval.price,
            OrderSide::Sell => price > interval.price,
        };
        if price != interval.price && !through {
            return;
        }

        if print.ordinal <= interval.start_ordinal || print.tick.ts_init < interval.start_ts_init {
            state.count("age_veto_prints", 1_u64);
            return;
        }

        if !interval.known_depth || state.depth != BookDepth::Complete {
            state.count("incomplete_depth_veto_prints", 1_u64);
            return;
        }

        let available = state.eligible_volume(print, interval);
        if available < print.tick.size.raw() {
            state.count(
                "pre_insertion_volume_withheld",
                print.tick.size.raw() - available,
            );
        }
        // Reserve pre-insertion execution as already spent for this interval.
        self.trade_consumption = self
            .trade_consumption
            .max(print.tick.size.raw() - available);
        let available = print.tick.size.raw().saturating_sub(self.trade_consumption);
        if available == 0 {
            return;
        }

        let id = interval.order_id;
        let Some(order) = self.order_snapshot(id) else {
            return;
        };
        if order.is_closed() || order.leaves_qty().is_zero() {
            return;
        }

        let ahead = self.queue_ahead_total[&id].1;
        if through && ahead > 0 {
            self.emit_queue_event(
                "blocked_through",
                interval,
                Some(ahead),
                Some(ahead),
                None,
                available.min(order.leaves_qty().raw()),
                None,
            );
            return;
        }

        let burn = ahead.min(available);
        self.trade_consumption += burn;
        self.queue_excess.insert(id, available - burn);
        if burn > 0 {
            self.reduce_queue_ahead(id, interval.price, ahead, ahead - burn);
            self.emit_queue_event(
                "trade_depletion",
                interval,
                Some(ahead),
                Some(ahead - burn),
                None,
                burn,
                None,
            );
        }
    }

    pub(super) fn record_native_blocked_through(&mut self, order: &OrderAny) {
        let id = order.client_order_id();
        let state = self.queue_state.as_ref().unwrap();
        let (Some(print), Some(&interval), Some(&(price, ahead))) = (
            state.current_print,
            state.intervals.get(&id),
            self.queue_ahead_total.get(&id),
        ) else {
            return;
        };
        if order.liquidity_side() != Some(LiquiditySide::Maker)
            || maker_side(print.tick.aggressor_side) != Some(interval.side)
            || order.price().is_none_or(|limit| limit.raw() != price)
            || ahead == 0
        {
            return;
        }

        let through = match interval.side {
            OrderSide::Buy => print.tick.price.raw() < price,
            OrderSide::Sell => print.tick.price.raw() > price,
        };
        let potential = print
            .tick
            .size
            .raw()
            .saturating_sub(self.trade_consumption)
            .min(order.leaves_qty().raw());
        if through && potential > 0 {
            self.emit_queue_event(
                "blocked_through",
                interval,
                Some(ahead),
                Some(ahead),
                None,
                potential,
                None,
            );
        }
    }

    pub(super) fn record_queue_fill(&mut self, fill: &OrderFilled) {
        if fill.liquidity_side != LiquiditySide::Maker {
            return;
        }

        let id = fill.client_order_id;
        let quantity = fill.last_qty.raw();
        let state = self.queue_state.as_mut().unwrap();
        let interval = state.intervals.get(&id).copied();
        let rank = self.queue_ahead_total.get(&id);
        let (Some(interval), Some(&(_, ahead))) = (interval, rank) else {
            if self.config.l2_queue_policy.is_none() && state.collect {
                state.unranked_maker_fills.push(UnrankedMakerFill {
                    order_id: id,
                    side: fill.order_side,
                    price: fill.last_px.raw(),
                    quantity,
                    ts_init: fill.ts_init,
                    reason: if rank.is_none() {
                        "missing_queue_rank"
                    } else {
                        "missing_queue_interval"
                    },
                });
            }
            return;
        };
        if self.config.l2_queue_policy.is_some() {
            let excess = self
                .queue_excess
                .get_mut(&id)
                .expect("maker fill requires an eligible print");
            *excess -= quantity;
            self.trade_consumption += quantity;
        }
        self.emit_queue_event(
            "maker_fill",
            interval,
            Some(ahead),
            Some(ahead),
            None,
            quantity,
            None,
        );
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "records a single queue diagnostic observation"
    )]
    fn emit_queue_event(
        &mut self,
        kind: &'static str,
        interval: QueueInterval,
        ahead_before: Option<QuantityRaw>,
        ahead: Option<QuantityRaw>,
        displayed: Option<QuantityRaw>,
        quantity: QuantityRaw,
        delay_ns: Option<u64>,
    ) {
        let state = self.queue_state.as_mut().unwrap();
        state.count(kind, 1_u64);
        if state.collect {
            let trade = state.current_print.map(|print| print.tick);
            state.events.push(QueueDiagnosticEvent {
                kind,
                interval,
                ordinal: state.ordinal,
                ts_init: state.ts_init,
                ahead_before,
                ahead,
                displayed,
                quantity,
                delay_ns,
                trade_id: trade.map(|t| t.trade_id),
                trade_quantity: trade.map(|t| t.size.raw()),
                trade_price: trade.map(|t| t.price.raw()),
                trade_ts_event: trade.map(|t| t.ts_event),
            });
        }
    }
}
