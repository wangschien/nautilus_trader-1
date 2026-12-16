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

//! Client-lifetime registry of Kalshi fill delivery obligations.
//!
//! Application of a fill stays with `ExecutionEngine.process` (`OrderFilled` into Cache, then
//! `events.order_filled.*` / `events.order_fill_declined.*`). Cache is the receipt
//! (`Cache.order` / the order's retained `OrderFilled`). `OrderManager.handle_order_filled` is
//! the strategy callback and is not a completion authority. Startup and gap reports use
//! `ExecutionEngine.reconcile_fill_report` / `reconcile_execution_report` only.
//!
//! The registry exists because those official objects can show the same order contents before the
//! adapter has seen a fill, after a scoped REST row, and after the fill is sitting in a held
//! channel. The engine does not see the WebSocket receiver or the REST coverage cutoff, and the
//! strategy manager does not see a failed send or a first decline. That private delivery state is
//! the operator-approved exception to the rule against a parallel tracker (KNOWLEDGE section 4).
//! Nautilus structure sections 2, 3, 5 and 7 are the capabilities this file does not reimplement.
//!
//! Kalshi has one `BinaryOption` (the YES contract). Buying NO sells YES. One order can accumulate
//! distinct partials. The application key is `(ClientOrderId, TradeId)`. REST `fill_id` is the
//! public `TradeId`; a row where `fill_id` and `trade_id` disagree is rejected before it gets here.

use std::{
    collections::{HashMap, HashSet},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
};

use nautilus_common::cache::Cache;
use nautilus_core::{UUID4, UnixNanos};
use nautilus_model::{
    enums::{LiquiditySide, OrderSide},
    events::{OrderEventAny, OrderFilled},
    identifiers::{AccountId, ClientOrderId, InstrumentId, TradeId, VenueOrderId},
    orders::{Order, OrderAny},
    types::{Currency, Money, Price, Quantity},
};
use rust_decimal::Decimal;

/// The closure is not part of the registry's debug output.
#[derive(Clone)]
struct Wake(Arc<dyn Fn(bool) + Send + Sync>);

impl std::fmt::Debug for Wake {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("Wake")
    }
}

/// Application state of one bound fill. `Absent` is a missing row, not a stored discriminant.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum ApplicationState {
    /// Observed and owed, with no outstanding delivery. REST can be the first evidence.
    Noticed,
    /// First application enqueued. The outcome is not recorded yet.
    Pending,
    /// Positive engine publication or an exact owner-thread Cache receipt. Absorbing.
    Accepted,
    /// Unconfirmed first decline. A retry of that application is owed.
    Declined,
}

/// Where an `Accepted` proof came from. A private send is not a proof.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum ProofSource {
    Publication,
    CacheReceipt,
}

/// What an owner-thread Cache read found for a declined event.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum CacheLookup {
    /// Bound order contains this trade with the validated terms.
    Exact,
    /// Bound order contains this trade with different terms.
    Conflict,
    /// Cache could not be read. The rejection stays unverified.
    #[allow(dead_code)]
    Unavailable,
    /// Cache was readable and the trade is not on the bound order.
    Missing,
}

/// Validated economics for one fill. An id match without these terms is not a receipt.
///
/// Design:45-46, root 6. Cache order events are the receipt (Nautilus structure §§3 and 6).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(super) struct FillTerms {
    pub side: OrderSide,
    pub quantity: Quantity,
    pub price: Price,
    pub commission: Money,
    pub liquidity_side: LiquiditySide,
    pub venue_order_id: VenueOrderId,
    pub instrument_id: InstrumentId,
    /// Venue execution instant from the validated `FillReport.ts_event`.
    ///
    /// Compared with the retained `OrderFilled.ts_event`. Not `ts_init`, an order
    /// update, a notice floor, a position summary, or an account time.
    pub ts_event: UnixNanos,
}

impl FillTerms {
    pub(super) fn from_event(fill: &OrderFilled) -> Option<FillReceipt> {
        (fill.currency == Currency::USD()).then_some(())?;
        let commission = fill.commission?;
        (commission.currency == Currency::USD()).then_some(())?;
        Some(FillReceipt {
            terms: Self {
                side: fill.order_side,
                quantity: fill.last_qty,
                price: fill.last_px,
                commission,
                liquidity_side: fill.liquidity_side,
                venue_order_id: fill.venue_order_id,
                instrument_id: fill.instrument_id,
                ts_event: fill.ts_event,
            },
            event_id: fill.event_id,
        })
    }
}

const NANOS_PER_MILLI: u64 = 1_000_000;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct WsFill {
    pub terms: FillTerms,
    pub client: Option<ClientOrderId>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct FillReceipt {
    pub terms: FillTerms,
    pub event_id: UUID4,
}

pub(super) enum FillSource {
    Rest(FillTerms),
    Receipt(FillReceipt),
}

impl From<FillTerms> for FillSource {
    fn from(terms: FillTerms) -> Self {
        Self::Rest(terms)
    }
}

impl From<FillReceipt> for FillSource {
    fn from(receipt: FillReceipt) -> Self {
        Self::Receipt(receipt)
    }
}

impl From<FillReceipt> for FillTerms {
    fn from(receipt: FillReceipt) -> Self {
        receipt.terms
    }
}

fn times_agree(a: UnixNanos, ws_a: bool, b: UnixNanos, ws_b: bool) -> bool {
    if ws_a == ws_b {
        a == b
    } else {
        a.as_u64() / NANOS_PER_MILLI == b.as_u64() / NANOS_PER_MILLI
    }
}

fn terms_agree(a: FillTerms, ws_a: bool, b: FillTerms, ws_b: bool) -> bool {
    times_agree(a.ts_event, ws_a, b.ts_event, ws_b)
        && FillTerms {
            ts_event: b.ts_event,
            ..a
        } == b
}

#[derive(Default)]
pub(super) struct PositionCoverage {
    pub pending_fill: bool,
    pub retained: bool,
    pub latest_execution: UnixNanos,
    pub earliest_order: UnixNanos,
    pub volume: Option<Decimal>,
}

/// Retained WebSocket or pre-bind venue evidence. This is not an application state.
///
/// Coverage is the validated `(trade, version)` pair. `sequence == 0` is the producer
/// default and is never a cutoff that marks the row read. An identity upgrade
/// takes a new version. Equivalent delivery keeps the validated version.
#[derive(Clone, Debug)]
pub(super) struct FillNotice {
    pub instrument: Option<InstrumentId>,
    pub order: Option<VenueOrderId>,
    /// First contradictory named order received before the original fill was bound.
    pub conflicting_order: Option<VenueOrderId>,
    /// Transient REST attribution and the quantity it can explain on that order.
    pub disputed_order: Option<(VenueOrderId, Decimal)>,
    /// Supplied market ticker. Empty when the frame omitted it.
    pub ticker: String,
    pub ts_event: UnixNanos,
    pub sequence: u64,
    /// Durable identity assigned at intake. Zero means the row was never recorded.
    pub version: u64,
    /// A supplied order id was present but not a usable venue id. Do not treat that as a legacy omit.
    ///
    /// Design:55, Design:68, root 3.
    pub malformed_order: bool,
    /// Contributing order source time this notice owns. Not the searchable floor.
    ///
    /// A time lives only while this notice or the instrument summary holds it.
    /// A cleared summary does not leave its time here for a later notice to inherit.
    pub contributed: Option<UnixNanos>,
}

/// A REST or owner-report row recorded before binding. Design:33, root 3.
#[derive(Clone, Debug)]
pub(super) struct RestIntake {
    pub ticker: String,
    pub venue_order_id: String,
    pub ts_event: UnixNanos,
    pub terms: Option<FillTerms>,
    /// Registry observation order of the first full terms. Zero means terms are absent.
    ///
    /// Independent of `ts_event`. A later page can lower the time without replacing terms.
    observed_at: u64,
    client: Option<ClientOrderId>,
    objection_at: u64,
    provisional_count: Option<Decimal>,
}

/// What an incoming observation is. One merge compares it with the facts already held.
enum Incoming {
    /// Validated scoped report. May establish the first expectation.
    Scoped(FillTerms),
    /// Engine publication with a known commission.
    Published(FillReceipt),
    /// Engine publication that named the fill and omitted the fee.
    ///
    /// The other fields stay. A zero candidate fee is not this witness.
    PublishedUnpriced(PartialFill),
    /// Worker or page candidate. It cannot establish the expectation against a contrary publication.
    Candidate(FillTerms),
    /// Cache order event. Only hydration can bootstrap from canonical history.
    Cached {
        terms: Option<FillTerms>,
        bare: PartialFill,
        event_id: UUID4,
        hydrate: bool,
    },
}

/// Non-fee identity from a publication whose commission was absent.
///
/// A stored zero is not a stand-in. Equality here ignores the fee.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct PartialFill {
    side: OrderSide,
    quantity: Quantity,
    price: Price,
    liquidity_side: LiquiditySide,
    venue_order_id: VenueOrderId,
    instrument_id: InstrumentId,
    ts_event: UnixNanos,
}

impl PartialFill {
    fn from_event(fill: &OrderFilled) -> Self {
        Self {
            side: fill.order_side,
            quantity: fill.last_qty,
            price: fill.last_px,
            liquidity_side: fill.liquidity_side,
            venue_order_id: fill.venue_order_id,
            instrument_id: fill.instrument_id,
            ts_event: fill.ts_event,
        }
    }

    fn agrees(self, terms: FillTerms, ws: bool) -> bool {
        self.side == terms.side
            && self.quantity == terms.quantity
            && self.price == terms.price
            && self.liquidity_side == terms.liquidity_side
            && self.venue_order_id == terms.venue_order_id
            && self.instrument_id == terms.instrument_id
            && times_agree(self.ts_event, false, terms.ts_event, ws)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Delivery {
    Ready,
    Pending(UUID4, ReceiptCheck),
    Accepted(ProofSource),
    Declined(UUID4),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ReceiptCheck {
    Awaiting,
    DeferredDecline,
    Conflict,
}

#[derive(Clone, Debug)]
struct RetainedReceipt {
    fill: Box<OrderFilled>,
    followed_decline: bool,
}

#[derive(Clone, Debug)]
struct BoundFill {
    delivery: Delivery,
    owned: bool,
    established_conflict_at: u64,
    conflicting_cache_event: Option<UUID4>,
    /// Canonical event awaiting incorporation into the retained recovery context.
    receipt: Option<RetainedReceipt>,
    lookback: UnixNanos,
    venue_order_id: Option<VenueOrderId>,
    instrument_id: Option<InstrumentId>,
    retired_ws_version: Option<u64>,
    /// The worker prepared this attribution and has yet to offer it.
    provisional_candidate: bool,
    /// First validated scoped expectation. Distinct from the applied event.
    economics: Option<FillTerms>,
    economics_ws: bool,
    /// Only a successful guarded WS offer can identify its resulting publication or Cache receipt.
    ws_offer: Option<FillReceipt>,
    ws_intake: Option<(u64, WsFill)>,
    /// The first compatible REST instant remains exact after any WS replay.
    rest_instant: Option<UnixNanos>,
    /// Observation order of `economics`. Zero until the first full terms are stored.
    ///
    /// Compared with intake `observed_at`. The smaller number wins. The venue
    /// timestamp is not this order.
    economics_at: u64,
    /// Observation order of the latest unresolved objection. Zero means none.
    ///
    /// A repeated disagreement replaces it. A pass can discharge the objection
    /// only when this value is at or below the cutoff taken before its read.
    objection_at: u64,
    /// Publication witness. Not REST coverage, private inclusion, or a grant.
    ///
    /// An incomplete publication leaves this empty. It does not invent terms.
    applied: Option<FillTerms>,
    applied_ws: bool,
    /// Publication identity recorded when the fee was absent. Not a zero fee.
    partial_publication: Option<PartialFill>,
    /// The publication omitted the commission. A proposed fee, including zero, does not supply it.
    commission_unknown: bool,
}

impl BoundFill {
    fn noticed(lookback: UnixNanos, owned: bool) -> Self {
        Self {
            delivery: Delivery::Ready,
            owned,
            established_conflict_at: 0,
            conflicting_cache_event: None,
            receipt: None,
            lookback,
            venue_order_id: None,
            instrument_id: None,
            retired_ws_version: None,
            provisional_candidate: false,
            economics: None,
            economics_ws: false,
            ws_offer: None,
            ws_intake: None,
            rest_instant: None,
            economics_at: 0,
            objection_at: 0,
            applied: None,
            applied_ws: false,
            partial_publication: None,
            commission_unknown: false,
        }
    }
}

impl BoundFill {
    fn state(&self) -> ApplicationState {
        match self.delivery {
            Delivery::Ready => ApplicationState::Noticed,
            Delivery::Pending(..) => ApplicationState::Pending,
            Delivery::Accepted(_) => ApplicationState::Accepted,
            Delivery::Declined(_) => ApplicationState::Declined,
        }
    }

    fn verification_due(&self) -> bool {
        self.objection_at != 0 || self.receipt_unresolved()
    }

    fn receipt_needs_source(&self) -> bool {
        self.receipt.as_ref().is_some_and(|receipt| receipt.followed_decline)
    }

    fn receipt_unresolved(&self) -> bool {
        self.established_conflict_at != 0
            || self.commission_unknown
            || matches!(
                self.delivery,
                Delivery::Pending(_, ReceiptCheck::DeferredDecline | ReceiptCheck::Conflict)
            )
    }

    fn witnesses(&self) -> [Option<(FillTerms, bool)>; 2] {
        [
            self.economics.map(|terms| (terms, self.economics_ws)),
            self.applied.map(|terms| (terms, self.applied_ws)),
        ]
    }

    fn expectation_matches(&self, terms: FillTerms, ws: bool) -> bool {
        self.economics
            .is_some_and(|held| terms_agree(held, self.economics_ws, terms, ws))
    }

    fn matches(&self, terms: FillTerms, ws: bool) -> bool {
        (self.economics.is_none() || self.expectation_matches(terms, ws))
            && self.application_matches(terms, ws)
            && (self.ws_offer.is_none()
                || self
                    .rest_instant
                    .is_none_or(|ts| times_agree(ts, false, terms.ts_event, ws)))
    }

    fn application_matches(&self, terms: FillTerms, ws: bool) -> bool {
        self.venue_order_id
            .is_none_or(|id| id == terms.venue_order_id)
            && self
                .instrument_id
                .is_none_or(|id| id == terms.instrument_id)
            && self
                .applied
                .is_none_or(|held| terms_agree(held, self.applied_ws, terms, ws))
            && self
                .partial_publication
                .is_none_or(|held| held.agrees(terms, ws))
    }

    fn ws_receipt(&self, terms: FillTerms, event_id: UUID4) -> bool {
        self.ws_offer == Some(FillReceipt { terms, event_id })
    }

    fn merge_rest(&mut self, terms: FillTerms, at: u64) {
        if self.ws_offer.is_none() {
            if self.economics.is_none() || at < self.economics_at || self.economics == Some(terms) {
                self.rest_instant = Some(terms.ts_event);
            }
        } else if self.matches(terms, false) {
            self.rest_instant.get_or_insert(terms.ts_event);
        }
        if self.economics_ws {
            if !self.matches(terms, false) {
                self.objection_at = self.objection_at.max(at);
            }
        } else {
            compare_terms(
                &mut self.economics,
                &mut self.economics_at,
                &mut self.objection_at,
                terms,
                at,
            );
        }
    }

    fn canonical_evidence_complete(&self) -> bool {
        matches!(self.delivery, Delivery::Accepted(_))
            && self.economics.is_some()
            && !self.verification_due()
    }
}

/// One registry per execution client. The same instance survives stop and reconnect.
#[derive(Debug, Default)]
pub(super) struct FillRegistry {
    bound: HashMap<(ClientOrderId, TradeId), BoundFill>,
    by_client: HashMap<ClientOrderId, HashSet<TradeId>>,
    by_trade: HashMap<TradeId, HashSet<ClientOrderId>>,
    rest_by_venue: HashMap<String, HashSet<TradeId>>,
    notices: HashMap<TradeId, FillNotice>,
    /// REST and owner-report rows retained before the worker binds them. Design:33, root 3.
    rest: HashMap<TradeId, RestIntake>,
    /// `fill_id` disagreed with `trade_id`, or another identity conflict. Never guessed.
    identity_conflict: bool,
    /// Instrument time of retired fill evidence, for position-notice checks only.
    coverage: HashMap<InstrumentId, UnixNanos>,
    /// Contributing order source time owned by the live coverage summary.
    ///
    /// Independent of a fill's searchable floor. Absent when the summary is gone,
    /// so a spent time cannot raise the next summary or skip a volume check.
    /// Design:117.
    summary_source: HashMap<InstrumentId, UnixNanos>,
    /// Next notice version. Zero is never assigned.
    notice_version: u64,
    wake: Option<Wake>,
    /// Close-only handle. The registry can revoke a grant. It cannot set one.
    ready_close: Option<Arc<AtomicBool>>,
    /// Canonical histories examined. A visit is not a receipt.
    #[cfg(test)]
    hydrated_orders: Vec<ClientOrderId>,
    /// Monotonic observation order for this client. Zero is unused.
    occurrence: AtomicU64,
    /// First verified decline of an owned enqueued fill. Later declines cannot replace it.
    ///
    /// Process-local. Repair, purge, stop, disconnect, and reconnect leave it in place.
    hard_fault: Option<HardTradeFault>,
}

/// First hard trade fault for this execution client. One record, not a counter.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct HardTradeFault {
    pub client: ClientOrderId,
    pub trade: TradeId,
    pub event: UUID4,
    pub cause: &'static str,
}

/// Stable cause stored with the first verified decline. The declined event is the negative.
pub(super) const HARD_TRADE_FAULT_CAUSE: &str =
    "engine declined the enqueued fill; the readable cache omitted the order or its fill";

/// A missing timestamp is not a concrete floor. A known one can only lower the bound.
fn tighten_lookback(current: UnixNanos, incoming: UnixNanos) -> UnixNanos {
    if incoming == UnixNanos::default() {
        return current;
    }
    if current == UnixNanos::default() {
        return incoming;
    }
    current.min(incoming)
}

impl RestIntake {
    fn matches(
        &self,
        client: ClientOrderId,
        venue: VenueOrderId,
        instrument: InstrumentId,
    ) -> bool {
        self.client.is_none_or(|bound| bound == client)
            && self.venue_order_id == venue.as_str()
            && self.ticker == instrument.symbol.as_str()
    }
}

/// Keeps the earliest expectation and records the occurrence of a later disagreement.
fn compare_terms(
    first: &mut Option<FillTerms>,
    first_at: &mut u64,
    objection_at: &mut u64,
    terms: FillTerms,
    at: u64,
) {
    match *first {
        None => {
            *first = Some(terms);
            *first_at = at;
        }
        Some(held) => {
            if held != terms {
                *objection_at = (*objection_at).max(at.max(*first_at));
            }
            if at < *first_at {
                *first = Some(terms);
                *first_at = at;
            }
        }
    }
}

impl FillRegistry {
    pub(super) fn new() -> Self {
        Self::default()
    }

    pub(super) fn shared() -> Arc<Mutex<Self>> {
        Arc::new(Mutex::new(Self::new()))
    }

    /// Replaces the worker wake. A stopped client's old sender is not reused.
    pub(super) fn set_wake(&mut self, wake: Arc<dyn Fn(bool) + Send + Sync>) {
        self.wake = Some(Wake(wake));
    }

    fn wake(&self, application: bool) {
        if let Some(wake) = &self.wake {
            wake.0(application);
        }
    }

    pub(super) fn wake_application(&self) {
        self.wake(true);
    }

    pub(super) fn request_evidence(&self) {
        self.revoke_ready(false);
    }

    pub(super) fn notices(&self) -> &HashMap<TradeId, FillNotice> {
        &self.notices
    }

    pub(super) fn expected_notice_order(
        &self,
        trade: TradeId,
        ticker: &str,
    ) -> Option<VenueOrderId> {
        let notice = self.notices.get(&trade)?;
        if notice.conflicting_order.is_some() {
            return None;
        }
        Self::scoped_notice_order(notice, ticker)
    }

    fn scoped_notice_order(notice: &FillNotice, ticker: &str) -> Option<VenueOrderId> {
        (notice
            .instrument
            .is_some_and(|id| id.symbol.as_str() == ticker)
            && (notice.ticker.is_empty() || notice.ticker == ticker)
            && !notice.malformed_order)
            .then_some(notice.order)
            .flatten()
    }

    pub(super) fn conflicts_with_notice(&self, trade: TradeId, ticker: &str, venue: &str) -> bool {
        self.notices.get(&trade).is_some_and(|notice| {
            notice.order.is_some()
                && (self
                    .expected_notice_order(trade, ticker)
                    .is_none_or(|expected| expected.as_str() != venue))
        })
    }

    /// Checks private recovery eligibility before the venue execution is verified.
    pub(super) fn recovery_delivery_conflicts(
        &self,
        trade: TradeId,
        ticker: &str,
        venue: &str,
    ) -> bool {
        self.conflicts_with_notice(trade, ticker, venue)
            && !self.notices.get(&trade).is_some_and(|notice| {
                notice.conflicting_order.is_some_and(|witness| {
                    Self::scoped_notice_order(notice, ticker)
                        .is_some_and(|original| original != witness && original.as_str() == venue)
                })
            })
    }

    pub(super) fn observe_recovery_attribution(
        &mut self,
        trade: TradeId,
        ticker: &str,
        venue: VenueOrderId,
        ts: UnixNanos,
        quantity: Decimal,
    ) -> bool {
        !self.recovery_delivery_conflicts(trade, ticker, venue.as_str())
            || self.observe_rest_attribution(trade, ticker, venue, ts, quantity)
    }

    /// Keeps the search floor and the counterpart without binding disputed economics.
    pub(super) fn observe_rest_attribution(
        &mut self,
        trade: TradeId,
        ticker: &str,
        venue: VenueOrderId,
        ts: UnixNanos,
        quantity: Decimal,
    ) -> bool {
        if !self.conflicts_with_notice(trade, ticker, venue.as_str()) {
            return true;
        }
        if self.expected_notice_order(trade, ticker).is_some() {
            let notice = self.notices.get_mut(&trade).expect("named notice");
            notice.ts_event = tighten_lookback(notice.ts_event, ts);
            notice.disputed_order.get_or_insert((venue, quantity));
        }
        false
    }

    pub(super) fn disputed_quantity(
        &self,
        instrument: InstrumentId,
        venue: VenueOrderId,
    ) -> anyhow::Result<Decimal> {
        self.notices
            .values()
            .filter(|notice| notice.instrument == Some(instrument))
            .filter_map(|notice| notice.disputed_order)
            .filter(|(order, _)| *order == venue)
            .try_fold(Decimal::ZERO, |sum, (_, quantity)| {
                sum.checked_add(quantity.max(Decimal::ZERO))
                    .ok_or_else(|| anyhow::anyhow!("Kalshi disputed quantity overflow"))
            })
    }

    /// An omitted REST row can be covered by its exact, already applied execution.
    pub(super) fn applied_notice(&self, trade: TradeId) -> Option<(ClientOrderId, FillTerms)> {
        let mut applied = self.by_trade.get(&trade)?.iter().filter_map(|&client| {
            let row = self.bound.get(&(client, trade))?;
            let terms = row.economics?;
            (row.canonical_evidence_complete()
                && !row.receipt_needs_source()
                && !self.conflicts_with_notice(
                    trade,
                    terms.instrument_id.symbol.as_str(),
                    terms.venue_order_id.as_str(),
                )
                && self.notices.get(&trade).is_some_and(|notice| {
                    !notice.malformed_order
                        && notice.conflicting_order.is_none()
                        && notice.instrument.is_none_or(|id| id == terms.instrument_id)
                        && (notice.ticker.is_empty()
                            || notice.ticker == terms.instrument_id.symbol.as_str())
                }))
            .then_some((client, terms))
        });
        let result = applied.next()?;
        applied.next().is_none().then_some(result)
    }

    pub(super) fn notices_mut(&mut self) -> &mut HashMap<TradeId, FillNotice> {
        &mut self.notices
    }

    #[cfg(test)]
    pub(super) fn state(&self, client: ClientOrderId, trade: TradeId) -> Option<ApplicationState> {
        self.bound.get(&(client, trade)).map(BoundFill::state)
    }

    #[cfg(test)]
    pub(super) fn attempt_id(&self, client: ClientOrderId, trade: TradeId) -> Option<UUID4> {
        match self.bound.get(&(client, trade))?.delivery {
            Delivery::Pending(id, _) | Delivery::Declined(id) => Some(id),
            _ => None,
        }
    }

    #[cfg(test)]
    pub(super) fn proof_of(&self, client: ClientOrderId, trade: TradeId) -> Option<ProofSource> {
        match self.bound.get(&(client, trade))?.delivery {
            Delivery::Accepted(source) => Some(source),
            _ => None,
        }
    }

    /// Owner verification still owed for this key. A flag alone is not a rejection.
    #[cfg(test)]
    pub(super) fn verification_is_due(&self, client: ClientOrderId, trade: TradeId) -> bool {
        self.bound
            .get(&(client, trade))
            .is_some_and(|row| row.verification_due())
    }

    /// Rejection recorded for the current attempt while the Cache borrow was unavailable.
    #[cfg(test)]
    pub(super) fn deferred_rejection_of(
        &self,
        client: ClientOrderId,
        trade: TradeId,
    ) -> Option<UUID4> {
        self.bound
            .get(&(client, trade))
            .and_then(|row| match row.delivery {
                Delivery::Pending(id, ReceiptCheck::DeferredDecline) => Some(id),
                _ => None,
            })
    }

    /// Attempt whose Conflict ended negative authority. Absent when the attempt was not conflicted.
    #[cfg(test)]
    pub(super) fn conflicted_attempt_of(
        &self,
        client: ClientOrderId,
        trade: TradeId,
    ) -> Option<UUID4> {
        self.bound
            .get(&(client, trade))
            .and_then(|row| match row.delivery {
                Delivery::Pending(id, ReceiptCheck::Conflict) => Some(id),
                _ => None,
            })
    }

    /// Client orders the hydration loop visited, in visit order.
    #[cfg(test)]
    pub(super) fn hydrated_clients(&self) -> &[ClientOrderId] {
        &self.hydrated_orders
    }

    /// Inclusive lookback pinned on the bound row. Design:144.
    #[cfg(test)]
    pub(super) fn lookback_of(&self, client: ClientOrderId, trade: TradeId) -> Option<UnixNanos> {
        self.bound.get(&(client, trade)).map(|row| row.lookback)
    }

    /// Publication witness. Empty when the event had no commission to preserve.
    #[cfg(test)]
    #[allow(dead_code)]
    pub(super) fn applied_of(&self, client: ClientOrderId, trade: TradeId) -> Option<FillTerms> {
        self.bound.get(&(client, trade)).and_then(|row| row.applied)
    }

    /// Bound expectation only. Intake is a different fact and is not copied here.
    #[cfg(test)]
    #[allow(dead_code)]
    pub(super) fn bound_economics(
        &self,
        client: ClientOrderId,
        trade: TradeId,
    ) -> Option<FillTerms> {
        self.bound
            .get(&(client, trade))
            .and_then(|row| row.economics)
    }

    /// Accepted keys for one order. Final accounting is this set. Design:144.
    #[cfg(test)]
    pub(super) fn accepted_trades(&self, client: ClientOrderId) -> Vec<TradeId> {
        let mut trades: Vec<_> = self
            .bound
            .iter()
            .filter_map(|((id, trade), row)| {
                (*id == client && row.state() == ApplicationState::Accepted).then_some(*trade)
            })
            .collect();
        trades.sort();
        trades
    }

    /// Close-only. Construction wires the client's ready flag. A later call replaces it.
    pub(super) fn attach_ready(&mut self, ready: Arc<AtomicBool>) {
        self.ready_close = Some(ready);
    }

    fn revoke_ready(&self, application: bool) {
        if let Some(ready) = &self.ready_close {
            ready.store(false, Ordering::Release);
        }
        self.wake(application);
    }

    fn conflicting_binding(
        &self,
        client: Option<ClientOrderId>,
        trade: TradeId,
        venue: Option<VenueOrderId>,
        instrument: Option<InstrumentId>,
    ) -> Option<ClientOrderId> {
        self.by_trade.get(&trade)?.iter().copied().find(|&id| {
            let row = &self.bound[&(id, trade)];
            (row.economics.is_some()
                || row.applied.is_some()
                || row.partial_publication.is_some()
                || row.ws_intake.is_some())
                && (client.is_some_and(|client| client != id)
                    || !Self::binding_agrees(row, venue, instrument))
        })
    }

    fn conflicts_with_intake(
        &self,
        client: Option<ClientOrderId>,
        trade: TradeId,
        venue: Option<VenueOrderId>,
        instrument: Option<InstrumentId>,
    ) -> bool {
        self.rest.get(&trade).is_some_and(|row| {
            (row.client.is_some() || row.terms.is_some())
                && (client
                    .zip(row.client)
                    .is_some_and(|(actual, expected)| actual != expected)
                    || venue.is_some_and(|venue| {
                        !row.venue_order_id.is_empty() && row.venue_order_id != venue.as_str()
                    })
                    || instrument.is_some_and(|instrument| {
                        !row.ticker.is_empty() && row.ticker != instrument.symbol.as_str()
                    }))
        })
    }

    pub(super) fn owner_agrees(
        &self,
        client: Option<ClientOrderId>,
        trade: TradeId,
        terms: FillTerms,
    ) -> bool {
        let venue = Some(terms.venue_order_id);
        let instrument = Some(terms.instrument_id);
        self.conflicting_binding(client, trade, venue, instrument)
            .is_none()
            && !self.conflicts_with_intake(client, trade, venue, instrument)
    }

    pub(super) fn observe_owner_agreement(
        &mut self,
        client: Option<ClientOrderId>,
        trade: TradeId,
        venue: Option<VenueOrderId>,
        instrument: Option<InstrumentId>,
    ) -> bool {
        let objection_at = if let Some(original) =
            self.conflicting_binding(client, trade, venue, instrument)
        {
            &mut self
                .bound
                .get_mut(&(original, trade))
                .expect("conflicting binding")
                .objection_at
        } else if self.conflicts_with_intake(client, trade, venue, instrument) {
            &mut self
                .rest
                .get_mut(&trade)
                .expect("conflicting intake")
                .objection_at
        } else {
            return true;
        };
        let first_objection = *objection_at == 0;
        // A collector can discharge only observations included in its cutoff.
        *objection_at = self.occurrence.fetch_add(1, Ordering::AcqRel) + 1;
        if first_objection {
            self.revoke_ready(false);
        }
        false
    }

    pub(super) fn source_agrees(
        &self,
        client: ClientOrderId,
        trade: TradeId,
        source: impl Into<FillSource>,
    ) -> bool {
        match source.into() {
            FillSource::Rest(terms) => self.source_agrees_at_precision(client, trade, terms, false),
            FillSource::Receipt(receipt) => {
                let ws = self
                    .bound
                    .get(&(client, trade))
                    .is_some_and(|row| row.ws_offer == Some(receipt));
                self.source_agrees_at_precision(client, trade, receipt.terms, ws)
            }
        }
    }

    pub(super) fn source_agrees_at_precision(
        &self,
        client: ClientOrderId,
        trade: TradeId,
        terms: FillTerms,
        ws: bool,
    ) -> bool {
        if !self.owner_agrees(Some(client), trade, terms) {
            return false;
        }
        self.bound.get(&(client, trade)).map_or_else(
            || {
                self.rest
                    .get(&trade)
                    .filter(|intake| {
                        intake.matches(client, terms.venue_order_id, terms.instrument_id)
                    })
                    .and_then(|intake| intake.terms)
                    .is_none_or(|held| terms_agree(held, false, terms, ws))
            },
            |row| {
                row.established_conflict_at == 0
                    && !row.commission_unknown
                    && row.matches(terms, ws)
            },
        )
    }

    pub(super) fn observe_candidate(
        &mut self,
        client: ClientOrderId,
        trade: TradeId,
        terms: impl Into<FillTerms>,
    ) {
        let terms = terms.into();
        if let Some(row) = self.bound.get_mut(&(client, trade))
            && row.economics.is_none()
            && matches!(row.delivery, Delivery::Ready)
        {
            row.provisional_candidate = true;
        }
        self.integrate(client, trade, Incoming::Candidate(terms));
    }

    /// Records ownership and application from one scoped publication under the registry guard.
    pub(super) fn record_publication(&mut self, fill: &OrderFilled) -> bool {
        let (client, trade, ts) = (fill.client_order_id, fill.trade_id, fill.ts_event);
        let owned = !fill.strategy_id.is_external();
        let wake = self.bind_evidence(
            client,
            trade,
            ts,
            owned,
            Some(fill.venue_order_id),
            Some(fill.instrument_id),
        );
        let incoming = match FillTerms::from_event(fill) {
            Some(receipt) => Incoming::Published(receipt),
            None => Incoming::PublishedUnpriced(PartialFill::from_event(fill)),
        };
        self.integrate(client, trade, incoming);
        self.remember_receipt(fill);
        let close = self.record_positive(client, trade, ProofSource::Publication, ts, owned);
        if !close
            && let Some(application) = wake
            && !self.application_proved(client, trade)
        {
            self.revoke_ready(application);
            return true;
        }
        close
    }

    /// Merges evidence while preserving the first scoped economics.
    fn integrate(&mut self, client: ClientOrderId, trade: TradeId, incoming: Incoming) {
        let (venue, instrument) = match incoming {
            Incoming::Scoped(terms)
            | Incoming::Published(FillReceipt { terms, .. })
            | Incoming::Candidate(terms) => (terms.venue_order_id, terms.instrument_id),
            Incoming::PublishedUnpriced(terms) | Incoming::Cached { bare: terms, .. } => {
                (terms.venue_order_id, terms.instrument_id)
            }
        };
        if let Some(row) = self.bound.get_mut(&(client, trade)) {
            row.venue_order_id.get_or_insert(venue);
            row.instrument_id.get_or_insert(instrument);
        }
        self.adopt_matching_intake(trade);

        let at = self.occurrence.fetch_add(1, Ordering::AcqRel) + 1;
        let Some(row) = self.bound.get_mut(&(client, trade)) else {
            return;
        };
        let was_ready = row.canonical_evidence_complete();
        let previous_conflict = row.established_conflict_at;
        let previous_objection = row.objection_at;
        let was_unpriced = row.commission_unknown;

        match incoming {
            Incoming::Scoped(terms) => Self::merge_scoped(row, terms, at),
            Incoming::Candidate(terms) => {
                row.lookback = tighten_lookback(row.lookback, terms.ts_event);
                if row.established_conflict_at == 0
                    && !row.commission_unknown
                    && row.matches(terms, false)
                {
                    row.merge_rest(terms, at);
                } else if !row.matches(terms, false) || row.commission_unknown {
                    row.objection_at = at;
                }
            }
            Incoming::Published(FillReceipt { terms, event_id }) => {
                let ws = row.ws_receipt(terms, event_id);
                row.lookback = tighten_lookback(row.lookback, terms.ts_event);
                Self::compare_witness(row, terms, ws, at);
                if row.applied.is_none() {
                    row.applied = Some(terms);
                    row.applied_ws = ws;
                }
                row.commission_unknown = false;
            }
            Incoming::PublishedUnpriced(known) => {
                row.lookback = tighten_lookback(row.lookback, known.ts_event);
                if row
                    .partial_publication
                    .is_some_and(|previous| previous != known)
                    || row
                        .witnesses()
                        .into_iter()
                        .flatten()
                        .any(|held| !known.agrees(held.0, held.1))
                {
                    row.established_conflict_at = at;
                }
                row.partial_publication.get_or_insert(known);
                row.commission_unknown |= row.applied.is_none();
            }
            Incoming::Cached {
                terms,
                bare,
                event_id,
                hydrate,
            } => {
                let ws = terms.is_some_and(|terms| row.ws_receipt(terms, event_id));
                let agrees = terms.map_or_else(
                    || {
                        row.venue_order_id == Some(bare.venue_order_id)
                            && row.instrument_id == Some(bare.instrument_id)
                            && row.partial_publication.is_none_or(|held| held == bare)
                            && row
                                .witnesses()
                                .into_iter()
                                .flatten()
                                .all(|held| bare.agrees(held.0, held.1))
                    },
                    |terms| row.matches(terms, ws),
                );
                if !agrees {
                    if row.conflicting_cache_event != Some(event_id) {
                        row.established_conflict_at = at;
                        row.conflicting_cache_event = Some(event_id);
                    }
                } else if let Some(terms) = terms {
                    if row.established_conflict_at == 0 {
                        row.commission_unknown = false;
                        if row.applied.is_none() {
                            row.applied = Some(terms);
                            row.applied_ws = ws;
                        }
                        if hydrate && row.economics.is_none() {
                            row.economics = Some(terms);
                            row.economics_at = at;
                            row.economics_ws = ws;
                        }
                    }
                } else {
                    row.partial_publication.get_or_insert(bare);
                    row.commission_unknown |= row.applied.is_none() && row.economics.is_none();
                }
            }
        }

        if row.owned
            && (row.objection_at != previous_objection
                || row.established_conflict_at != previous_conflict
                || row.commission_unknown && !was_unpriced
                || was_ready && !row.canonical_evidence_complete())
        {
            // A conflicting retained receipt needs venue work, including when
            // it was found while verifying a decline. No application arrived.
            self.revoke_ready(!matches!(incoming, Incoming::Cached { .. }));
        }
    }

    fn compare_witness(row: &mut BoundFill, terms: FillTerms, ws: bool, at: u64) {
        if !row.matches(terms, ws) {
            row.established_conflict_at = row.established_conflict_at.max(at);
        }
    }

    fn merge_scoped(row: &mut BoundFill, terms: FillTerms, at: u64) {
        row.lookback = tighten_lookback(row.lookback, terms.ts_event);
        // Intake may predate the bound expectation. Its occurrence survives adoption.
        let earlier = row.economics.is_some() && at < row.economics_at;
        if !row.application_matches(terms, false)
            || row.ws_offer.is_some() && !row.matches(terms, false)
        {
            if !earlier || row.ws_offer.is_some() {
                row.objection_at = row.objection_at.max(at);
                return;
            }
            row.established_conflict_at = row.established_conflict_at.max(row.economics_at);
        } else if row.established_conflict_at == 0
            && (earlier || row.economics.is_none() || row.expectation_matches(terms, false))
        {
            row.commission_unknown = false;
        }
        row.merge_rest(terms, at);
    }

    pub(super) fn application_proved(&self, client: ClientOrderId, trade: TradeId) -> bool {
        self.bound
            .get(&(client, trade))
            .is_some_and(BoundFill::canonical_evidence_complete)
    }

    pub(super) fn source_current(
        &self,
        client: ClientOrderId,
        trade: TradeId,
        terms: FillTerms,
        cutoff: u64,
    ) -> bool {
        self.source_current_at_precision(client, trade, terms, false, cutoff)
    }

    pub(super) fn retained_ws_terms(
        &self,
        client: ClientOrderId,
        trade: TradeId,
        terms: FillTerms,
    ) -> bool {
        self.bound
            .get(&(client, trade))
            .is_some_and(|row| row.economics_ws && row.economics == Some(terms))
    }

    pub(super) fn source_current_at_precision(
        &self,
        client: ClientOrderId,
        trade: TradeId,
        terms: FillTerms,
        ws: bool,
        cutoff: u64,
    ) -> bool {
        self.bound.get(&(client, trade)).is_some_and(|row| {
            self.owner_agrees(Some(client), trade, terms)
                && !row.receipt_unresolved()
                && row.expectation_matches(terms, ws)
                && row.matches(terms, ws)
                && row.objection_at <= cutoff
        })
    }

    pub(super) fn receipt_agrees(
        &self,
        client: ClientOrderId,
        trade: TradeId,
        receipt: FillReceipt,
        terms: FillTerms,
        ws: bool,
    ) -> bool {
        let receipt_ws = self
            .bound
            .get(&(client, trade))
            .is_some_and(|row| row.ws_receipt(receipt.terms, receipt.event_id));
        terms_agree(receipt.terms, receipt_ws, terms, ws)
            && self
                .bound
                .get(&(client, trade))
                .and_then(|row| row.ws_offer.and(row.rest_instant))
                .is_none_or(|exact| {
                    times_agree(exact, false, terms.ts_event, ws)
                        && times_agree(exact, false, receipt.terms.ts_event, receipt_ws)
                })
    }

    pub(super) fn event_is_ws(&self, fill: &OrderFilled, terms: FillTerms) -> bool {
        self.bound
            .get(&(fill.client_order_id, fill.trade_id))
            .is_some_and(|row| row.ws_receipt(terms, fill.event_id))
    }

    pub(super) fn observe_ws_rest(
        &mut self,
        client: ClientOrderId,
        trade: TradeId,
        terms: FillTerms,
    ) {
        if self
            .bound
            .get(&(client, trade))
            .is_some_and(|row| row.ws_offer.is_some())
            && self.observe_owner_agreement(
                Some(client),
                trade,
                Some(terms.venue_order_id),
                Some(terms.instrument_id),
            )
        {
            self.integrate(client, trade, Incoming::Scoped(terms));
        }
    }

    pub(super) fn delivery_covers(
        &self,
        client: ClientOrderId,
        trade: TradeId,
        terms: FillTerms,
        cutoff: u64,
    ) -> bool {
        self.delivery_covers_at_precision(client, trade, terms, false, cutoff)
    }

    pub(super) fn delivery_covers_at_precision(
        &self,
        client: ClientOrderId,
        trade: TradeId,
        terms: FillTerms,
        ws: bool,
        cutoff: u64,
    ) -> bool {
        self.bound.get(&(client, trade)).is_some_and(|row| {
            matches!(row.delivery, Delivery::Pending(..) | Delivery::Accepted(_))
        }) && self.source_current_at_precision(client, trade, terms, ws, cutoff)
    }

    fn has_bound_debt(row: &BoundFill) -> bool {
        row.owned && (!row.canonical_evidence_complete() || row.receipt_needs_source())
    }

    /// Returns the first expectation for a bound key.
    pub(super) fn expectation(&self, client: ClientOrderId, trade: TradeId) -> Option<FillTerms> {
        self.bound
            .get(&(client, trade))
            .and_then(|row| row.economics)
    }

    /// Latest observation number issued. A pass snapshots this before it reads.
    pub(super) fn occurrence(&self) -> u64 {
        self.occurrence.load(Ordering::Acquire)
    }

    /// The caller holds the finish guard and has checked current order and position evidence.
    pub(super) fn resolves_disagreement(
        &self,
        client: ClientOrderId,
        trade: TradeId,
        terms: FillTerms,
        cutoff: u64,
        reported: Option<Decimal>,
        exposure: Decimal,
    ) -> bool {
        reported == Some(exposure)
            && self.bound.get(&(client, trade)).is_some_and(|row| {
                row.owned && (row.objection_at > 0 || row.receipt_needs_source())
                    && matches!(row.delivery, Delivery::Accepted(_))
            })
            && self.source_current(client, trade, terms, cutoff)
    }

    pub(super) fn resolve_disagreement(&mut self, client: ClientOrderId, trade: TradeId) {
        let row = self.bound.get_mut(&(client, trade)).expect("resolved fill");
        row.objection_at = 0;
        if let Some(receipt) = &mut row.receipt {
            receipt.followed_decline = false;
        }
    }

    /// Classifies every live obligation for the worker's current decision.
    pub(super) fn recovery_debt(&self) -> (bool, bool) {
        let mut needs_venue = !self.rest.is_empty() || self.has_uncovered_notice();
        let mut waiting = false;
        for row in self.bound.values().filter(|row| Self::has_bound_debt(row)) {
            needs_venue |= row.state() != ApplicationState::Pending || row.verification_due();
            waiting |= row.state() != ApplicationState::Accepted;
        }
        (needs_venue, waiting)
    }

    /// The collection freezes retry predecessors before it reads.
    pub(super) fn retry_predecessor_ids(&self) -> HashSet<(ClientOrderId, TradeId, UUID4)> {
        self.bound
            .iter()
            .filter_map(|(&(client, trade), row)| {
                if let Delivery::Declined(attempt) = row.delivery
                    && !row.receipt_unresolved()
                {
                    Some((client, trade, attempt))
                } else {
                    None
                }
            })
            .collect()
    }

    /// Scoped child debt that still requires canonical application or venue evidence.
    pub(super) fn open_child_fills(
        &self,
        child: ClientOrderId,
        venue: VenueOrderId,
        instrument: InstrumentId,
    ) -> impl Iterator<Item = TradeId> + '_ {
        let bound = self.bound.iter().filter_map(move |(key, row)| {
            (key.0 == child && Self::has_bound_debt(row)).then_some(key.1)
        });
        let intake = self.rest.iter().filter_map(move |(&trade, intake)| {
            (intake.client == Some(child) || intake.matches(child, venue, instrument))
                .then_some(trade)
        });
        bound.chain(intake)
    }

    pub(super) fn has_identity_conflict(&self) -> bool {
        self.identity_conflict
    }

    pub(super) fn has_uncovered_notice(&self) -> bool {
        !self.notices.is_empty()
    }

    /// Unresolved fill instruments. Settlement reads this instead of `SettlementBarrier.reports`.
    ///
    /// Design:592, root 3.
    pub(super) fn open_fill_instruments(&self) -> HashSet<InstrumentId> {
        let mut ids = HashSet::new();
        for notice in self.notices.values() {
            if let Some(id) = notice.instrument {
                ids.insert(id);
            }
        }
        for row in self.rest.values() {
            if let Ok(id) = crate::common::parse::parse_instrument_id(&row.ticker) {
                ids.insert(id);
            }
        }
        for row in self.bound.values() {
            if Self::has_bound_debt(row) || matches!(row.delivery, Delivery::Pending(..)) {
                ids.extend(row.instrument_id);
                ids.extend(
                    row.witnesses()
                        .into_iter()
                        .flatten()
                        .map(|(terms, _)| terms.instrument_id),
                );
                ids.extend(row.partial_publication.map(|terms| terms.instrument_id));
            }
        }
        ids
    }

    fn adopt_matching_intake(&mut self, trade: TradeId) {
        if let Some(key) = self
            .rest
            .get(&trade)
            .and_then(|intake| self.unique_binding(trade, intake))
        {
            self.adopt_intake(key);
        }
    }

    fn remove_intake(&mut self, trade: TradeId) -> Option<RestIntake> {
        let intake = self.rest.remove(&trade)?;
        if let Some(trades) = self.rest_by_venue.get_mut(&intake.venue_order_id) {
            trades.remove(&trade);
            if trades.is_empty() {
                self.rest_by_venue.remove(&intake.venue_order_id);
            }
        }
        Some(intake)
    }

    /// Moves the first observation, search floor and disagreement onto the validated binding.
    fn adopt_intake(&mut self, key: (ClientOrderId, TradeId)) {
        let intake = self.remove_intake(key.1).expect("matching intake");
        let row = self.bound.get_mut(&key).expect("unique fill binding");
        let was_ready = row.canonical_evidence_complete();
        let previous_objection = row.objection_at;
        let previous_conflict = row.established_conflict_at;
        let promoted = !row.owned && intake.client.is_some();
        row.owned |= promoted;
        row.lookback = tighten_lookback(row.lookback, intake.ts_event);
        if let Some(terms) = intake.terms {
            Self::merge_scoped(row, terms, intake.observed_at);
        }
        row.objection_at = row.objection_at.max(intake.objection_at);
        let wake = Self::promotion_wake(row, promoted);
        let became_ready = row.owned && !was_ready && row.canonical_evidence_complete();
        if row.owned
            && (row.objection_at != previous_objection
                || row.established_conflict_at != previous_conflict)
        {
            self.revoke_ready(true);
        }
        if became_ready {
            self.wake(true);
        }
        if let Some(application) = wake {
            self.revoke_ready(application);
        }
    }

    fn unique_binding(
        &self,
        trade: TradeId,
        intake: &RestIntake,
    ) -> Option<(ClientOrderId, TradeId)> {
        let mut matches = self.by_trade.get(&trade)?.iter().filter_map(|&client| {
            let row = &self.bound[&(client, trade)];
            intake
                .matches(client, row.venue_order_id?, row.instrument_id?)
                .then_some((client, trade))
        });
        let key = matches.next()?;
        matches.next().is_none().then_some(key)
    }

    /// Earliest unresolved fill time. Design:68.
    pub(super) fn obligation_floor(&self) -> Option<UnixNanos> {
        let notice = self.earliest_notice();
        let rest = self.rest.values().map(|row| row.ts_event).min();
        let bound = self
            .bound
            .values()
            .filter(|row| Self::has_bound_debt(row))
            .map(|row| row.lookback)
            .min();
        [notice, rest, bound].into_iter().flatten().min()
    }

    /// Earliest retained notice time. A later position timestamp must not raise it. Design:68.
    pub(super) fn earliest_notice(&self) -> Option<UnixNanos> {
        self.notices.values().map(|notice| notice.ts_event).min()
    }

    pub(super) fn is_accepted(&self, client: ClientOrderId, trade: TradeId) -> bool {
        self.bound
            .get(&(client, trade))
            .is_some_and(|row| row.state() == ApplicationState::Accepted)
    }

    /// A decline or an unverified receipt needs a fresh venue read.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(super) fn has_retry_obligation(&self) -> bool {
        self.bound.values().any(|row| {
            row.owned && (row.state() == ApplicationState::Declined || row.verification_due())
        })
    }

    /// Owned fills that still block `can_complete`. External report rows do not.
    #[cfg(test)]
    pub(super) fn has_unresolved_owned(&self) -> bool {
        self.bound.values().any(Self::has_bound_debt)
    }

    /// Bind venue evidence or a scoped application witness as `Noticed`.
    ///
    /// An existing `Accepted` row keeps that discriminant. A positive that already won the key
    /// is not demoted. An external projection cannot erase established ownership.
    pub(super) fn observe_bound(
        &mut self,
        client: ClientOrderId,
        trade: TradeId,
        lookback: UnixNanos,
        owned: bool,
        venue_order_id: Option<VenueOrderId>,
        instrument_id: Option<InstrumentId>,
    ) {
        if let Some(application) = self.bind_evidence(
            client,
            trade,
            lookback,
            owned,
            venue_order_id,
            instrument_id,
        ) {
            self.revoke_ready(application);
        }
    }

    fn index_binding(&mut self, client: ClientOrderId, trade: TradeId) {
        if self.by_client.entry(client).or_default().insert(trade) {
            self.by_trade.entry(trade).or_default().insert(client);
        }
    }

    fn bind_evidence(
        &mut self,
        client: ClientOrderId,
        trade: TradeId,
        lookback: UnixNanos,
        owned: bool,
        venue_order_id: Option<VenueOrderId>,
        instrument_id: Option<InstrumentId>,
    ) -> Option<bool> {
        self.index_binding(client, trade);
        let row = self.bound.entry((client, trade)).or_insert_with(|| {
            // First ownership exposes debt immediately. The current pass can still
            // deliver the fill before any Application or Refresh is due.
            if owned && let Some(ready) = &self.ready_close {
                ready.store(false, Ordering::Release);
            }
            BoundFill::noticed(lookback, owned)
        });
        row.lookback = tighten_lookback(row.lookback, lookback);
        let promoted =
            owned && !row.owned && Self::binding_agrees(row, venue_order_id, instrument_id);
        row.owned |= promoted;
        row.venue_order_id = row.venue_order_id.or(venue_order_id);
        row.instrument_id = row.instrument_id.or(instrument_id);
        let wake = Self::promotion_wake(row, promoted);
        self.adopt_matching_intake(trade);
        wake
    }

    fn promotion_wake(row: &BoundFill, promoted: bool) -> Option<bool> {
        (promoted && Self::has_bound_debt(row)).then(|| {
            row.state() != ApplicationState::Declined
                && !row.verification_due()
                && (row.state() != ApplicationState::Accepted || row.economics.is_some())
        })
    }

    /// Record a validated REST or report row before the next await can drop it. Design:33, root 3.
    ///
    /// `fill_id` must equal `trade_id`. A disagreement is a conflict, never a guess.
    pub(super) fn retain_rest(
        &mut self,
        fill_id: &str,
        trade_id: &str,
        ticker: &str,
        venue_order_id: &str,
        ts_event: UnixNanos,
        terms: Option<FillTerms>,
    ) {
        if fill_id.is_empty() || fill_id != trade_id {
            self.identity_conflict = true;
            return;
        }
        let Ok(trade) = TradeId::new_checked(trade_id) else {
            self.identity_conflict = true;
            return;
        };
        if !self.conflicts_with_notice(trade, ticker, venue_order_id) {
            self.retain_intake(trade, None, ticker, venue_order_id, ts_event, terms);
        }
    }

    pub(super) fn retain_recovery_fill(
        &mut self,
        trade: TradeId,
        ticker: &str,
        venue: &str,
        ts: UnixNanos,
        quantity: Decimal,
    ) {
        if self.recovery_delivery_conflicts(trade, ticker, venue) {
            return;
        }
        self.retain_intake(trade, None, ticker, venue, ts, None);
        if let Some(row) = self.rest.get_mut(&trade)
            && row.venue_order_id == venue
            && row.ticker == ticker
            && row.client.is_none()
            && row.terms.is_none()
            && row.objection_at == 0
        {
            row.provisional_count.get_or_insert(quantity);
        }
    }

    /// Recovers ownership from existing evidence when the Cache order was purged.
    pub(super) fn owned_report_client(
        &self,
        client: Option<ClientOrderId>,
        trade: TradeId,
        terms: FillTerms,
    ) -> Option<ClientOrderId> {
        let intake_owner = self.rest.get(&trade).and_then(|intake| {
            intake.client.filter(|&owner| {
                client.is_none_or(|id| id == owner)
                    && intake.matches(owner, terms.venue_order_id, terms.instrument_id)
            })
        });
        let bound_owner = |id| {
            self.bound.get(&(id, trade)).is_some_and(|row| {
                row.owned
                    && row.venue_order_id == Some(terms.venue_order_id)
                    && row.instrument_id == Some(terms.instrument_id)
            })
        };
        if let Some(id) = client {
            return (intake_owner.is_some() || bound_owner(id)).then_some(id);
        }
        let bound_owners = self.by_trade.get(&trade).into_iter().flatten().copied();
        let mut owners = intake_owner
            .into_iter()
            .chain(bound_owners.filter(|&id| bound_owner(id)));
        let owner = owners.next()?;
        owners.all(|id| id == owner).then_some(owner)
    }

    /// Records the full report at conversion, with its validated ownership.
    pub(super) fn observe_report(
        &mut self,
        client: ClientOrderId,
        trade: TradeId,
        terms: FillTerms,
    ) {
        let before = self.objection_for(client, trade);
        if let Some(row) = self.bound.get_mut(&(client, trade)) {
            row.provisional_candidate = false;
        }
        if self.bound.get(&(client, trade)).is_some_and(|row| {
            Self::binding_agrees(row, Some(terms.venue_order_id), Some(terms.instrument_id))
        }) {
            self.observe_bound(
                client,
                trade,
                terms.ts_event,
                true,
                Some(terms.venue_order_id),
                Some(terms.instrument_id),
            );
            self.integrate(client, trade, Incoming::Scoped(terms));
        } else {
            self.retain_intake(
                trade,
                Some(client),
                terms.instrument_id.symbol.as_str(),
                terms.venue_order_id.as_str(),
                terms.ts_event,
                Some(terms),
            );
        }
        if self.objection_for(client, trade) > before {
            self.wake(false);
        }
    }

    fn objection_for(&self, client: ClientOrderId, trade: TradeId) -> u64 {
        self.bound.get(&(client, trade)).map_or_else(
            || {
                self.rest
                    .get(&trade)
                    .map_or(0, |intake| intake.objection_at)
            },
            |row| row.objection_at.max(row.established_conflict_at),
        )
    }

    fn retain_intake(
        &mut self,
        trade: TradeId,
        client: Option<ClientOrderId>,
        ticker: &str,
        venue_order_id: &str,
        ts_event: UnixNanos,
        terms: Option<FillTerms>,
    ) {
        if !self.observe_owner_agreement(
            client,
            trade,
            VenueOrderId::new_checked(venue_order_id).ok(),
            crate::common::parse::parse_instrument_id(ticker).ok(),
        ) {
            return;
        }
        let intake = self.rest.entry(trade).or_insert_with(|| RestIntake {
            ticker: ticker.to_owned(),
            venue_order_id: venue_order_id.to_owned(),
            ts_event,
            terms: None,
            observed_at: 0,
            client: None,
            objection_at: 0,
            provisional_count: None,
        });
        intake.ts_event = intake.ts_event.min(ts_event);
        if (!intake.venue_order_id.is_empty() && intake.venue_order_id != venue_order_id)
            || (!intake.ticker.is_empty() && intake.ticker != ticker)
            || intake
                .client
                .zip(client)
                .is_some_and(|(held, supplied)| held != supplied)
        {
            self.identity_conflict = true;
            return;
        }
        if intake.venue_order_id.is_empty() {
            intake.venue_order_id = venue_order_id.to_owned();
        }
        if intake.ticker.is_empty() {
            intake.ticker = ticker.to_owned();
        }
        self.rest_by_venue
            .entry(intake.venue_order_id.clone())
            .or_default()
            .insert(trade);
        let promoted = intake.client.is_none() && client.is_some();
        intake.client = intake.client.or(client);
        let previous_objection = intake.objection_at;
        if let Some(terms) = terms {
            let at = self.occurrence.fetch_add(1, Ordering::AcqRel) + 1;
            compare_terms(
                &mut intake.terms,
                &mut intake.observed_at,
                &mut intake.objection_at,
                terms,
                at,
            );
        }
        let objected = intake.objection_at != previous_objection;
        let bound = self.unique_binding(trade, &self.rest[&trade]);
        if let Some(key) = bound
            .filter(|key| terms.is_some() || self.bound[key].state() == ApplicationState::Accepted)
        {
            self.adopt_intake(key);
        } else if objected {
            self.revoke_ready(true);
        } else if promoted {
            self.revoke_ready(false);
        }
    }

    pub(super) fn rest_rows(&self) -> &HashMap<TradeId, RestIntake> {
        &self.rest
    }

    fn next_notice_version(&mut self) -> u64 {
        self.notice_version = self.notice_version.saturating_add(1).max(1);
        self.notice_version
    }

    /// A replay leaves the original queued obligation and its proof intact.
    #[cfg(test)]
    pub(super) fn record_ws_notice(
        &mut self,
        trade: TradeId,
        notice: FillNotice,
    ) -> anyhow::Result<Option<u64>> {
        self.record_ws_fill(trade, notice, None)
    }

    pub(super) fn record_ws_fill(
        &mut self,
        trade: TradeId,
        mut notice: FillNotice,
        evidence: Option<(ClientOrderId, WsFill)>,
    ) -> anyhow::Result<Option<u64>> {
        let conflicts = |order, instrument| {
            notice.order.zip(order).is_some_and(|(a, b)| a != b)
                || notice
                    .instrument
                    .zip(instrument)
                    .is_some_and(|(a, b)| a != b)
        };
        let mut provisional = None;
        if !notice.malformed_order
            && let Some(expected) = notice.order
            && notice.instrument.is_some()
            && self.notices.get(&trade).is_none_or(|held| {
                held.conflicting_order.is_none() && !conflicts(held.order, held.instrument)
            })
        {
            let candidate = self.by_trade.get(&trade).and_then(|clients| {
                let mut clients = clients.iter();
                let client = *clients.next()?;
                clients.next().is_none().then_some(client)
            });
            if let Some(client) = candidate {
                let key = (client, trade);
                let row = &self.bound[&key];
                if row.provisional_candidate
                    && matches!(row.delivery, Delivery::Ready)
                    && !row.verification_due()
                    && row.retired_ws_version.is_none()
                    && row.instrument_id == notice.instrument
                    && let Some(terms) = row.economics
                    && terms.venue_order_id != expected
                {
                    provisional = Some((
                        terms.venue_order_id,
                        terms.quantity.as_decimal(),
                        row.lookback,
                    ));
                    self.bound.remove(&key);
                    self.by_trade.remove(&trade);
                    if let Some(trades) = self.by_client.get_mut(&client) {
                        trades.remove(&trade);
                        if trades.is_empty() {
                            self.by_client.remove(&client);
                        }
                    }
                }
            }
        }
        let evidence = evidence.filter(|(client, fill)| {
            self.observe_owner_agreement(
                Some(*client),
                trade,
                Some(fill.terms.venue_order_id),
                Some(fill.terms.instrument_id),
            )
        });
        let existing = self.notices.get_mut(&trade);
        let original_order = existing.as_ref().and_then(|row| row.order);
        let bound = self.bound.iter_mut().find_map(|((_, id), row)| {
            let live = row.owned
                && notice.instrument.is_some()
                && notice.instrument == row.instrument_id
                && row.venue_order_id.is_some()
                && original_order.is_none_or(|order| row.venue_order_id == Some(order));
            (*id == trade && (row.retired_ws_version.is_some() || live)).then_some(row)
        });
        let retired = bound
            .as_ref()
            .is_some_and(|row| row.retired_ws_version.is_some());
        anyhow::ensure!(
            notice.instrument.is_some() || (existing.is_none() && !retired),
            "private fill notification lacks market identity"
        );
        if existing
            .as_ref()
            .is_some_and(|row| conflicts(row.order, row.instrument))
            || bound
                .as_ref()
                .is_some_and(|row| conflicts(row.venue_order_id, row.instrument_id))
        {
            self.identity_conflict = true;
            if let Some(row) = bound {
                row.established_conflict_at = self.occurrence.fetch_add(1, Ordering::AcqRel) + 1;
            } else if let Some(row) = existing
                && row.instrument.is_some()
                && let Some(order) = notice.order
                && row.order.is_some_and(|original| original != order)
            {
                row.conflicting_order.get_or_insert(order);
            }
            anyhow::bail!("private fill notification identities disagree");
        }

        let mut upgraded = false;
        let mut objection = false;
        if let Some((_, incoming)) = evidence {
            upgraded = bound
                .as_deref()
                .is_none_or(|row| row.ws_intake.is_none() && row.ws_offer.is_none());
            if let Some(row) = bound.as_deref() {
                objection = !row.matches(incoming.terms, true)
                    || row
                        .ws_intake
                        .is_some_and(|(_, held)| held.terms != incoming.terms);
            }
        }
        if objection && let Some(row) = bound {
            row.objection_at = self.occurrence.fetch_add(1, Ordering::AcqRel) + 1;
        }
        if let Some(existing) = existing {
            let strengthened = upgraded
                || (existing.order.is_none() && notice.order.is_some())
                || (existing.instrument.is_none() && notice.instrument.is_some())
                || (existing.malformed_order && !notice.malformed_order);
            if !objection && !strengthened && (!notice.malformed_order || existing.malformed_order)
            {
                return Ok(None);
            }
            if notice.malformed_order {
                notice.malformed_order = existing.malformed_order;
            }
            notice.order = existing.order.or(notice.order);
            if (existing.instrument.is_some() || notice.instrument.is_none())
                && !existing.ticker.is_empty()
            {
                notice.ticker.clone_from(&existing.ticker);
            }
            notice.instrument = existing.instrument.or(notice.instrument);
            if existing.ts_event != UnixNanos::default()
                && (notice.ts_event == UnixNanos::default() || existing.ts_event < notice.ts_event)
            {
                notice.ts_event = existing.ts_event;
            }
            notice.contributed = existing.contributed;
            notice.conflicting_order = existing.conflicting_order;
            notice.disputed_order = existing.disputed_order;
        } else if retired && !objection && !notice.malformed_order {
            return Ok(None);
        }

        let version = self.next_notice_version();
        notice.version = version;
        self.notices.insert(trade, notice);
        if self.rest.get(&trade).is_some_and(|row| {
            row.client.is_none()
                && row.terms.is_none()
                && row.objection_at == 0
                && self
                    .expected_notice_order(trade, &row.ticker)
                    .is_some_and(|order| order.as_str() != row.venue_order_id)
        }) {
            let intake = self.remove_intake(trade).expect("provisional intake");
            let notice = self.notices.get_mut(&trade).expect("recorded notice");
            notice.ts_event = tighten_lookback(notice.ts_event, intake.ts_event);
            if let (Some(quantity), Ok(venue)) = (
                intake.provisional_count,
                VenueOrderId::new_checked(&intake.venue_order_id),
            ) {
                notice.disputed_order.get_or_insert((venue, quantity));
            }
        }
        if let Some((venue, quantity, time)) = provisional {
            let notice = self.notices.get_mut(&trade).expect("recorded notice");
            notice.ts_event = tighten_lookback(notice.ts_event, time);
            notice.disputed_order.get_or_insert((venue, quantity));
        }
        if let Some((client, fill)) = evidence {
            self.observe_bound(
                client,
                trade,
                self.notices[&trade].ts_event,
                true,
                Some(fill.terms.venue_order_id),
                Some(fill.terms.instrument_id),
            );
            let row = self
                .bound
                .get_mut(&(client, trade))
                .expect("bound fill notice");
            row.ws_intake.get_or_insert((version, fill));
        }
        Ok(Some(version))
    }

    pub(super) fn ws_intake(&self, trade: TradeId, version: u64) -> Option<WsFill> {
        self.by_trade.get(&trade)?.iter().find_map(|&client| {
            let row = &self.bound[&(client, trade)];
            let (recorded, fill) = row.ws_intake?;
            (recorded == version && row.objection_at == 0).then_some(fill)
        })
    }

    pub(super) fn discard_ws_intake(
        &mut self,
        client: ClientOrderId,
        trade: TradeId,
        version: u64,
    ) {
        if let Some(row) = self.bound.get_mut(&(client, trade))
            && row
                .ws_intake
                .is_some_and(|(recorded, _)| recorded == version)
        {
            row.ws_intake = None;
        }
    }

    pub(super) fn canonical_trade_id(&self, client: ClientOrderId, trade: TradeId) -> bool {
        self.bound
            .get(&(client, trade))
            .is_some_and(|row| row.ws_offer.is_some() || row.rest_instant.is_some())
    }

    pub(super) fn offer_ws(
        &mut self,
        client: ClientOrderId,
        trade: TradeId,
        receipt: FillReceipt,
        send: impl FnOnce() -> anyhow::Result<()>,
    ) -> anyhow::Result<bool> {
        let terms = receipt.terms;
        if !self.owner_agrees(Some(client), trade, terms)
            || !self
                .bound
                .get(&(client, trade))
                .is_some_and(|row| row.objection_at == 0 && row.matches(terms, true))
        {
            return Ok(false);
        }
        if !self.offer(client, trade, receipt.event_id, None, send)? {
            return Ok(false);
        }
        let at = self.occurrence.fetch_add(1, Ordering::AcqRel) + 1;
        let row = self.bound.get_mut(&(client, trade)).expect("offered fill");
        row.ws_offer = Some(receipt);
        row.ws_intake = None;
        if row.economics.is_none() {
            row.economics = Some(terms);
            row.economics_at = at;
            row.economics_ws = true;
        }
        Ok(true)
    }

    pub(super) fn declined_attempt(&self, client: ClientOrderId, trade: TradeId) -> Option<UUID4> {
        match self.bound.get(&(client, trade))?.delivery {
            Delivery::Declined(id) => Some(id),
            _ => None,
        }
    }

    /// Offer and publish the outstanding UUID under the same registry guard.
    ///
    /// The offer is a nonblocking channel operation. A failed offer leaves the
    /// predecessor intact and no owner callback runs under this guard.
    pub(super) fn offer(
        &mut self,
        client: ClientOrderId,
        trade: TradeId,
        event: UUID4,
        retry: Option<UUID4>,
        send: impl FnOnce() -> anyhow::Result<()>,
    ) -> anyhow::Result<bool> {
        let Some(row) = self.bound.get_mut(&(client, trade)) else {
            return Ok(false);
        };
        if row.receipt_unresolved()
            || match row.delivery {
                Delivery::Ready => retry.is_some(),
                Delivery::Declined(id) => retry != Some(id),
                Delivery::Pending(..) | Delivery::Accepted(_) => true,
            }
        {
            return Ok(false);
        }
        send()?;
        row.delivery = Delivery::Pending(event, ReceiptCheck::Awaiting);
        Ok(true)
    }

    /// Owner thread: record a scoped positive. Duplicate positives leave `Accepted` in place.
    ///
    /// Scoped publication and Cache observations merge attribution before recording application.
    pub(super) fn record_positive(
        &mut self,
        client: ClientOrderId,
        trade: TradeId,
        source: ProofSource,
        lookback: UnixNanos,
        owned_if_new: bool,
    ) -> bool {
        self.index_binding(client, trade);
        self.adopt_matching_intake(trade);
        let (already, owned, blocked) = {
            let row = self
                .bound
                .entry((client, trade))
                .or_insert_with(|| BoundFill::noticed(lookback, owned_if_new));
            let already = matches!(row.delivery, Delivery::Accepted(_));
            if !already || source == ProofSource::CacheReceipt {
                row.delivery = Delivery::Accepted(source);
            }
            row.lookback = tighten_lookback(row.lookback, lookback);
            (already, row.owned, Self::has_bound_debt(row))
        };
        if !already && blocked {
            self.revoke_ready(true);
        }
        if already || !owned {
            return false;
        }
        self.wake(true);
        blocked
    }

    /// Owner thread: a decline for the outstanding attempt. An exact Cache receipt wins.
    ///
    /// Returns whether admission must close.
    pub(super) fn record_decline(
        &mut self,
        client: ClientOrderId,
        trade: TradeId,
        event_id: UUID4,
        lookup: CacheLookup,
        lookback: UnixNanos,
        venue_order_id: Option<VenueOrderId>,
        instrument_id: Option<InstrumentId>,
    ) -> bool {
        if lookup == CacheLookup::Exact {
            return self.record_positive(client, trade, ProofSource::CacheReceipt, lookback, false);
        }

        let Some(row) = self.bound.get_mut(&(client, trade)) else {
            return false;
        };
        let Delivery::Pending(attempt, check) = row.delivery else {
            return false;
        };
        if attempt != event_id || !Self::binding_agrees(row, venue_order_id, instrument_id) {
            return false;
        }
        if check == ReceiptCheck::Conflict {
            return true;
        }
        match lookup {
            CacheLookup::Missing => return self.decline_verified(client, trade, event_id),
            CacheLookup::Conflict => {
                row.delivery = Delivery::Pending(attempt, ReceiptCheck::Conflict);
                if row.established_conflict_at == 0 {
                    row.established_conflict_at =
                        self.occurrence.fetch_add(1, Ordering::AcqRel) + 1;
                }
            }
            CacheLookup::Unavailable => {
                row.delivery = Delivery::Pending(attempt, ReceiptCheck::DeferredDecline);
            }
            CacheLookup::Exact => unreachable!(),
        }
        self.revoke_ready(false);
        true
    }

    /// Venue and instrument already stored on the row must match the declined fill.
    ///
    /// An unbound field is not a contradiction. A named disagreement is not this order.
    fn binding_agrees(
        row: &BoundFill,
        venue_order_id: Option<VenueOrderId>,
        instrument_id: Option<InstrumentId>,
    ) -> bool {
        venue_order_id.is_none_or(|venue| row.venue_order_id.is_none_or(|bound| bound == venue))
            && instrument_id
                .is_none_or(|instrument| row.instrument_id.is_none_or(|bound| bound == instrument))
    }

    /// Shared transition for a verified missing receipt, immediate or deferred.
    ///
    /// Records the first owned hard trade fault in this same operation. A later
    /// verified decline cannot replace A, T, E, or the cause.
    fn decline_verified(&mut self, client: ClientOrderId, trade: TradeId, event_id: UUID4) -> bool {
        let owned = {
            let Some(row) = self.bound.get_mut(&(client, trade)) else {
                return false;
            };
            row.delivery = Delivery::Declined(event_id);
            row.owned
        };
        if owned && self.hard_fault.is_none() {
            self.hard_fault = Some(HardTradeFault {
                client,
                trade,
                event: event_id,
                cause: HARD_TRADE_FAULT_CAUSE,
            });
            log::warn!(
                "Kalshi hard trade fault client={client} trade={trade} event={event_id}: {HARD_TRADE_FAULT_CAUSE}"
            );
        }
        self.revoke_ready(false);
        true
    }

    /// Private read of the first hard trade fault. `None` is not a cleared fault.
    pub(super) fn hard_trade_fault(&self) -> Option<HardTradeFault> {
        self.hard_fault
    }

    fn observe_receipt(
        &mut self,
        order: &OrderAny,
        fill: &OrderFilled,
        account: AccountId,
        hydrate: bool,
    ) {
        let lookup = self.cache_receipt(order, fill, account, hydrate);
        let (client, trade) = (order.client_order_id(), fill.trade_id);
        if lookup == CacheLookup::Exact {
            self.remember_receipt(fill);
            self.record_positive(
                client,
                trade,
                ProofSource::CacheReceipt,
                fill.ts_event,
                false,
            );
        } else if let Some(row) = self.bound.get_mut(&(client, trade))
            && let Delivery::Pending(id, _) = row.delivery
        {
            row.delivery = Delivery::Pending(id, ReceiptCheck::Conflict);
        }
    }

    fn remember_receipt(&mut self, fill: &OrderFilled) {
        let Some(row) = self.bound.get_mut(&(fill.client_order_id, fill.trade_id)) else {
            return;
        };
        if fill.currency != Currency::USD()
            || fill
                .commission
                .is_some_and(|fee| fee.currency != Currency::USD())
        {
            row.established_conflict_at = self.occurrence.fetch_add(1, Ordering::AcqRel) + 1;
            self.revoke_ready(false);
        } else if !matches!(row.delivery, Delivery::Accepted(_))
            && FillTerms::from_event(fill).map_or(fill.commission.is_none(), |receipt| {
                row.application_matches(receipt.terms, row.ws_offer == Some(receipt))
            })
        {
            row.receipt = Some(RetainedReceipt {
                fill: Box::new(fill.clone()),
                followed_decline: matches!(row.delivery, Delivery::Declined(_)),
            });
        }
    }

    pub(super) fn admitted_terms(
        &self,
        client: ClientOrderId,
    ) -> impl Iterator<Item = (TradeId, FillTerms)> + '_ {
        self.by_client
            .get(&client)
            .into_iter()
            .flatten()
            .filter_map(move |&trade| {
                let row = &self.bound[&(client, trade)];
                matches!(row.delivery, Delivery::Pending(..) | Delivery::Accepted(_))
                    .then_some((trade, row.economics?))
            })
    }

    pub(super) fn is_pending(&self, client: ClientOrderId, trade: TradeId) -> bool {
        self.bound
            .get(&(client, trade))
            .is_some_and(|row| matches!(row.delivery, Delivery::Pending(..)))
    }

    pub(super) fn accepted_receipt(
        &self,
        client: ClientOrderId,
        trade: TradeId,
    ) -> Option<&OrderFilled> {
        let row = self.bound.get(&(client, trade))?;
        if matches!(row.delivery, Delivery::Accepted(_)) && row.established_conflict_at == 0 {
            row.receipt.as_ref().map(|receipt| receipt.fill.as_ref())
        } else {
            None
        }
    }

    pub(super) fn followed_decline(&self, client: ClientOrderId, trade: TradeId) -> bool {
        self.bound.get(&(client, trade)).is_some_and(BoundFill::receipt_needs_source)
    }

    pub(super) fn note_recovery_disagreement(
        &mut self,
        client: ClientOrderId,
        trade: TradeId,
        notify: bool,
    ) {
        let row = self.bound.get_mut(&(client, trade)).expect("bound fill");
        if row.objection_at == 0 {
            row.objection_at = self.occurrence.fetch_add(1, Ordering::AcqRel) + 1;
            if notify {
                self.revoke_ready(false);
            }
        }
    }

    pub(super) fn receipts_for_refresh(
        &self,
        client: ClientOrderId,
    ) -> impl Iterator<Item = &OrderFilled> + '_ {
        self.by_client
            .get(&client)
            .into_iter()
            .flatten()
            .filter(move |&&trade| !self.followed_decline(client, trade))
            .filter_map(move |&trade| self.accepted_receipt(client, trade))
    }

    pub(super) fn pending_receipts(&self) -> impl Iterator<Item = &OrderFilled> {
        self.bound
            .iter()
            .filter(|&(&(client, trade), _)| !self.followed_decline(client, trade))
            .filter_map(|(&(client, trade), _)| self.accepted_receipt(client, trade))
    }

    pub(super) fn consume_receipt(&mut self, fill: &OrderFilled) {
        self.bound
            .get_mut(&(fill.client_order_id, fill.trade_id))
            .expect("canonical receipt")
            .receipt = None;
    }

    fn spend_deferred_rejection(&mut self, client: ClientOrderId, trade: TradeId) -> bool {
        if let Delivery::Pending(id, ReceiptCheck::DeferredDecline) =
            self.bound[&(client, trade)].delivery
        {
            self.decline_verified(client, trade, id)
        } else {
            false
        }
    }

    pub(super) fn hydrate_order(&mut self, order: &OrderAny) {
        #[cfg(test)]
        self.hydrated_orders.push(order.client_order_id());

        self.attribute_order(order, false);
        if let Some(account) = order.account_id() {
            for event in order.events_ref() {
                if let OrderEventAny::Filled(fill) = event {
                    self.observe_receipt(order, fill, account, true);
                }
            }
        }
    }

    /// Includes matching debt even when the claimed order has no fills yet.
    pub(super) fn attribute_order(&mut self, order: &OrderAny, awaiting_publication: bool) {
        let Some(venue) = order
            .venue_order_id()
            .filter(|_| !order.strategy_id().is_external())
        else {
            return;
        };
        let (client, instrument) = (order.client_order_id(), order.instrument_id());
        let mut trades = self.by_client.get(&client).cloned().unwrap_or_default();
        trades.extend(self.rest_by_venue.get(venue.as_str()).into_iter().flatten());
        for trade in trades {
            let bound = self.bound.get(&(client, trade)).filter(|row| {
                !row.owned
                    && row.venue_order_id == Some(venue)
                    && row.instrument_id == Some(instrument)
            });
            let intake = self
                .rest
                .get(&trade)
                .filter(|row| row.matches(client, venue, instrument));
            // A covered dispatched attempt can acquire ownership with its exact publication.
            if awaiting_publication
                && intake.is_none()
                && bound.is_some_and(|row| {
                    matches!(row.delivery, Delivery::Pending(_, ReceiptCheck::Awaiting))
                        && row.economics.is_some()
                        && !row.verification_due()
                })
            {
                continue;
            }
            if let Some(time) = bound
                .map(|row| row.lookback)
                .or(intake.map(|row| row.ts_event))
            {
                self.observe_bound(client, trade, time, true, Some(venue), Some(instrument));
            }
        }
    }

    pub(super) fn observe_order(
        &mut self,
        client: ClientOrderId,
        order: Option<&OrderAny>,
        account: AccountId,
    ) {
        let order = order.inspect(|order| self.attribute_order(order, false));
        let mut pending = self.by_client.get(&client).cloned().unwrap_or_default();
        if let Some(order) = order {
            pending.retain(|&trade| Self::receipt_due(&self.bound[&(client, trade)]));
            if pending.is_empty() {
                return;
            }
            #[cfg(test)]
            self.hydrated_orders.push(client);
            for event in order.events_ref() {
                if let OrderEventAny::Filled(fill) = event
                    && pending.remove(&fill.trade_id)
                {
                    self.observe_receipt(order, fill, account, false);
                }
            }
        }
        let (venue, instrument) = order
            .map(|order| (order.venue_order_id(), Some(order.instrument_id())))
            .unwrap_or_default();
        for trade in pending {
            if Self::binding_agrees(&self.bound[&(client, trade)], venue, instrument) {
                self.spend_deferred_rejection(client, trade);
            }
        }
    }

    fn receipt_due(row: &BoundFill) -> bool {
        row.state() != ApplicationState::Accepted || row.receipt_unresolved()
    }

    pub(super) fn receipt_clients(&self, cache: &Cache) -> HashSet<ClientOrderId> {
        self.bound
            .iter()
            .filter_map(|(&(id, _), row)| (Self::receipt_due(row) || !row.owned).then_some(id))
            .chain(self.rest.values().filter_map(|row| {
                row.client.or_else(|| {
                    let venue = VenueOrderId::new_checked(&row.venue_order_id).ok()?;
                    cache.client_order_id(&venue).copied()
                })
            }))
            .collect()
    }

    fn observe_cache_fill(
        &mut self,
        fill: &OrderFilled,
        terms: Option<FillTerms>,
        hydrate: bool,
        owned: bool,
    ) {
        let client = fill.client_order_id;
        let trade = fill.trade_id;
        let lookback = self.bound.get(&(client, trade)).map_or_else(
            || {
                self.rest
                    .get(&trade)
                    .filter(|intake| {
                        intake.matches(client, fill.venue_order_id, fill.instrument_id)
                    })
                    .map_or(fill.ts_event, |intake| intake.ts_event)
            },
            |row| row.lookback,
        );
        self.observe_bound(
            client,
            trade,
            lookback,
            owned,
            Some(fill.venue_order_id),
            Some(fill.instrument_id),
        );
        let incoming = Incoming::Cached {
            terms,
            bare: PartialFill::from_event(fill),
            event_id: fill.event_id,
            hydrate,
        };
        self.integrate(client, trade, incoming);
    }

    fn cache_receipt(
        &mut self,
        order: &OrderAny,
        fill: &OrderFilled,
        account: AccountId,
        hydrate: bool,
    ) -> CacheLookup {
        let client = fill.client_order_id;
        let trade = fill.trade_id;
        if fill.account_id != account
            || order.client_order_id() != client
            || order.instrument_id() != fill.instrument_id
            || order.order_side() != fill.order_side
            || order.account_id().is_some_and(|id| id != account)
            || order.venue_order_id() != Some(fill.venue_order_id)
        {
            return CacheLookup::Conflict;
        }
        let receipt = FillTerms::from_event(fill);
        if hydrate || self.bound.contains_key(&(client, trade)) {
            self.observe_cache_fill(
                fill,
                receipt.map(|receipt| receipt.terms),
                hydrate,
                !order.strategy_id().is_external(),
            );
        }
        if receipt.is_some_and(|receipt| {
            self.bound.get(&(client, trade)).is_some_and(|row| {
                row.expectation_matches(receipt.terms, row.ws_offer == Some(receipt))
                    && self.source_agrees(client, trade, receipt)
            })
        }) {
            CacheLookup::Exact
        } else {
            CacheLookup::Conflict
        }
    }

    pub(super) fn decline_receipt(
        &mut self,
        order: &OrderAny,
        declined: &OrderFilled,
    ) -> (CacheLookup, UnixNanos) {
        let (client, trade) = (order.client_order_id(), declined.trade_id);
        if !order.strategy_id().is_external()
            && let Some(row) = self.bound.get(&(client, trade))
            && row.venue_order_id == order.venue_order_id()
            && row.instrument_id == Some(order.instrument_id())
        {
            let (time, venue, instrument) = (row.lookback, row.venue_order_id, row.instrument_id);
            self.observe_bound(client, trade, time, true, venue, instrument);
        }
        order
            .events_ref()
            .iter()
            .find_map(|event| match event {
                OrderEventAny::Filled(fill) if fill.trade_id == trade => {
                    let lookup = self.cache_receipt(order, fill, declined.account_id, false);
                    if lookup == CacheLookup::Exact {
                        self.remember_receipt(fill);
                    }
                    Some((lookup, fill.ts_event))
                }
                _ => None,
            })
            .unwrap_or((CacheLookup::Missing, declined.ts_event))
    }

    pub(super) fn add_position_coverage(
        &self,
        positions: &mut HashMap<InstrumentId, PositionCoverage>,
        cutoff: u64,
    ) {
        for (id, position) in positions.iter_mut() {
            if let Some(&covered_at) = self.coverage.get(id) {
                position.retained = true;
                let source = self.summary_source.get(id).copied().unwrap_or_default();
                position.latest_execution = position.latest_execution.max(covered_at).max(source);
            }
        }
        for notice in self.notices.values() {
            if let Some(position) = notice.instrument.and_then(|id| positions.get_mut(&id)) {
                position.pending_fill |= notice.sequence <= cutoff;
                position.latest_execution = position
                    .latest_execution
                    .max(notice.contributed.unwrap_or_default());
            }
        }
    }

    #[cfg(test)]
    pub(super) fn coverage_time(&self, instrument: InstrumentId) -> Option<UnixNanos> {
        self.coverage.get(&instrument).copied()
    }

    #[cfg(test)]
    pub(super) fn position_source_time(&self, instrument: InstrumentId) -> Option<UnixNanos> {
        self.notice_contribution(instrument)
            .max(self.summary_source.get(&instrument).copied())
    }

    #[cfg(test)]
    fn notice_contribution(&self, instrument: InstrumentId) -> Option<UnixNanos> {
        self.notices
            .values()
            .filter(|notice| notice.instrument == Some(instrument))
            .filter_map(|notice| notice.contributed)
            .max()
    }

    pub(super) fn has_fill_notice(&self, instrument: InstrumentId) -> bool {
        self.coverage.contains_key(&instrument)
            || self
                .notices
                .values()
                .any(|notice| notice.instrument == Some(instrument))
    }

    /// Position-coverage summary only. A later execution time must not raise a fill's
    /// searchable timestamp, including a partial that arrived after the summary.
    ///
    /// The source time is written onto evidence that is live now: each current
    /// notice on the instrument, and the summary when one exists. A notice does
    /// not copy a time that only the summary holds. Nothing is recorded before
    /// either a notice or a summary exists. Design:117.
    pub(super) fn note_execution_time(&mut self, instrument: InstrumentId, source_ts: UnixNanos) {
        let noticed = self
            .notices
            .values()
            .any(|notice| notice.instrument == Some(instrument));
        let summarized = self.coverage.contains_key(&instrument);
        if !noticed && !summarized {
            return;
        }
        if summarized {
            let slot = self.summary_source.entry(instrument).or_insert(source_ts);
            *slot = (*slot).max(source_ts);
        }
        for notice in self.notices.values_mut() {
            if notice.instrument == Some(instrument) {
                notice.contributed = Some(
                    notice
                        .contributed
                        .map_or(source_ts, |held| held.max(source_ts)),
                );
            }
        }
    }

    /// Drop coverage summaries for position notices this pass just cleared.
    ///
    /// A time that only the summary held is gone before this lock drops. A later
    /// pass cannot skip the volume check with it. A surviving fill notice keeps
    /// `contributed` on itself. Design:117.
    pub(super) fn consume_position_summaries(&mut self, instruments: &[InstrumentId]) {
        for instrument in instruments {
            self.coverage.remove(instrument);
            self.summary_source.remove(instrument);
        }
    }

    /// Consume a matched wire notice once the scoped fill delivery owns its evidence.
    ///
    /// Application can still be pending. Its canonical obligation and inclusive
    /// history floor are already held by the bound fill.
    #[cfg(test)]
    pub(super) fn match_notice(
        &mut self,
        client: ClientOrderId,
        trade: TradeId,
        version: u64,
        rest_ts: UnixNanos,
        terms: FillTerms,
    ) {
        self.retire_notice(client, trade, version, rest_ts, terms, false);
    }

    pub(super) fn retire_notice(
        &mut self,
        client: ClientOrderId,
        trade: TradeId,
        version: u64,
        rest_ts: UnixNanos,
        terms: FillTerms,
        ws: bool,
    ) {
        let Some(notice) = self.notices.get(&trade) else {
            return;
        };
        if version == 0
            || notice.version != version
            || notice.conflicting_order.is_some()
            || notice.malformed_order
            || notice
                .instrument
                .is_some_and(|id| id != terms.instrument_id)
            || self.conflicts_with_notice(
                trade,
                terms.instrument_id.symbol.as_str(),
                terms.venue_order_id.as_str(),
            )
            || !self.delivery_covers_at_precision(client, trade, terms, ws, 0)
        {
            return;
        }
        let (instrument, contributed) = (notice.instrument, notice.contributed);
        let bound = self.bound.get_mut(&(client, trade)).expect("matched fill");
        bound.lookback = tighten_lookback(bound.lookback, notice.ts_event);
        bound.retired_ws_version = Some(version);
        bound.ws_intake = None;
        self.seed_retired_notice(trade, instrument, rest_ts, contributed);
    }

    fn seed_retired_notice(
        &mut self,
        trade: TradeId,
        instrument: Option<InstrumentId>,
        ts_event: UnixNanos,
        contributed: Option<UnixNanos>,
    ) {
        self.notices.remove(&trade);
        if let Some(instrument) = instrument {
            let own = contributed.map_or(ts_event, |source| source.max(ts_event));
            self.coverage
                .entry(instrument)
                .and_modify(|timestamp| *timestamp = (*timestamp).max(own))
                .or_insert(own);
            let slot = self.summary_source.entry(instrument).or_insert(own);
            *slot = (*slot).max(own);
        }
    }
}

#[cfg(test)]
impl FillRegistry {
    pub(super) fn seed_test_notice(&mut self, trade: TradeId, version: u64, time: UnixNanos) {
        let notice = &self.notices[&trade];
        let terms = FillTerms {
            venue_order_id: notice.order.unwrap_or_else(|| "venue-order".into()),
            instrument_id: notice.instrument.unwrap(),
            ts_event: time,
            side: OrderSide::Buy,
            quantity: Quantity::from("1.00"),
            price: Price::from("0.50"),
            commission: Money::zero(Currency::USD()),
            liquidity_side: LiquiditySide::Taker,
        };
        let client = self
            .by_trade
            .get(&trade)
            .and_then(|ids| ids.iter().next())
            .copied()
            .unwrap_or_else(|| "A".into());
        self.observe_bound(
            client,
            trade,
            time,
            true,
            Some(terms.venue_order_id),
            Some(terms.instrument_id),
        );
        self.integrate(client, trade, Incoming::Scoped(terms));
        self.record_positive(client, trade, ProofSource::CacheReceipt, time, false);
        self.match_notice(client, trade, version, time, terms);
    }
}

#[cfg(test)]
mod tests {
    use nautilus_model::{
        enums::OrderSide,
        identifiers::{ClientOrderId, InstrumentId, TradeId, VenueOrderId},
        types::{Currency, Money, Price, Quantity},
    };
    use rstest::rstest;

    fn sample_terms(ts: u64) -> FillTerms {
        FillTerms {
            side: OrderSide::Buy,
            quantity: Quantity::from("2"),
            price: Price::from("0.600000"),
            liquidity_side: super::LiquiditySide::Maker,
            commission: Money::from_decimal_exact(
                rust_decimal::Decimal::new(1, 4),
                Currency::USD(),
            )
            .expect("fee"),
            venue_order_id: VenueOrderId::from("V"),
            instrument_id: InstrumentId::from("KX.KALSHI"),
            ts_event: UnixNanos::from(ts),
        }
    }

    fn sample_publication(
        client: ClientOrderId,
        trade: TradeId,
        terms: FillTerms,
        commission: Option<Money>,
    ) -> OrderFilled {
        use nautilus_model::{
            enums::{LiquiditySide, OrderType},
            identifiers::{StrategyId, TraderId},
        };

        OrderFilled::new(
            TraderId::from("TRADER-001"),
            StrategyId::from("CLAIMANT-001"),
            terms.instrument_id,
            client,
            terms.venue_order_id,
            AccountId::from("KALSHI-001"),
            trade,
            terms.side,
            OrderType::Limit,
            terms.quantity,
            terms.price,
            Currency::USD(),
            LiquiditySide::Maker,
            UUID4::new(),
            terms.ts_event,
            terms.ts_event,
            false,
            None,
            commission,
            None,
        )
    }

    #[rstest]
    #[case::before_publication("pending")]
    #[case::after_publication("accepted")]
    #[case::after_receipt_consumption("consumed")]
    #[case::after_notice_retirement("retired")]
    fn ws_offer_preserves_first_compatible_rest_instant(#[case] phase: &str) {
        let mut registry = FillRegistry::new();
        let client = ClientOrderId::from("A");
        let trade = TradeId::from("T");
        let ws = sample_terms(1_792_207_890_123_000_000);
        let rest_a = sample_terms(ws.ts_event.as_u64() + 456_789);
        let rest_b = sample_terms(rest_a.ts_event.as_u64() + 1);
        let publication = sample_publication(client, trade, ws, Some(ws.commission));
        let receipt = FillTerms::from_event(&publication).unwrap();
        let evidence = super::WsFill {
            terms: ws,
            client: Some(client),
        };
        let notice = FillNotice {
            instrument: Some(ws.instrument_id),
            order: Some(ws.venue_order_id),
            conflicting_order: None,
            disputed_order: None,
            ticker: ws.instrument_id.symbol.to_string(),
            ts_event: ws.ts_event,
            sequence: 0,
            version: 0,
            malformed_order: false,
            contributed: None,
        };
        let version = registry
            .record_ws_fill(trade, notice.clone(), Some((client, evidence)))
            .unwrap()
            .unwrap();
        assert!(
            registry
                .offer_ws(client, trade, receipt, || Ok(()))
                .unwrap()
        );
        if phase == "pending" {
            registry.observe_report(client, trade, rest_a);
        }
        registry.record_publication(&publication);
        if matches!(phase, "consumed" | "retired") {
            registry.consume_receipt(&publication);
        }
        if phase == "retired" {
            registry.retire_notice(client, trade, version, ws.ts_event, ws, true);
            assert!(!registry.notices().contains_key(&trade));
        }
        if phase != "pending" {
            registry.observe_report(client, trade, rest_a);
        }
        assert!(registry.application_proved(client, trade));
        assert_eq!(registry.expectation(client, trade), Some(ws));
        assert_eq!(registry.applied_of(client, trade), Some(ws));
        assert!(registry.receipt_agrees(client, trade, receipt, rest_a, false));
        assert!(registry.source_agrees(client, trade, receipt));
        assert_eq!(
            registry
                .record_ws_fill(trade, notice.clone(), Some((client, evidence)))
                .unwrap(),
            None
        );
        assert!(
            registry
                .offer_ws(client, trade, receipt, || panic!("duplicate delivery"))
                .is_ok_and(|sent| !sent)
        );

        let cutoff = registry.occurrence();
        registry.observe_report(client, trade, rest_b);
        assert!(registry.verification_is_due(client, trade));
        assert!(!registry.source_agrees(client, trade, rest_b));
        assert!(!registry.source_current(client, trade, rest_a, cutoff));
        assert_eq!(registry.accepted_trades(client), [trade]);
        assert_eq!(registry.applied_of(client, trade), Some(ws));
        assert_eq!(registry.obligation_floor(), Some(ws.ts_event));

        let next_cutoff = registry.occurrence();
        registry.observe_report(client, trade, rest_a);
        assert!(registry.resolves_disagreement(
            client,
            trade,
            rest_a,
            next_cutoff,
            Some(Decimal::ZERO),
            Decimal::ZERO
        ));
        registry.resolve_disagreement(client, trade);
        assert!(registry.application_proved(client, trade));
        assert!(registry.source_agrees(client, trade, rest_a));
        assert!(!registry.source_agrees(client, trade, rest_b));
    }

    #[rstest]
    #[case::lower_boundary(0, true)]
    #[case::upper_boundary(999_999, true)]
    #[case::previous_millisecond(-1, false)]
    #[case::next_millisecond(1_000_000, false)]
    fn ws_and_rest_compare_at_shared_precision(#[case] offset: i64, #[case] agrees: bool) {
        let time = 1_792_207_890_123_000_000_u64;
        let ws = sample_terms(time);
        let rest = sample_terms(time.checked_add_signed(offset).unwrap());
        assert_eq!(super::terms_agree(ws, true, rest, false), agrees);
        assert_eq!(super::terms_agree(rest, false, ws, true), agrees);
    }

    #[rstest]
    #[case::submillisecond_rest(456_789)]
    #[case::aligned_rest(0)]
    fn exact_rest_reference_survives_later_ws(#[case] offset: u64) {
        let mut registry = FillRegistry::new();
        let client = ClientOrderId::from("A");
        let trade = TradeId::from("T");
        let ws = sample_terms(1_792_207_890_123_000_000);
        let rest_a = sample_terms(ws.ts_event.as_u64() + offset);
        let rest_b = sample_terms(rest_a.ts_event.as_u64() + 1);
        registry.observe_report(client, trade, rest_a);
        registry.record_publication(&sample_publication(
            client,
            trade,
            rest_a,
            Some(rest_a.commission),
        ));

        let notice = FillNotice {
            instrument: Some(ws.instrument_id),
            order: Some(ws.venue_order_id),
            conflicting_order: None,
            disputed_order: None,
            ticker: ws.instrument_id.symbol.to_string(),
            ts_event: ws.ts_event,
            sequence: 0,
            version: 0,
            malformed_order: false,
            contributed: None,
        };
        registry
            .record_ws_fill(
                trade,
                notice,
                Some((
                    client,
                    super::WsFill {
                        terms: ws,
                        client: Some(client),
                    },
                )),
            )
            .unwrap();
        assert!(registry.application_proved(client, trade));
        assert_eq!(registry.applied_of(client, trade), Some(rest_a));
        registry.observe_report(client, trade, rest_b);
        assert!(registry.verification_is_due(client, trade));
        assert!(!registry.source_agrees(client, trade, rest_b));
    }

    #[rstest]
    #[case::no_offer(false, false)]
    #[case::failed_offer(true, false)]
    #[case::unrelated_uuid(true, true)]
    fn mixed_precision_receipt_requires_successful_offer_uuid(
        #[case] attempted: bool,
        #[case] enqueued: bool,
    ) {
        let mut registry = FillRegistry::new();
        let client = ClientOrderId::from("A");
        let trade = TradeId::from("T");
        let ws = sample_terms(1_792_207_890_123_000_000);
        let rest = sample_terms(ws.ts_event.as_u64() + 1);
        let fill = sample_publication(client, trade, ws, Some(ws.commission));
        let receipt = FillTerms::from_event(&fill).unwrap();
        registry.observe_bound(
            client,
            trade,
            ws.ts_event,
            true,
            Some(ws.venue_order_id),
            Some(ws.instrument_id),
        );
        if attempted {
            let result = registry.offer_ws(client, trade, receipt, || {
                anyhow::ensure!(enqueued, "closed execution channel");
                Ok(())
            });
            assert_eq!(result.is_ok(), enqueued);
        }
        let unrelated = FillReceipt {
            event_id: UUID4::new(),
            ..receipt
        };
        assert!(!registry.receipt_agrees(client, trade, unrelated, rest, false));
        assert_eq!(
            registry.receipt_agrees(client, trade, receipt, rest, false),
            enqueued
        );
        if !enqueued {
            assert_eq!(
                registry.state(client, trade),
                Some(ApplicationState::Noticed)
            );
            assert!(registry.expectation(client, trade).is_none());
            assert_eq!(registry.obligation_floor(), Some(ws.ts_event));
        }
    }

    #[rstest]
    #[case::liquidity("liquidity")]
    #[case::side("side")]
    #[case::quantity("quantity")]
    #[case::price("price")]
    #[case::fee("fee")]
    #[case::currency("currency")]
    #[case::instant("instant")]
    fn repeated_report_compares_applied_execution(#[case] changed: &str) {
        use nautilus_model::{enums::LiquiditySide, reports::FillReport};

        let mut registry = FillRegistry::new();
        let client = ClientOrderId::from("A");
        let trade = TradeId::from("T");
        let original = sample_terms(1_792_207_890_000_000_000);
        let fill = sample_publication(client, trade, original, Some(original.commission));
        registry.record_publication(&fill);
        let mut replay = FillReport::new(
            fill.account_id,
            original.instrument_id,
            original.venue_order_id,
            trade,
            original.side,
            original.quantity,
            original.price,
            original.commission,
            LiquiditySide::Maker,
            Some(client),
            None,
            original.ts_event,
            original.ts_event,
            None,
        );
        let exact = super::super::context::terms_of(&replay);
        registry.observe_report(client, trade, exact);
        assert!(!registry.verification_is_due(client, trade));

        match changed {
            "liquidity" => replay.liquidity_side = LiquiditySide::Taker,
            "side" => replay.order_side = OrderSide::Sell,
            "quantity" => replay.last_qty = Quantity::from("1"),
            "price" => replay.last_px = Price::from("0.61"),
            "fee" => replay.commission = Money::zero(Currency::USD()),
            "currency" => {
                replay.commission =
                    Money::from_decimal_exact(original.commission.as_decimal(), Currency::USDT())
                        .unwrap();
            }
            "instant" => replay.ts_event = UnixNanos::from(original.ts_event.as_u64() + 1),
            _ => unreachable!(),
        }
        registry.observe_report(client, trade, super::super::context::terms_of(&replay));
        assert!(registry.verification_is_due(client, trade));
        assert_eq!(registry.expectation(client, trade), Some(exact));
        assert!(registry.is_accepted(client, trade));
    }

    #[rstest]
    #[case::client("client")]
    #[case::venue("venue")]
    #[case::instrument("instrument")]
    fn renewed_report_owner_conflict_survives_cutoff(
        #[case] changed: &str,
        #[values(false, true)] already_applied: bool,
    ) {
        let mut registry = FillRegistry::new();
        let client = ClientOrderId::from("A");
        let trade = TradeId::from("T");
        let original = sample_terms(1_792_207_890_000_000_000);
        let publication = sample_publication(client, trade, original, Some(original.commission));
        if already_applied {
            registry.record_publication(&publication);
            registry.observe_report(client, trade, original);
        } else {
            registry.observe_report(client, trade, original);
        }

        let mut challenge = original;
        let mut claimant = client;
        match changed {
            "client" => claimant = ClientOrderId::from("B"),
            "venue" => challenge.venue_order_id = VenueOrderId::from("another-order"),
            "instrument" => challenge.instrument_id = InstrumentId::from("OTHER.KALSHI"),
            _ => unreachable!(),
        }
        registry.observe_report(claimant, trade, challenge);
        let cutoff = registry.occurrence();
        registry.observe_report(claimant, trade, challenge);
        let renewed = registry.occurrence();
        assert!(renewed > cutoff);
        assert_eq!(registry.obligation_floor(), Some(original.ts_event));

        if !already_applied {
            assert_eq!(registry.rest_rows()[&trade].terms, Some(original));
            registry.record_publication(&publication);
        }
        assert_eq!(registry.expectation(client, trade), Some(original));
        assert_eq!(registry.accepted_trades(client), vec![trade]);
        assert_eq!(
            registry.accepted_receipt(client, trade).unwrap().event_id,
            publication.event_id
        );
        assert!(registry.verification_is_due(client, trade));
        assert!(registry.resolves_disagreement(
            client,
            trade,
            original,
            renewed,
            Some(Decimal::ZERO),
            Decimal::ZERO
        ));
        assert!(!registry.resolves_disagreement(
            client,
            trade,
            original,
            cutoff,
            Some(Decimal::ZERO),
            Decimal::ZERO
        ));
        assert!(!registry.resolves_disagreement(
            client,
            trade,
            original,
            renewed,
            None,
            Decimal::ZERO
        ));
        registry.resolve_disagreement(client, trade);
        assert_eq!(registry.obligation_floor(), None);
    }

    /// An exact mapped row does not clear a candidate objection. Only discharge does,
    /// and only when the cutoff still includes that objection and both effects match.
    #[test]
    fn exact_mapped_candidate_does_not_clear_its_objection() {
        let mut registry = FillRegistry::new();
        let client = ClientOrderId::from("A");
        let trade = TradeId::from("T");
        let first = sample_terms(1_792_207_890_000_000_000);
        let mut later = first;
        later.ts_event = UnixNanos::from(first.ts_event.as_u64() + 1);
        registry.retain_rest("T", "T", "KX", "V", first.ts_event, Some(first));
        registry.observe_bound(
            client,
            trade,
            first.ts_event,
            true,
            Some(first.venue_order_id),
            Some(first.instrument_id),
        );
        assert_eq!(registry.expectation(client, trade), Some(first));
        let cutoff_before = registry.occurrence();
        registry.observe_candidate(client, trade, later);
        assert!(
            registry.verification_is_due(client, trade),
            "the later row raises the objection"
        );
        assert_eq!(
            registry.expectation(client, trade),
            Some(first),
            "the later row does not replace the first terms"
        );
        registry.observe_candidate(client, trade, first);
        assert!(
            registry.verification_is_due(client, trade),
            "an exact mapped row does not clear the objection"
        );
        let zero = rust_decimal::Decimal::ZERO;
        let one = rust_decimal::Decimal::ONE;
        assert!(
            !registry.resolves_disagreement(client, trade, first, cutoff_before, Some(zero), zero),
            "a cutoff from before the objection cannot clear it"
        );
        registry.record_positive(
            client,
            trade,
            ProofSource::Publication,
            first.ts_event,
            true,
        );
        assert!(
            registry.verification_is_due(client, trade),
            "installing the effects still leaves the objection"
        );
        assert!(
            !registry.resolves_disagreement(client, trade, first, u64::MAX, None, zero),
            "an omitted opening cannot clear a flat objection"
        );
        assert!(
            !registry.resolves_disagreement(client, trade, first, u64::MAX, Some(one), zero),
            "a different explicit net cannot clear the objection"
        );
        assert!(registry.resolves_disagreement(client, trade, first, u64::MAX, Some(zero), zero));
        registry.resolve_disagreement(client, trade);
        assert!(!registry.verification_is_due(client, trade));
        assert!(
            !registry.resolves_disagreement(client, trade, first, u64::MAX, None, zero),
            "omission cannot discharge after the effects exist"
        );
        let stale_cutoff = registry.occurrence();
        registry.observe_candidate(client, trade, later);
        assert!(
            !registry.resolves_disagreement(client, trade, first, stale_cutoff, Some(zero), zero),
            "a renewed objection is newer than the pass that already read"
        );
        assert!(
            !registry.resolves_disagreement(client, trade, first, u64::MAX, None, zero),
            "a renewed objection still needs an explicit opening"
        );
        assert!(registry.resolves_disagreement(client, trade, first, u64::MAX, Some(zero), zero));
    }

    #[rstest]
    fn unbound_report_objection_keeps_its_occurrence_when_bound() {
        let mut registry = FillRegistry::new();
        let client = ClientOrderId::from("A");
        let trade = TradeId::from("T");
        let first = sample_terms(1_792_207_890_000_000_001);
        let earlier = FillTerms {
            ts_event: UnixNanos::from(first.ts_event.as_u64() - 1),
            ..first
        };

        registry.observe_report(client, trade, first);
        let before_objection = registry.occurrence();
        registry.observe_report(client, trade, earlier);
        let cutoff = registry.occurrence();
        assert_eq!(registry.state(client, trade), None);
        assert_eq!(registry.obligation_floor(), Some(earlier.ts_event));

        registry.observe_bound(
            client,
            trade,
            first.ts_event,
            false,
            Some(first.venue_order_id),
            Some(first.instrument_id),
        );
        assert_eq!(registry.occurrence(), cutoff);
        assert!(!registry.rest_rows().contains_key(&trade));
        assert_eq!(
            registry.owned_report_client(None, trade, first),
            Some(client)
        );
        assert_eq!(registry.expectation(client, trade), Some(first));
        assert_eq!(registry.obligation_floor(), Some(earlier.ts_event));
        assert!(registry.verification_is_due(client, trade));

        registry.record_positive(
            client,
            trade,
            ProofSource::Publication,
            first.ts_event,
            true,
        );
        let zero = Decimal::ZERO;
        assert!(!registry.resolves_disagreement(
            client,
            trade,
            first,
            before_objection,
            Some(zero),
            zero
        ));
        assert!(registry.resolves_disagreement(client, trade, first, cutoff, Some(zero), zero));
    }

    #[rstest]
    #[case::pending(false)]
    #[case::accepted(true)]
    fn ownership_exposes_existing_objection_without_renewing_it(#[case] accepted: bool) {
        let mut registry = FillRegistry::new();
        let ready = Arc::new(AtomicBool::new(true));
        registry.attach_ready(Arc::clone(&ready));
        let wakes = Arc::new(Mutex::new(Vec::new()));
        let recorded = Arc::clone(&wakes);
        registry.set_wake(Arc::new(move |application| {
            recorded.lock().unwrap().push(application)
        }));
        let client = ClientOrderId::from("A");
        let trade = TradeId::from("T");
        let first = sample_terms(100);
        let later = sample_terms(101);
        let bind = |registry: &mut FillRegistry, owned| {
            registry.observe_bound(
                client,
                trade,
                first.ts_event,
                owned,
                Some(first.venue_order_id),
                Some(first.instrument_id),
            );
        };
        bind(&mut registry, false);
        let attempt = UUID4::new();
        assert!(
            registry
                .offer(
                    client,
                    trade,
                    attempt,
                    registry.declined_attempt(client, trade),
                    || Ok(())
                )
                .unwrap()
        );

        registry.observe_candidate(client, trade, first);
        registry.observe_candidate(client, trade, later);
        if accepted {
            assert!(!registry.record_decline(
                client,
                trade,
                attempt,
                CacheLookup::Exact,
                first.ts_event,
                Some(first.venue_order_id),
                Some(first.instrument_id),
            ));
            assert_eq!(
                registry.state(client, trade),
                Some(ApplicationState::Accepted)
            );
        }
        assert_eq!(registry.owned_report_client(None, trade, first), None);
        assert_eq!(registry.obligation_floor(), None);
        assert_eq!(registry.recovery_debt(), (false, false));
        assert!(ready.load(Ordering::Acquire));
        assert!(wakes.lock().unwrap().is_empty());

        let occurrence = registry.occurrence();
        bind(&mut registry, true);
        bind(&mut registry, false);
        assert_eq!(registry.occurrence(), occurrence);
        assert_eq!(registry.expectation(client, trade), Some(first));
        assert_eq!(
            registry.owned_report_client(None, trade, first),
            Some(client)
        );
        assert_eq!(registry.obligation_floor(), Some(first.ts_event));
        assert!(
            registry
                .open_fill_instruments()
                .contains(&first.instrument_id)
        );
        assert_eq!(registry.recovery_debt(), (true, !accepted));
        assert!(!ready.load(Ordering::Acquire));
        assert_eq!(*wakes.lock().unwrap(), [false]);
        assert!(registry.hard_trade_fault().is_none());
    }

    #[rstest]
    #[case::first_binding(true)]
    #[case::compatible_promotion(false)]
    fn undisputed_unsent_binding_revokes_and_needs_venue(#[case] owned_on_insert: bool) {
        let mut registry = FillRegistry::new();
        let ready = Arc::new(AtomicBool::new(true));
        registry.attach_ready(Arc::clone(&ready));
        let (send, wakes) = std::sync::mpsc::channel();
        registry.set_wake(Arc::new(move |application| send.send(application).unwrap()));
        let (client, trade) = (ClientOrderId::from("A"), TradeId::from("T"));
        let terms = sample_terms(100);
        let bind = |registry: &mut FillRegistry, owned| {
            registry.observe_bound(
                client,
                trade,
                terms.ts_event,
                owned,
                Some(terms.venue_order_id),
                Some(terms.instrument_id),
            );
        };
        registry.retain_rest(
            trade.as_str(),
            trade.as_str(),
            terms.instrument_id.symbol.as_str(),
            terms.venue_order_id.as_str(),
            terms.ts_event,
            None,
        );
        bind(&mut registry, owned_on_insert);
        registry.observe_candidate(client, trade, terms);
        assert!(registry.rest_rows().is_empty());
        let occurrence = registry.occurrence();
        if !owned_on_insert {
            assert!(ready.load(Ordering::Acquire));
            assert!(wakes.try_recv().is_err());
            assert_eq!(registry.recovery_debt(), (false, false));
            bind(&mut registry, true);
            assert_eq!(wakes.try_recv(), Ok(true));
        }
        bind(&mut registry, false);
        assert!(!ready.load(Ordering::Acquire));
        assert!(wakes.try_recv().is_err());
        assert_eq!(registry.occurrence(), occurrence);
        assert_eq!(
            registry.owned_report_client(Some(client), trade, terms),
            Some(client)
        );
        assert_eq!(registry.expectation(client, trade), Some(terms));
        assert_eq!(
            registry.state(client, trade),
            Some(ApplicationState::Noticed)
        );
        assert_eq!(registry.recovery_debt(), (true, true));
        assert_eq!(registry.obligation_floor(), Some(terms.ts_event));
        assert!(
            registry
                .open_fill_instruments()
                .contains(&terms.instrument_id)
        );
        assert!(!registry.verification_is_due(client, trade));
        assert!(registry.hard_trade_fault().is_none());

        assert!(
            registry
                .offer(
                    client,
                    trade,
                    UUID4::new(),
                    registry.declined_attempt(client, trade),
                    || Ok(())
                )
                .unwrap()
        );

        assert_eq!(registry.recovery_debt(), (false, true));
        assert!(!registry.record_positive(
            client,
            trade,
            ProofSource::Publication,
            terms.ts_event,
            true
        ));
        ready.store(true, Ordering::Release);
        bind(&mut registry, true);
        registry.observe_candidate(client, trade, terms);
        assert_eq!(registry.recovery_debt(), (false, false));
        assert_eq!(registry.obligation_floor(), None);
        assert!(ready.load(Ordering::Acquire));

        assert_eq!(wakes.try_recv(), Ok(true));
        let claimed = TradeId::from("claimed");
        registry.observe_bound(
            client,
            claimed,
            terms.ts_event,
            false,
            Some(terms.venue_order_id),
            Some(terms.instrument_id),
        );
        registry.observe_candidate(client, claimed, terms);
        assert!(
            registry
                .offer(client, claimed, UUID4::new(), None, || Ok(()))
                .unwrap()
        );
        let fill = sample_publication(client, claimed, terms, Some(terms.commission));
        assert!(!registry.record_publication(&fill));
        assert!(ready.load(Ordering::Acquire));
        assert!(registry.application_proved(client, claimed));
        assert_eq!(registry.accepted_receipt(client, claimed), Some(&fill));
        assert_eq!(wakes.try_recv(), Ok(true));
        assert!(wakes.try_recv().is_err());
    }

    use super::*;

    #[test]
    fn positive_overrides_pending_and_a_duplicate_does_not_close_again() {
        let mut registry = FillRegistry::new();
        let client = ClientOrderId::from("A");
        let trade = TradeId::from("T");
        registry.observe_bound(client, trade, UnixNanos::from(1), true, None, None);
        assert!(
            registry
                .offer(
                    client,
                    trade,
                    UUID4::new(),
                    registry.declined_attempt(client, trade),
                    || Ok(())
                )
                .unwrap()
        );

        assert_eq!(
            registry.state(client, trade),
            Some(ApplicationState::Pending)
        );
        assert!(registry.record_positive(
            client,
            trade,
            ProofSource::Publication,
            UnixNanos::from(1),
            true,
        ));
        assert!(registry.is_accepted(client, trade));
        assert!(!registry.record_positive(
            client,
            trade,
            ProofSource::CacheReceipt,
            UnixNanos::from(1),
            true,
        ));
        assert!(
            !registry
                .offer(
                    client,
                    trade,
                    UUID4::new(),
                    registry.declined_attempt(client, trade),
                    || Ok(())
                )
                .unwrap()
        );
    }

    #[test]
    fn report_against_consistent_publication_is_recoverable() {
        let mut registry = FillRegistry::new();
        let client = ClientOrderId::from("A");
        let trade = TradeId::from("T");
        let applied = sample_terms(1_792_207_890_000_000_000);
        let contrary = FillTerms {
            ts_event: UnixNanos::from(applied.ts_event.as_u64() + 1),
            ..applied
        };
        let fill = sample_publication(client, trade, applied, Some(applied.commission));
        registry.record_publication(&fill);

        registry.observe_report(client, trade, contrary);
        assert!(registry.verification_is_due(client, trade));
        assert_eq!(registry.obligation_floor(), Some(applied.ts_event));
        assert_ne!(registry.expectation(client, trade), Some(contrary));
        registry.observe_report(client, trade, applied);
        let zero = Decimal::ZERO;
        assert!(registry.resolves_disagreement(
            client,
            trade,
            applied,
            registry.occurrence(),
            Some(zero),
            zero,
        ));
    }

    #[test]
    fn report_objection_survives_verified_decline_rollback_and_retry() {
        let mut registry = FillRegistry::new();
        let client = ClientOrderId::from("A");
        let trade = TradeId::from("T");
        let exact = sample_terms(1_792_207_890_000_000_000);
        let earlier = FillTerms {
            ts_event: UnixNanos::from(exact.ts_event.as_u64() - 1),
            ..exact
        };
        registry.observe_bound(
            client,
            trade,
            exact.ts_event,
            true,
            Some(exact.venue_order_id),
            Some(exact.instrument_id),
        );
        registry.observe_report(client, trade, exact);
        let first = UUID4::new();
        assert!(
            registry
                .offer(
                    client,
                    trade,
                    first,
                    registry.declined_attempt(client, trade),
                    || Ok(())
                )
                .unwrap()
        );

        registry.observe_report(client, trade, earlier);
        let objection = registry.objection_for(client, trade);
        assert_eq!(
            registry.state(client, trade),
            Some(ApplicationState::Pending)
        );
        assert!(registry.declined_attempt(client, trade).is_none());
        assert!(registry.hard_trade_fault().is_none());

        assert!(registry.record_decline(
            client,
            trade,
            first,
            CacheLookup::Missing,
            exact.ts_event,
            Some(exact.venue_order_id),
            Some(exact.instrument_id),
        ));
        assert_eq!(registry.hard_trade_fault().unwrap().event, first);
        assert_eq!(registry.objection_for(client, trade), objection);
        assert_eq!(registry.obligation_floor(), Some(earlier.ts_event));
        assert_eq!(
            registry.retry_predecessor_ids(),
            [(client, trade, first)].into()
        );

        registry.observe_report(client, trade, earlier);
        let latest = registry.objection_for(client, trade);
        assert!(latest > objection);
        assert_eq!(registry.objection_for(client, trade), latest);
        assert_eq!(registry.obligation_floor(), Some(earlier.ts_event));
        assert_eq!(registry.expectation(client, trade), Some(exact));
        assert_eq!(
            registry.retry_predecessor_ids(),
            [(client, trade, first)].into()
        );
        assert!(!registry.source_current(client, trade, earlier, u64::MAX));
        assert!(registry.source_current(client, trade, exact, u64::MAX));

        let retry = UUID4::new();
        assert!(
            registry
                .offer(
                    client,
                    trade,
                    retry,
                    registry.declined_attempt(client, trade),
                    || anyhow::bail!("closed")
                )
                .is_err()
        );
        assert_eq!(registry.objection_for(client, trade), latest);
        assert_eq!(registry.obligation_floor(), Some(earlier.ts_event));
        assert!(registry.source_current(client, trade, exact, u64::MAX));
        assert!(
            registry
                .offer(
                    client,
                    trade,
                    retry,
                    registry.declined_attempt(client, trade),
                    || Ok(())
                )
                .unwrap()
        );

        assert_eq!(registry.attempt_id(client, trade), Some(retry));
        assert_eq!(registry.objection_for(client, trade), latest);
        assert_eq!(registry.obligation_floor(), Some(earlier.ts_event));

        let fill = sample_publication(client, trade, exact, Some(exact.commission));
        assert!(registry.record_publication(&fill));
        assert!(registry.is_accepted(client, trade));
        assert_eq!(registry.objection_for(client, trade), latest);
        assert_eq!(registry.obligation_floor(), Some(earlier.ts_event));
        assert_eq!(registry.hard_trade_fault().unwrap().event, first);
    }

    /// A deferred rejection belongs to one attempt. Spending it once leaves
    /// `Declined` and does not move that UUID onto the next send.
    #[rstest]
    fn deferred_rejection_is_spent_once_and_does_not_follow_the_retry() {
        let mut registry = FillRegistry::new();
        let (send, wakes) = std::sync::mpsc::channel();
        registry.set_wake(Arc::new(move |application| send.send(application).unwrap()));
        let client = ClientOrderId::from("A");
        let trade = TradeId::from("T");
        registry.observe_bound(client, trade, UnixNanos::from(3), true, None, None);
        let first = UUID4::new();
        assert!(
            registry
                .offer(
                    client,
                    trade,
                    first,
                    registry.declined_attempt(client, trade),
                    || Ok(())
                )
                .unwrap()
        );

        assert!(registry.deferred_rejection_of(client, trade).is_none());
        assert!(!registry.verification_is_due(client, trade));
        assert!(!registry.spend_deferred_rejection(client, trade));
        assert_eq!(
            registry.state(client, trade),
            Some(ApplicationState::Pending),
            "a bare Pending key with no recorded rejection stays Pending"
        );

        assert!(registry.record_decline(
            client,
            trade,
            first,
            CacheLookup::Unavailable,
            UnixNanos::from(3),
            None,
            None,
        ));
        assert_eq!(registry.deferred_rejection_of(client, trade), Some(first));
        assert!(registry.verification_is_due(client, trade));
        assert_eq!(
            registry.state(client, trade),
            Some(ApplicationState::Pending)
        );
        assert_eq!(wakes.try_recv(), Ok(false));
        assert!(wakes.try_recv().is_err());
        assert!(registry.spend_deferred_rejection(client, trade));
        assert_eq!(wakes.try_recv(), Ok(false));
        assert!(wakes.try_recv().is_err());
        assert_eq!(
            registry.state(client, trade),
            Some(ApplicationState::Declined)
        );
        assert!(registry.deferred_rejection_of(client, trade).is_none());
        assert!(!registry.verification_is_due(client, trade));
        assert!(registry.has_retry_obligation());
        assert_eq!(registry.attempt_id(client, trade), Some(first));
        assert!(!registry.spend_deferred_rejection(client, trade));
        assert_eq!(
            registry.state(client, trade),
            Some(ApplicationState::Declined),
            "the recorded rejection is consumed once"
        );

        // The spent UUID is history. A later conflict on that same id is a
        // superseded negative: it must not close admission, reopen verification,
        // or move the row. Frozen evidence lifetime 1.
        assert!(!registry.record_decline(
            client,
            trade,
            first,
            CacheLookup::Conflict,
            UnixNanos::from(3),
            None,
            None,
        ));
        assert_eq!(
            registry.state(client, trade),
            Some(ApplicationState::Declined),
            "a superseded conflict does not change an already declined row"
        );
        assert!(registry.deferred_rejection_of(client, trade).is_none());
        assert!(!registry.verification_is_due(client, trade));
        assert!(registry.has_retry_obligation());

        let second = UUID4::new();
        assert!(
            registry
                .offer(
                    client,
                    trade,
                    second,
                    registry.declined_attempt(client, trade),
                    || Ok(())
                )
                .unwrap()
        );

        assert_eq!(
            registry.state(client, trade),
            Some(ApplicationState::Pending)
        );
        assert_eq!(registry.attempt_id(client, trade), Some(second));
        assert!(registry.deferred_rejection_of(client, trade).is_none());
        assert!(!registry.spend_deferred_rejection(client, trade));
        assert_eq!(
            registry.state(client, trade),
            Some(ApplicationState::Pending),
            "the old declined UUID does not consume the retry"
        );
        assert!(registry.record_positive(
            client,
            trade,
            ProofSource::CacheReceipt,
            UnixNanos::from(3),
            true,
        ));
        assert!(registry.deferred_rejection_of(client, trade).is_none());
        assert!(!registry.verification_is_due(client, trade));
        assert!(registry.is_accepted(client, trade));
    }

    #[test]
    fn failed_send_restores_noticed_and_exact_receipt_beats_decline() {
        let mut registry = FillRegistry::new();
        let client = ClientOrderId::from("A");
        let trade = TradeId::from("T");
        registry.observe_bound(client, trade, UnixNanos::from(2), true, None, None);
        let terms = sample_terms(2);
        registry.observe_candidate(client, trade, terms);
        let event_id = UUID4::new();
        assert!(
            registry
                .offer(
                    client,
                    trade,
                    event_id,
                    registry.declined_attempt(client, trade),
                    || anyhow::bail!("closed")
                )
                .is_err()
        );
        assert_eq!(
            registry.state(client, trade),
            Some(ApplicationState::Noticed)
        );
        assert!(!registry.is_accepted(client, trade));

        assert!(
            registry
                .offer(
                    client,
                    trade,
                    event_id,
                    registry.declined_attempt(client, trade),
                    || Ok(())
                )
                .unwrap()
        );

        assert!(!registry.record_decline(
            client,
            trade,
            event_id,
            CacheLookup::Exact,
            UnixNanos::from(2),
            None,
            None,
        ));
        assert!(registry.is_accepted(client, trade));
        assert!(!registry.has_unresolved_owned());
    }

    #[test]
    fn unrelated_decline_does_not_create_an_obligation() {
        let mut registry = FillRegistry::new();
        let client = ClientOrderId::from("A");
        let trade = TradeId::from("T");
        assert!(!registry.record_decline(
            client,
            trade,
            UUID4::new(),
            CacheLookup::Missing,
            UnixNanos::default(),
            None,
            None,
        ));
        assert!(registry.state(client, trade).is_none());
        assert!(registry.hard_trade_fault().is_none());
    }

    #[test]
    fn first_verified_decline_latches_and_later_declines_do_not_replace_it() {
        let mut registry = FillRegistry::new();
        let client = ClientOrderId::from("A");
        let trade = TradeId::from("T");
        let venue = VenueOrderId::from("V");
        let instrument = InstrumentId::from("MKT.KALSHI");
        registry.observe_bound(
            client,
            trade,
            UnixNanos::from(4),
            true,
            Some(venue),
            Some(instrument),
        );
        let first = UUID4::new();
        assert!(
            registry
                .offer(client, trade, first, None, || anyhow::bail!("closed"))
                .is_err()
        );
        assert!(!registry.record_decline(
            client,
            trade,
            first,
            CacheLookup::Missing,
            UnixNanos::from(4),
            Some(venue),
            Some(instrument),
        ));
        assert!(
            registry.hard_trade_fault().is_none(),
            "a failed enqueue does not latch"
        );
        assert!(
            registry
                .offer(client, trade, first, None, || Ok(()))
                .unwrap()
        );

        assert!(registry.record_decline(
            client,
            trade,
            first,
            CacheLookup::Unavailable,
            UnixNanos::from(4),
            Some(venue),
            Some(instrument),
        ));
        assert!(
            registry.hard_trade_fault().is_none(),
            "a deferred lookup does not latch"
        );
        assert_eq!(
            registry.state(client, trade),
            Some(ApplicationState::Pending)
        );

        let foreign = VenueOrderId::from("OTHER");
        assert!(!registry.record_decline(
            client,
            trade,
            first,
            CacheLookup::Missing,
            UnixNanos::from(4),
            Some(foreign),
            Some(instrument),
        ));
        assert!(registry.hard_trade_fault().is_none());
        assert_eq!(
            registry.state(client, trade),
            Some(ApplicationState::Pending)
        );

        assert!(registry.spend_deferred_rejection(client, trade));
        let fault = registry.hard_trade_fault().expect("first deferred decline");
        assert_eq!(fault.client, client);
        assert_eq!(fault.trade, trade);
        assert_eq!(fault.event, first);
        assert_eq!(fault.cause, HARD_TRADE_FAULT_CAUSE);
        assert_eq!(
            registry.state(client, trade),
            Some(ApplicationState::Declined)
        );

        let second_trade = TradeId::from("T2");
        registry.observe_bound(
            client,
            second_trade,
            UnixNanos::from(5),
            true,
            Some(venue),
            Some(instrument),
        );
        let second = UUID4::new();
        assert!(
            registry
                .offer(
                    client,
                    second_trade,
                    second,
                    registry.declined_attempt(client, second_trade),
                    || Ok(())
                )
                .unwrap()
        );

        assert!(registry.record_decline(
            client,
            second_trade,
            second,
            CacheLookup::Missing,
            UnixNanos::from(5),
            Some(venue),
            Some(instrument),
        ));
        let still = registry.hard_trade_fault().expect("first fault remains");
        assert_eq!(still.event, first);
        assert_eq!(still.trade, trade);

        let external = ClientOrderId::from("EXT");
        let external_trade = TradeId::from("TX");
        registry.observe_bound(
            external,
            external_trade,
            UnixNanos::from(6),
            false,
            Some(venue),
            Some(instrument),
        );
        let external_event = UUID4::new();
        assert!(
            registry
                .offer(
                    external,
                    external_trade,
                    external_event,
                    registry.declined_attempt(external, external_trade),
                    || Ok(())
                )
                .unwrap()
        );

        assert!(registry.record_decline(
            external,
            external_trade,
            external_event,
            CacheLookup::Missing,
            UnixNanos::from(6),
            Some(venue),
            Some(instrument),
        ));
        assert_eq!(registry.hard_trade_fault().unwrap().event, first);
    }

    fn noticed(registry: &mut FillRegistry, trade: &str, ts: u64) -> (TradeId, u64) {
        let trade = TradeId::from(trade);
        registry
            .record_ws_notice(
                trade,
                FillNotice {
                    instrument: Some(InstrumentId::from("POS.KALSHI")),
                    order: None,
                    conflicting_order: None,
                    disputed_order: None,
                    ticker: "POS".into(),
                    ts_event: UnixNanos::from(ts),
                    sequence: 1,
                    version: 0,

                    malformed_order: false,
                    contributed: None,
                },
            )
            .unwrap()
            .expect("new notice");
        let version = registry.notices()[&trade].version;
        (trade, version)
    }

    #[test]
    fn execution_time_before_any_notice_or_summary_is_not_recorded() {
        let mut registry = FillRegistry::new();
        let instrument = InstrumentId::from("POS.KALSHI");
        registry.note_execution_time(instrument, UnixNanos::from(6_000));
        assert!(
            registry.position_source_time(instrument).is_none(),
            "an instrument-wide maximum before any notice or summary is not evidence"
        );
        assert!(registry.coverage_time(instrument).is_none());
        let (_trade, _version) = noticed(&mut registry, "T1", 100);
        registry.note_execution_time(instrument, UnixNanos::from(332));
        assert_eq!(
            registry.position_source_time(instrument),
            Some(UnixNanos::from(332)),
            "a contributing time is kept once a notice exists"
        );
        assert_ne!(
            registry.position_source_time(instrument),
            Some(UnixNanos::from(6_000))
        );
    }

    #[test]
    fn accepted_retirement_restores_the_later_source_after_the_position_summary_is_cleared() {
        let mut registry = FillRegistry::new();
        let instrument = InstrumentId::from("POS.KALSHI");
        let (trade, version) = noticed(&mut registry, "T1", 100);
        let client = ClientOrderId::from("A");
        registry.observe_bound(
            client,
            trade,
            UnixNanos::from(100),
            true,
            None,
            Some(instrument),
        );
        assert!(registry.record_positive(
            client,
            trade,
            ProofSource::CacheReceipt,
            UnixNanos::from(100),
            true,
        ));
        registry.note_execution_time(instrument, UnixNanos::from(500));
        assert_eq!(
            registry.notices()[&trade].ts_event,
            UnixNanos::from(100),
            "the order source does not raise the searchable floor"
        );
        registry.consume_position_summaries(&[instrument]);
        registry.seed_test_notice(trade, version, UnixNanos::from(200));
        assert!(registry.notices().get(&trade).is_none());
        assert_eq!(
            registry.coverage_time(instrument),
            Some(UnixNanos::from(500)),
            "Accepted retirement restores the later source after the summary is cleared"
        );
        assert!(registry.earliest_notice().is_none());
    }

    #[test]
    fn unaccepted_position_clear_drops_the_summary_and_keeps_the_searchable_floor() {
        let mut registry = FillRegistry::new();
        let instrument = InstrumentId::from("POS.KALSHI");
        let (trade, _) = noticed(&mut registry, "T1", 100);
        let (later, _) = noticed(&mut registry, "T2", 80);
        registry.note_execution_time(instrument, UnixNanos::from(500));
        registry.consume_position_summaries(&[instrument]);
        assert!(registry.coverage_time(instrument).is_none());
        assert_eq!(registry.notices()[&trade].ts_event, UnixNanos::from(100));
        assert_eq!(
            registry.notices()[&later].ts_event,
            UnixNanos::from(80),
            "a later order source does not raise T2's searchable floor"
        );
        assert_eq!(registry.earliest_notice(), Some(UnixNanos::from(80)));
        assert_eq!(
            registry.position_source_time(instrument),
            Some(UnixNanos::from(500))
        );
    }

    /// A time held only by the summary expires when that summary is consumed.
    /// A later notice does not inherit it, and retirement cannot put it back.
    /// Design:117.
    #[test]
    fn consumed_summary_expires_a_time_no_notice_owns() {
        let mut registry = FillRegistry::new();
        let instrument = InstrumentId::from("POS.KALSHI");
        let (trade, version) = noticed(&mut registry, "T1", 100);
        let client = ClientOrderId::from("A");
        registry.observe_bound(
            client,
            trade,
            UnixNanos::from(100),
            true,
            None,
            Some(instrument),
        );
        assert!(registry.record_positive(
            client,
            trade,
            ProofSource::CacheReceipt,
            UnixNanos::from(100),
            true,
        ));
        registry.note_execution_time(instrument, UnixNanos::from(6_000));
        registry.seed_test_notice(trade, version, UnixNanos::from(200));
        assert!(registry.notices().get(&trade).is_none());
        assert_eq!(
            registry.coverage_time(instrument),
            Some(UnixNanos::from(6_000))
        );

        let (later, _) = noticed(&mut registry, "T2", 332);
        registry.note_execution_time(instrument, UnixNanos::from(332));
        assert_eq!(
            registry.notices()[&later].contributed,
            Some(UnixNanos::from(332)),
            "a live notice records the new order, not the summary's 06:00"
        );
        registry.consume_position_summaries(&[instrument]);
        assert!(registry.coverage_time(instrument).is_none());
        assert!(registry.notices().contains_key(&later));
        assert_eq!(
            registry.position_source_time(instrument),
            Some(UnixNanos::from(332)),
            "clearing the summary leaves only the notice's own contribution"
        );

        registry.notices_mut().remove(&later);
        assert!(
            registry.position_source_time(instrument).is_none(),
            "once no notice or summary owns the time, it is gone"
        );
        let (replay, replay_version) = noticed(&mut registry, "T3", 332);
        registry.observe_bound(
            client,
            replay,
            UnixNanos::from(332),
            true,
            None,
            Some(instrument),
        );
        assert!(registry.record_positive(
            client,
            replay,
            ProofSource::CacheReceipt,
            UnixNanos::from(332),
            true
        ));
        registry.note_execution_time(instrument, UnixNanos::from(332));
        registry.seed_test_notice(replay, replay_version, UnixNanos::from(332));
        assert_eq!(
            registry.coverage_time(instrument),
            Some(UnixNanos::from(332)),
            "the new notice's own evidence does not restore the consumed 06:00"
        );
    }

    /// Consuming the summary before any later notice exists drops 06:00.
    /// The next notice records only its own order time. Design:117.
    #[test]
    fn consume_position_summary_drops_a_time_before_a_later_notice() {
        let mut registry = FillRegistry::new();
        let instrument = InstrumentId::from("POS.KALSHI");
        let (trade, version) = noticed(&mut registry, "T1", 100);
        let client = ClientOrderId::from("A");
        registry.observe_bound(
            client,
            trade,
            UnixNanos::from(100),
            true,
            None,
            Some(instrument),
        );
        assert!(registry.record_positive(
            client,
            trade,
            ProofSource::CacheReceipt,
            UnixNanos::from(100),
            true,
        ));
        registry.note_execution_time(instrument, UnixNanos::from(6_000));
        registry.seed_test_notice(trade, version, UnixNanos::from(200));
        assert_eq!(
            registry.coverage_time(instrument),
            Some(UnixNanos::from(6_000))
        );
        registry.consume_position_summaries(&[instrument]);
        assert!(
            registry.position_source_time(instrument).is_none(),
            "the spent summary is not readable after it is consumed"
        );
        let (replay, replay_version) = noticed(&mut registry, "T3", 332);
        registry.observe_bound(
            client,
            replay,
            UnixNanos::from(332),
            true,
            None,
            Some(instrument),
        );
        assert!(registry.record_positive(
            client,
            replay,
            ProofSource::CacheReceipt,
            UnixNanos::from(332),
            true
        ));
        registry.note_execution_time(instrument, UnixNanos::from(332));
        registry.seed_test_notice(replay, replay_version, UnixNanos::from(332));
        assert_eq!(
            registry.coverage_time(instrument),
            Some(UnixNanos::from(332)),
            "retirement of the later notice does not restore 06:00"
        );
    }

    /// A publication that omits the fee does not invent one. A candidate fee,
    /// including zero, cannot become the expectation or clear the objection.
    /// A later scoped page with the same non-fee identity can supply the fee.
    #[test]
    fn faultgate2_unpriced_publication_rejects_a_candidate_fee() {
        let mut registry = FillRegistry::new();
        let client = ClientOrderId::from("A");
        let trade = TradeId::from("T");
        let priced = sample_terms(1_792_207_890_000_000_000);
        let fill = sample_publication(client, trade, priced, None);
        assert!(registry.record_publication(&fill));
        assert!(registry.verification_is_due(client, trade));
        assert!(!registry.application_proved(client, trade));

        let mut zero = priced;
        zero.commission =
            Money::from_decimal_exact(rust_decimal::Decimal::ZERO, Currency::USD()).expect("zero");
        registry.observe_candidate(client, trade, zero);
        assert!(!registry.source_agrees(client, trade, zero));
        assert!(registry.objection_for(client, trade) > 0);
        assert_eq!(registry.expectation(client, trade), None);
        assert!(!registry.application_proved(client, trade));

        let mut other = priced;
        other.quantity = Quantity::from("1");
        registry.observe_candidate(client, trade, other);
        assert_eq!(
            registry.expectation(client, trade),
            None,
            "a disagreeing candidate does not become the first expectation"
        );

        registry.retain_rest("T", "T", "KX", "V", priced.ts_event, Some(priced));
        registry.observe_bound(
            client,
            trade,
            priced.ts_event,
            true,
            Some(priced.venue_order_id),
            Some(priced.instrument_id),
        );
        assert_eq!(registry.expectation(client, trade), Some(priced));
        assert!(registry.verification_is_due(client, trade));
        let zero_net = rust_decimal::Decimal::ZERO;
        assert!(
            registry.resolves_disagreement(
                client,
                trade,
                priced,
                u64::MAX,
                Some(zero_net),
                zero_net
            ),
            "the scoped fee is known, and the candidate objection can discharge"
        );
        assert!(
            !registry.application_proved(client, trade),
            "discharge, not the scoped page, is what removes the candidate objection"
        );
        assert!(
            !registry.resolves_disagreement(client, trade, priced, u64::MAX, None, zero_net),
            "an omitted opening still cannot discharge"
        );
    }
}
