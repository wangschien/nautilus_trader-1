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
    enums::OrderSide,
    events::{OrderEventAny, OrderFilled},
    identifiers::{AccountId, ClientOrderId, InstrumentId, TradeId, VenueOrderId},
    orders::{Order, OrderAny},
    types::{Currency, Money, Price, Quantity},
};
use rust_decimal::Decimal;

/// Worker wake. `true` asks the worker to finish the retained pass without a new REST read.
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
    pub venue_order_id: VenueOrderId,
    pub instrument_id: InstrumentId,
    /// Venue execution instant from the validated `FillReport.ts_event`.
    ///
    /// Compared with the retained `OrderFilled.ts_event`. Not `ts_init`, an order
    /// update, a notice floor, a position summary, or an account time.
    pub ts_event: UnixNanos,
}

impl FillTerms {
    pub(super) fn from_event(fill: &nautilus_model::events::OrderFilled) -> Option<Self> {
        (fill.currency == Currency::USD()).then_some(())?;
        let commission = fill.commission?;
        (commission.currency == Currency::USD()).then_some(())?;
        Some(Self {
            side: fill.order_side,
            quantity: fill.last_qty,
            price: fill.last_px,
            commission,
            venue_order_id: fill.venue_order_id,
            instrument_id: fill.instrument_id,
            ts_event: fill.ts_event,
        })
    }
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
    /// Supplied market ticker. Empty when the frame omitted it.
    pub ticker: String,
    pub ts_event: UnixNanos,
    pub sequence: u64,
    /// Durable identity assigned at intake. Zero means the row was never recorded.
    pub version: u64,
    /// The version a scoped collection matched. `None` until that exact version is current.
    pub covered_version: Option<u64>,
    /// The current version was matched to a scoped row. It stays until the bound key is `Accepted`.
    pub rest_covered: bool,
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
}

/// Signed contribution actually committed on this private base, or coverage
/// proved by the successful canonical seed. A bool is not this fact.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum NetEffect {
    /// The worker committed this signed quantity on the private base.
    Committed(FillTerms),
    /// The successful seed accounts for this trade.
    ///
    /// `covering` is a strictly later reconciliation-tagged correction on a
    /// position that does not contain the trade. Otherwise the seed's own
    /// event is the contribution.
    Seeded { terms: FillTerms, covering: bool },
}

impl NetEffect {
    fn terms(self) -> FillTerms {
        match self {
            Self::Committed(terms) | Self::Seeded { terms, .. } => terms,
        }
    }
}

/// A decision over a live registry row. Copy source terms across an unlock, then evaluate again.
pub(super) struct Evidence<'a> {
    row: Option<&'a BoundFill>,
    source_eligible: bool,
    #[cfg(test)]
    expectation: Option<FillTerms>,
}

/// What an incoming observation is. One merge compares it with the facts already held.
enum Incoming {
    /// Validated scoped report. May establish the first expectation.
    Scoped(FillTerms),
    /// Engine publication with a known commission.
    Published(FillTerms),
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
    OrderEffect(FillTerms),
    NetEffect(NetEffect),
}

/// Non-fee identity from a publication whose commission was absent.
///
/// A stored zero is not a stand-in. Equality here ignores the fee.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct PartialFill {
    side: OrderSide,
    quantity: Quantity,
    price: Price,
    venue_order_id: VenueOrderId,
    instrument_id: InstrumentId,
    ts_event: UnixNanos,
}

impl PartialFill {
    pub(super) fn new(
        side: OrderSide,
        quantity: Quantity,
        price: Price,
        venue_order_id: VenueOrderId,
        instrument_id: InstrumentId,
        ts_event: UnixNanos,
    ) -> Self {
        Self {
            side,
            quantity,
            price,
            venue_order_id,
            instrument_id,
            ts_event,
        }
    }

    fn agrees(self, terms: FillTerms) -> bool {
        self.side == terms.side
            && self.quantity == terms.quantity
            && self.price == terms.price
            && self.venue_order_id == terms.venue_order_id
            && self.instrument_id == terms.instrument_id
            && self.ts_event == terms.ts_event
    }
}

#[derive(Clone, Debug)]
struct BoundFill {
    state: ApplicationState,
    /// Outstanding attempt. Published to readers only after a successful enqueue.
    attempt: Option<UUID4>,
    /// Set between reservation and commit/abort. Not visible as `Pending`.
    reserved: Option<ApplicationState>,
    reserved_attempt: Option<UUID4>,
    /// Terms of the fill event actually applied on the private order.
    ///
    /// Absence means that effect is not installed. Presence is the fact, not a grant.
    order_effect: Option<FillTerms>,
    /// Signed contribution actually committed, or seed coverage. Not a grant.
    net_effect: Option<NetEffect>,
    /// Validated strategy ownership persists for the lifetime of this scoped key.
    owned: bool,
    proof: Option<ProofSource>,
    receipt_conflict: bool,
    conflicting_cache_event: Option<UUID4>,
    /// Established witnesses disagree.
    ///
    /// A later page that matches only one side cannot clear this.
    established_conflict_at: u64,
    /// Matching rejection recorded while this attempt was `Pending` and the Cache
    /// lookup was unavailable. Distinct from `verification_due`. Only the owner
    /// spends it, and only while it still names the current attempt.
    deferred_rejection: Option<UUID4>,
    /// Attempt whose readable Conflict ended negative authority. A later absence,
    /// purge, unavailable lookup, or replay of this UUID cannot decline, roll
    /// back, or retry it. A new successfully enqueued attempt is not this UUID.
    conflicted_attempt: Option<UUID4>,
    lookback: UnixNanos,
    venue_order_id: Option<VenueOrderId>,
    instrument_id: Option<InstrumentId>,
    retired_ws_version: Option<u64>,
    /// First validated scoped expectation. Distinct from the applied event.
    economics: Option<FillTerms>,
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
    /// Publication identity recorded when the fee was absent. Not a zero fee.
    partial_publication: Option<PartialFill>,
    /// The publication omitted the commission. A proposed fee, including zero, does not supply it.
    commission_unknown: bool,
}

impl BoundFill {
    fn noticed(lookback: UnixNanos, owned: bool) -> Self {
        Self {
            state: ApplicationState::Noticed,
            attempt: None,
            reserved: None,
            reserved_attempt: None,
            order_effect: None,
            net_effect: None,
            owned,
            proof: None,
            receipt_conflict: false,
            conflicting_cache_event: None,
            established_conflict_at: 0,
            deferred_rejection: None,
            conflicted_attempt: None,
            lookback,
            venue_order_id: None,
            instrument_id: None,
            retired_ws_version: None,
            economics: None,
            economics_at: 0,
            objection_at: 0,
            applied: None,
            partial_publication: None,
            commission_unknown: false,
        }
    }
}

impl Evidence<'_> {
    pub(super) fn source_eligible(&self) -> bool {
        self.source_eligible
    }

    pub(super) fn order_present(&self) -> bool {
        self.row.is_some_and(|row| row.order_effect.is_some())
    }

    pub(super) fn net_present(&self) -> bool {
        self.row.is_some_and(|row| row.net_effect.is_some())
    }

    pub(super) fn installed(&self) -> bool {
        self.source_eligible && self.order_present() && self.net_present()
    }

    /// An exact source can support repair when its collection covers the objection.
    pub(super) fn supports_repair(&self, cutoff: u64) -> bool {
        self.source_eligible
            && self.row.is_some_and(|row| {
                row.objection_at <= cutoff
                    && !row.receipt_conflict
                    && row.deferred_rejection.is_none()
            })
    }

    pub(super) fn corroborates(&self, cutoff: u64) -> bool {
        self.supports_repair(cutoff)
            && self.order_present()
            && self.net_present()
            && self
                .row
                .is_some_and(|row| row.state != ApplicationState::Declined)
    }

    pub(super) fn credits(&self) -> bool {
        self.installed() && self.row.is_some_and(|row| !row.verification_due())
    }
}

impl BoundFill {
    fn verification_due(&self) -> bool {
        self.objection_at != 0 || self.attempt_verification_due()
    }

    fn attempt_verification_due(&self) -> bool {
        self.established_conflict_at != 0
            || self.commission_unknown
            || self.receipt_conflict
            || self.deferred_rejection.is_some()
    }

    fn witnesses(&self) -> [Option<FillTerms>; 4] {
        [
            self.economics,
            self.applied,
            self.order_effect,
            self.net_effect.map(NetEffect::terms),
        ]
    }

    fn matches(&self, terms: FillTerms) -> bool {
        self.economics.is_none_or(|held| held == terms) && self.application_matches(terms)
    }

    fn application_matches(&self, terms: FillTerms) -> bool {
        self.venue_order_id
            .is_none_or(|id| id == terms.venue_order_id)
            && self
                .instrument_id
                .is_none_or(|id| id == terms.instrument_id)
            && [
                self.applied,
                self.order_effect,
                self.net_effect.map(NetEffect::terms),
            ]
            .into_iter()
            .flatten()
            .all(|held| held == terms)
            && self
                .partial_publication
                .is_none_or(|known| known.agrees(terms))
    }

    fn reading(&self, candidate: Option<FillTerms>) -> Evidence<'_> {
        let reference = candidate
            .or(self.economics)
            .or_else(|| self.witnesses().into_iter().flatten().next());
        let source_eligible = self.established_conflict_at == 0
            && !self.commission_unknown
            && reference.is_none_or(|terms| self.matches(terms));
        Evidence {
            row: Some(self),
            source_eligible,
            #[cfg(test)]
            expectation: self.economics,
        }
    }

    fn admission_blocked(&self) -> bool {
        self.owned && self.state == ApplicationState::Accepted && !self.reading(None).credits()
    }
}

/// One declined row copied under the registry guard before scratch is built.
///
/// The worker rechecks this exact attempt, terms, and installed effects before
/// installing. A later positive makes the copy stale. The bools are a snapshot
/// of effect presence. They are not a second grant.
#[derive(Clone, Copy, Debug)]
pub(super) struct RollbackCandidate {
    pub client: ClientOrderId,
    pub trade: TradeId,
    pub order_installed: bool,
    pub net_installed: bool,
    pub terms: Option<FillTerms>,
    pub attempt: Option<UUID4>,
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
    ///
    /// The flag is true when the worker should finish a retained pass instead of reading REST.
    pub(super) fn set_wake(&mut self, wake: Arc<dyn Fn(bool) + Send + Sync>) {
        self.wake = Some(Wake(wake));
    }

    fn wake(&self, application: bool) {
        if let Some(wake) = &self.wake {
            wake.0(application);
        }
    }

    /// A guard released outside the worker. Re-check the retained pass; do not read REST yet.
    pub(super) fn wake_application(&self) {
        self.wake(true);
    }

    pub(super) fn notices(&self) -> &HashMap<TradeId, FillNotice> {
        &self.notices
    }

    pub(super) fn notices_mut(&mut self) -> &mut HashMap<TradeId, FillNotice> {
        &mut self.notices
    }

    #[cfg(test)]
    pub(super) fn state(&self, client: ClientOrderId, trade: TradeId) -> Option<ApplicationState> {
        self.bound.get(&(client, trade)).map(|row| row.state)
    }

    /// Outstanding attempt recorded with the send. Design:144, proof contract.
    #[cfg(test)]
    pub(super) fn attempt_id(&self, client: ClientOrderId, trade: TradeId) -> Option<UUID4> {
        self.bound.get(&(client, trade)).and_then(|row| row.attempt)
    }

    /// In-progress reservation state. Empty once the send commits or aborts.
    #[cfg(test)]
    pub(super) fn reserved_of(
        &self,
        client: ClientOrderId,
        trade: TradeId,
    ) -> Option<ApplicationState> {
        self.bound
            .get(&(client, trade))
            .and_then(|row| row.reserved)
    }

    /// In-progress reservation attempt. A historical attempt does not fill this.
    #[cfg(test)]
    pub(super) fn reserved_attempt_of(
        &self,
        client: ClientOrderId,
        trade: TradeId,
    ) -> Option<UUID4> {
        self.bound
            .get(&(client, trade))
            .and_then(|row| row.reserved_attempt)
    }

    /// Publication or exact Cache receipt. A private send is not a proof. Design:144.
    #[cfg(test)]
    pub(super) fn proof_of(&self, client: ClientOrderId, trade: TradeId) -> Option<ProofSource> {
        self.bound.get(&(client, trade)).and_then(|row| row.proof)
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
            .and_then(|row| row.deferred_rejection)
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
            .and_then(|row| row.conflicted_attempt)
    }

    /// Client orders the hydration loop visited, in visit order.
    #[cfg(test)]
    pub(super) fn hydrated_clients(&self) -> &[ClientOrderId] {
        &self.hydrated_orders
    }

    /// Physical inclusion for every bound key. The rollback snapshot reads these
    /// after the registry guard is released. They are not a grant.
    #[cfg(test)]
    pub(super) fn inclusion_flags(&self) -> Vec<(ClientOrderId, TradeId, bool, bool)> {
        let mut flags: Vec<_> = self
            .bound
            .iter()
            .map(|((client, trade), row)| {
                (
                    *client,
                    *trade,
                    row.order_effect.is_some(),
                    row.net_effect.is_some(),
                )
            })
            .collect();
        flags.sort_by(|left, right| {
            left.0
                .to_string()
                .cmp(&right.0.to_string())
                .then_with(|| left.1.to_string().cmp(&right.1.to_string()))
        });
        flags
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
                (*id == client && row.state == ApplicationState::Accepted).then_some(*trade)
            })
            .collect();
        trades.sort();
        trades
    }

    /// True when the private order already carries this fill.
    ///
    /// The private order already contains this fill.
    #[cfg(test)]
    pub(super) fn is_order_included(&self, client: ClientOrderId, trade: TradeId) -> bool {
        self.evaluate(client, trade, None).order_present()
    }

    /// The private signed net already contains this fill, or the seed accounts for it.
    ///
    /// Production reads this through `evaluate`. The direct accessor is for tests.
    #[cfg(test)]
    pub(super) fn is_net_included(&self, client: ClientOrderId, trade: TradeId) -> bool {
        self.evaluate(client, trade, None).net_present()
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

    /// Pure reading for this key and optional candidate. The caller must still hold the guard.
    pub(super) fn evaluate(
        &self,
        client: ClientOrderId,
        trade: TradeId,
        candidate: Option<FillTerms>,
    ) -> Evidence<'_> {
        if let Some(row) = self.bound.get(&(client, trade)) {
            return row.reading(candidate);
        }
        let intake = candidate.and_then(|terms| {
            self.rest
                .get(&trade)
                .filter(|intake| intake.matches(client, terms.venue_order_id, terms.instrument_id))
        });
        let expectation = intake.and_then(|intake| intake.terms);
        Evidence {
            row: None,
            source_eligible: expectation.is_none_or(|held| Some(held) == candidate),
            #[cfg(test)]
            expectation,
        }
    }

    /// Record the source before any filter can discard it.
    pub(super) fn observe_candidate(
        &mut self,
        client: ClientOrderId,
        trade: TradeId,
        terms: FillTerms,
    ) -> Evidence<'_> {
        self.integrate(client, trade, Incoming::Candidate(terms));
        self.evaluate(client, trade, Some(terms))
    }

    /// Record a publication. `terms` is `None` when the event omitted the commission.
    ///
    /// `bare` is the non-fee identity. It is kept only for that omission. The
    /// publication does not become the scoped expectation, and a disagreement
    /// revokes admission before the caller unlocks. A zero fee is not invented.
    pub(super) fn merge_publication(
        &mut self,
        client: ClientOrderId,
        trade: TradeId,
        terms: Option<FillTerms>,
        bare: PartialFill,
        owned: bool,
    ) {
        let ts = terms.map(|terms| terms.ts_event).unwrap_or(bare.ts_event);
        let wake = self.bind_evidence(
            client,
            trade,
            ts,
            owned,
            Some(bare.venue_order_id),
            Some(bare.instrument_id),
        );
        let incoming = match terms {
            Some(terms) => Incoming::Published(terms),
            None => Incoming::PublishedUnpriced(bare),
        };
        self.integrate(client, trade, incoming);
        // The publication records application under this same guard. An exact fill
        // with both effects already covered introduces no live debt on acceptance.
        if let Some(application) = wake
            && !self.evaluate(client, trade, terms).credits()
        {
            self.revoke_ready(application);
        }
    }

    /// Record the fill event actually applied to the private order. This is not a grant.
    pub(super) fn install_order_effect(
        &mut self,
        client: ClientOrderId,
        trade: TradeId,
        terms: FillTerms,
    ) {
        self.integrate(client, trade, Incoming::OrderEffect(terms));
    }

    /// Record the signed contribution actually committed on this base. This is not a grant.
    pub(super) fn install_net_effect(
        &mut self,
        client: ClientOrderId,
        trade: TradeId,
        effect: NetEffect,
    ) {
        self.integrate(client, trade, Incoming::NetEffect(effect));
    }

    /// A successful replacement seed supersedes every contribution on the old net.
    pub(super) fn replace_net_base(&mut self) {
        let mut revoke = false;
        for row in self.bound.values_mut() {
            let had_net = row.net_effect.take().is_some();
            revoke |= had_net && row.owned && row.state == ApplicationState::Accepted;
        }
        if revoke {
            self.revoke_ready(true);
        }
    }

    /// Compares every observation before merging it. Moving intake uses the original
    /// occurrence, so adopting or rechecking a copy cannot renew an objection.
    fn integrate(&mut self, client: ClientOrderId, trade: TradeId, incoming: Incoming) {
        let (venue, instrument) = match incoming {
            Incoming::Scoped(terms)
            | Incoming::Published(terms)
            | Incoming::Candidate(terms)
            | Incoming::OrderEffect(terms) => (terms.venue_order_id, terms.instrument_id),
            Incoming::NetEffect(effect) => {
                let terms = effect.terms();
                (terms.venue_order_id, terms.instrument_id)
            }
            Incoming::PublishedUnpriced(terms) | Incoming::Cached { bare: terms, .. } => {
                (terms.venue_order_id, terms.instrument_id)
            }
        };
        if let Some(row) = self.bound.get_mut(&(client, trade)) {
            row.venue_order_id.get_or_insert(venue);
            row.instrument_id.get_or_insert(instrument);
        }
        self.adopt_intake(trade);

        let at = self.occurrence.fetch_add(1, Ordering::AcqRel) + 1;
        let Some(row) = self.bound.get_mut(&(client, trade)) else {
            return;
        };
        let was_blocked = row.admission_blocked();
        let previous_conflict = row.established_conflict_at;
        let previous_objection = row.objection_at;
        let was_unpriced = row.commission_unknown;

        match incoming {
            Incoming::Scoped(terms) => Self::merge_scoped(row, terms, at),
            Incoming::Candidate(terms) => {
                row.lookback = tighten_lookback(row.lookback, terms.ts_event);
                if row.reading(Some(terms)).source_eligible {
                    compare_terms(
                        &mut row.economics,
                        &mut row.economics_at,
                        &mut row.objection_at,
                        terms,
                        at,
                    );
                } else if !row.matches(terms) || row.commission_unknown {
                    row.objection_at = at;
                }
            }
            Incoming::Published(terms) => {
                row.lookback = tighten_lookback(row.lookback, terms.ts_event);
                Self::compare_witness(row, terms, at);
                row.applied.get_or_insert(terms);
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
                        .any(|held| !known.agrees(held))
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
                let agrees = terms.map_or_else(
                    || {
                        row.venue_order_id == Some(bare.venue_order_id)
                            && row.instrument_id == Some(bare.instrument_id)
                            && row.partial_publication.is_none_or(|held| held == bare)
                            && row
                                .witnesses()
                                .into_iter()
                                .flatten()
                                .all(|held| bare.agrees(held))
                    },
                    |terms| row.matches(terms),
                );
                if !agrees {
                    if row.conflicting_cache_event != Some(event_id) {
                        row.established_conflict_at = at;
                        row.conflicting_cache_event = Some(event_id);
                    }
                } else if let Some(terms) = terms {
                    if row.established_conflict_at == 0 {
                        row.commission_unknown = false;
                        if hydrate {
                            compare_terms(
                                &mut row.economics,
                                &mut row.economics_at,
                                &mut row.objection_at,
                                terms,
                                at,
                            );
                        }
                    }
                } else {
                    row.partial_publication.get_or_insert(bare);
                    row.commission_unknown |= row.applied.is_none() && row.economics.is_none();
                }
            }
            Incoming::OrderEffect(terms) => {
                Self::compare_witness(row, terms, at);
                row.order_effect = Some(terms);
            }
            Incoming::NetEffect(effect) => {
                let terms = effect.terms();
                Self::compare_witness(row, terms, at);
                if row
                    .net_effect
                    .is_none_or(|previous| previous.terms() != terms)
                {
                    row.net_effect = Some(effect);
                }
            }
        }

        if row.owned
            && (row.objection_at != previous_objection
                || row.established_conflict_at != previous_conflict
                || row.commission_unknown && !was_unpriced
                || !was_blocked && row.admission_blocked())
        {
            // A conflicting retained receipt needs venue work, including when
            // it was found while verifying a decline. No application arrived.
            self.revoke_ready(!matches!(incoming, Incoming::Cached { .. }));
        }
    }

    fn compare_witness(row: &mut BoundFill, terms: FillTerms, at: u64) {
        if !row.matches(terms) {
            row.established_conflict_at = row.established_conflict_at.max(at);
        }
    }

    fn merge_scoped(row: &mut BoundFill, terms: FillTerms, at: u64) {
        row.lookback = tighten_lookback(row.lookback, terms.ts_event);
        // Intake may predate the bound expectation. Its occurrence survives adoption.
        let earlier = row.economics.is_some() && at < row.economics_at;
        if !row.application_matches(terms) {
            if !earlier {
                row.objection_at = row.objection_at.max(at);
                return;
            }
            row.established_conflict_at = row.established_conflict_at.max(row.economics_at);
        } else if row.established_conflict_at == 0
            && (earlier || row.economics.is_none_or(|held| held == terms))
        {
            row.commission_unknown = false;
        }
        compare_terms(
            &mut row.economics,
            &mut row.economics_at,
            &mut row.objection_at,
            terms,
            at,
        );
    }

    /// The installed effects already satisfy the one credit rule for this key.
    #[cfg(test)]
    pub(super) fn credits_installed(&self, client: ClientOrderId, trade: TradeId) -> bool {
        self.evaluate(client, trade, None).credits()
    }

    fn has_bound_debt(row: &BoundFill) -> bool {
        row.owned && (row.state != ApplicationState::Accepted || row.admission_blocked())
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

    /// Drop exact sources from the previous pass. The next read records its own.
    pub(super) fn bound_instrument(
        &self,
        client: ClientOrderId,
        trade: TradeId,
    ) -> Option<InstrumentId> {
        self.bound
            .get(&(client, trade))
            .and_then(|row| row.instrument_id)
    }

    /// A candidate objection this collection may clear at a successful finish.
    ///
    /// The objection must be the latest one at or before `cutoff`, the established
    /// witnesses must still agree, and both installed effects must already match.
    /// `reported_net` is the explicit venue net for this row's instrument. `None`
    /// is an omitted row and cannot clear, even when `installed_net` is zero.
    /// An established dispute, a decline, or a missing effect cannot be cleared here.
    pub(super) fn can_discharge(
        &self,
        client: ClientOrderId,
        trade: TradeId,
        terms: FillTerms,
        cutoff: u64,
        reported_net: Option<Decimal>,
        installed_net: Decimal,
    ) -> bool {
        let Some(row) = self.bound.get(&(client, trade)) else {
            return false;
        };
        row.owned
            && row.state == ApplicationState::Accepted
            && row.objection_at > 0
            && row.objection_at <= cutoff
            && row.conflicted_attempt.is_none()
            && row.deferred_rejection.is_none()
            && self
                .evaluate(client, trade, Some(terms))
                .corroborates(cutoff)
            && reported_net.is_some_and(|reported| reported == installed_net)
    }

    /// Clear one candidate objection. Returns false when [`Self::can_discharge`] is false.
    ///
    /// This is the only production clearer. The caller is the successful finish arm.
    /// The opening pair is the same one the caller used to build the clear set.
    pub(super) fn discharge_candidate(
        &mut self,
        client: ClientOrderId,
        trade: TradeId,
        terms: FillTerms,
        cutoff: u64,
        reported_net: Option<Decimal>,
        installed_net: Decimal,
    ) -> bool {
        if !self.can_discharge(client, trade, terms, cutoff, reported_net, installed_net) {
            return false;
        }
        let Some(row) = self.bound.get_mut(&(client, trade)) else {
            return false;
        };
        row.objection_at = 0;
        true
    }

    /// Classifies every live obligation for the worker's current decision.
    pub(super) fn finish_debt(&self, clear: &HashSet<(ClientOrderId, TradeId)>) -> (bool, bool) {
        let mut needs_venue =
            self.identity_conflict || !self.rest.is_empty() || self.has_uncovered_notice();
        let mut waiting = false;
        for (key, row) in self.bound.iter().filter(|(_, row)| row.owned) {
            if clear.contains(key) {
                waiting |= row.reserved.is_some();
                continue;
            }
            needs_venue |= matches!(
                row.state,
                ApplicationState::Noticed | ApplicationState::Declined
            ) || row.verification_due()
                || row.admission_blocked();
            waiting |= row.state != ApplicationState::Accepted || row.reserved.is_some();
        }
        (needs_venue, waiting)
    }

    /// Declined attempts whose effects are already gone. A pass freezes this before it reads.
    pub(super) fn retry_predecessor_ids(&self) -> HashSet<(ClientOrderId, TradeId, UUID4)> {
        self.bound
            .iter()
            .filter_map(|((client, trade), row)| {
                if row.state == ApplicationState::Declined
                    && row.order_effect.is_none()
                    && !matches!(row.net_effect, Some(NetEffect::Committed(_)))
                    && !row.attempt_verification_due()
                    && row.conflicted_attempt.is_none()
                    && row.proof.is_none()
                    && row.deferred_rejection.is_none()
                    && row.reserved.is_none()
                {
                    row.attempt.map(|attempt| (*client, *trade, attempt))
                } else {
                    None
                }
            })
            .collect()
    }

    /// Scoped child debt. Pending delivery can still have installed effects.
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

    /// Declined rows whose provisional order or net effect is still installed.
    pub(super) fn declined_provisional(&self) -> Vec<(ClientOrderId, TradeId, bool, bool)> {
        self.bound
            .iter()
            .filter(|(_, row)| {
                row.state == ApplicationState::Declined
                    && (row.order_effect.is_some()
                        || matches!(row.net_effect, Some(NetEffect::Committed(_))))
                    && !row.attempt_verification_due()
            })
            .map(|((client, trade), row)| {
                (
                    *client,
                    *trade,
                    row.order_effect.is_some(),
                    matches!(row.net_effect, Some(NetEffect::Committed(_))),
                )
            })
            .collect()
    }

    /// Verified declined rows with installed effects. A copy authorizes no write.
    pub(super) fn rollback_candidates(&self) -> Vec<RollbackCandidate> {
        self.declined_provisional()
            .into_iter()
            .filter_map(|(client, trade, order_installed, net_installed)| {
                let row = self.bound.get(&(client, trade))?;
                Some(RollbackCandidate {
                    client,
                    trade,
                    order_installed,
                    net_installed,
                    terms: row
                        .economics
                        .or(row.order_effect)
                        .or(row.net_effect.map(NetEffect::terms)),
                    attempt: row.attempt,
                })
            })
            .collect()
    }

    /// The copied row is still the same declined attempt with the same installed effects.
    pub(super) fn candidate_still_current(&self, candidate: &RollbackCandidate) -> bool {
        self.bound
            .get(&(candidate.client, candidate.trade))
            .is_some_and(|row| {
                row.state == ApplicationState::Declined
                    && !row.attempt_verification_due()
                    && row.order_effect.is_some() == candidate.order_installed
                    && matches!(row.net_effect, Some(NetEffect::Committed(_)))
                        == candidate.net_installed
                    && row
                        .economics
                        .or(row.order_effect)
                        .or(row.net_effect.map(NetEffect::terms))
                        == candidate.terms
                    && row.attempt == candidate.attempt
                    && (row.order_effect.is_some() || row.net_effect.is_some())
            })
    }

    /// Clears installed effects after the order, net, and hold were rebuilt together.
    pub(super) fn commit_rollback(&mut self, client: ClientOrderId, trade: TradeId) {
        if let Some(row) = self.bound.get_mut(&(client, trade))
            && row.state == ApplicationState::Declined
        {
            row.order_effect = None;
            if matches!(row.net_effect, Some(NetEffect::Committed(_))) {
                row.net_effect = None;
            }
        }
    }

    pub(super) fn has_identity_conflict(&self) -> bool {
        self.identity_conflict
    }

    pub(super) fn has_uncovered_notice(&self) -> bool {
        self.notices.values().any(|notice| !notice.rest_covered)
    }

    /// Unresolved fill instruments. Settlement reads this instead of `SettlementBarrier.reports`.
    ///
    /// Design:592, root 3.
    pub(super) fn open_fill_instruments(&self) -> HashSet<InstrumentId> {
        let mut ids = HashSet::new();
        for notice in self.notices.values().filter(|notice| !notice.rest_covered) {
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
            if Self::has_bound_debt(row) {
                ids.extend(row.instrument_id);
                ids.extend(
                    row.witnesses()
                        .into_iter()
                        .flatten()
                        .map(|terms| terms.instrument_id),
                );
                ids.extend(row.partial_publication.map(|terms| terms.instrument_id));
            }
        }
        ids
    }

    /// A fill obligation still pins the recovery window. Design:592, Design:68.
    ///
    /// A missing Accepted projection is search work even after delivery debt is gone.
    pub(super) fn has_open_fill_debt(&self) -> bool {
        let (venue, application) = self.finish_debt(&HashSet::new());
        venue || application
    }

    /// Unaccepted bound rows and REST intake. These refuse to move the window forward
    /// until canonical consumption. A REST-covered notice is not this debt. Design:57, Design:68.
    pub(super) fn has_application_debt(&self) -> bool {
        !self.rest.is_empty()
            || self
                .bound
                .values()
                .any(|row| row.owned && row.state != ApplicationState::Accepted)
    }

    /// Moves intake onto exactly one matching binding. The first scoped observation,
    /// its owner, independent search floor, and latest objection travel together.
    fn adopt_intake(&mut self, trade: TradeId) {
        let Some(intake) = self.rest.get(&trade) else {
            return;
        };
        let Some(key) = self.unique_binding(trade, intake) else {
            return;
        };
        let intake = self.rest.remove(&trade).expect("matching intake");
        if let Some(trades) = self.rest_by_venue.get_mut(&intake.venue_order_id) {
            trades.remove(&trade);
            if trades.is_empty() {
                self.rest_by_venue.remove(&intake.venue_order_id);
            }
        }
        let row = self.bound.get_mut(&key).expect("unique fill binding");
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
        if row.owned
            && (row.objection_at != previous_objection
                || row.established_conflict_at != previous_conflict)
        {
            self.revoke_ready(true);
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
            intake.matches(client, row.venue_order_id?, row.instrument_id?).then_some((client, trade))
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
        self.notices
            .values()
            .filter(|notice| !notice.rest_covered)
            .map(|notice| notice.ts_event)
            .min()
    }

    pub(super) fn is_accepted(&self, client: ClientOrderId, trade: TradeId) -> bool {
        self.bound
            .get(&(client, trade))
            .is_some_and(|row| row.state == ApplicationState::Accepted)
    }

    /// A decline or an unverified receipt needs a fresh venue read.
    ///
    /// An in-flight `Pending` delivery does not: the owner outcome finishes the retained pass.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(super) fn has_retry_obligation(&self) -> bool {
        self.bound.values().any(|row| {
            row.owned && (row.state == ApplicationState::Declined || row.verification_due())
        })
    }

    /// Owned fills that still block `can_complete`. External report rows do not.
    pub(super) fn has_unresolved_owned(&self) -> bool {
        self.bound.values().any(|row| {
            row.owned
                && (row.state != ApplicationState::Accepted
                    || row.verification_due()
                    || row.reserved.is_some())
        })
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
        self.adopt_intake(trade);
        wake
    }

    fn promotion_wake(row: &BoundFill, promoted: bool) -> Option<bool> {
        (promoted && Self::has_bound_debt(row)).then(|| {
            row.state != ApplicationState::Declined
                && !row.verification_due()
                && !row.admission_blocked()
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
        self.retain_intake(trade, None, ticker, venue_order_id, ts_event, terms);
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
        let mut owners = intake_owner.into_iter().chain(bound_owners.filter(|&id| bound_owner(id)));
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
        let intake = self.rest.entry(trade).or_insert_with(|| RestIntake {
            ticker: ticker.to_owned(),
            venue_order_id: venue_order_id.to_owned(),
            ts_event,
            terms: None,
            observed_at: 0,
            client: None,
            objection_at: 0,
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
        self.rest_by_venue.entry(intake.venue_order_id.clone()).or_default().insert(trade);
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
        if bound.is_some_and(|key| {
            terms.is_some() || self.bound[&key].state == ApplicationState::Accepted
        }) {
            self.adopt_intake(trade);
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
    pub(super) fn record_ws_notice(
        &mut self,
        trade: TradeId,
        mut notice: FillNotice,
    ) -> anyhow::Result<Option<u64>> {
        let conflicts = |order, instrument| {
            notice.order.zip(order).is_some_and(|(a, b)| a != b)
                || notice
                    .instrument
                    .zip(instrument)
                    .is_some_and(|(a, b)| a != b)
        };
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
                row.rest_covered = false;
                row.covered_version = None;
            }
            anyhow::bail!("private fill notification identities disagree");
        }

        if let Some(existing) = existing {
            let strengthened = (existing.order.is_none() && notice.order.is_some())
                || (existing.instrument.is_none() && notice.instrument.is_some())
                || (existing.malformed_order && !notice.malformed_order);
            if !strengthened && (!notice.malformed_order || existing.malformed_order) {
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
        } else if retired && !notice.malformed_order {
            return Ok(None);
        }

        let version = self.next_notice_version();
        notice.version = version;
        notice.covered_version = None;
        notice.rest_covered = false;
        self.notices.insert(trade, notice);
        Ok(Some(version))
    }

    /// Declined attempt still eligible for one local retry. Not an initial send.
    ///
    /// The caller rechecks the collecting worker, session, epoch, and mapped source
    /// before this query. Economics must still be the rejected attempt's terms.
    pub(super) fn declined_attempt(&self, client: ClientOrderId, trade: TradeId) -> Option<UUID4> {
        let row = self.bound.get(&(client, trade))?;
        if row.state == ApplicationState::Declined {
            row.attempt
        } else {
            None
        }
    }

    /// `Declined` predecessor whose effects are gone and whose negative is still unspent.
    ///
    /// Verification, Conflict, proof, a reservation, or installed effects refuse the retry.
    /// An `Accepted` row is not ready: the positive suppresses the send elsewhere.
    pub(super) fn declined_retry_ready(
        &self,
        client: ClientOrderId,
        trade: TradeId,
        attempt: UUID4,
        terms: FillTerms,
    ) -> bool {
        let Some(row) = self.bound.get(&(client, trade)) else {
            return false;
        };
        row.state == ApplicationState::Declined
            && row.attempt == Some(attempt)
            && !row.attempt_verification_due()
            && row.conflicted_attempt.is_none()
            && row.proof.is_none()
            && row.deferred_rejection.is_none()
            && row.reserved.is_none()
            && row.order_effect.is_none()
            && row.net_effect.is_none()
            && self.evaluate(client, trade, Some(terms)).source_eligible
            && self.expectation(client, trade) == Some(terms)
    }

    /// Worker: reserve `Pending` without publishing it. Returns false when a positive or an
    /// outstanding send already owns the key, so the caller must not enqueue another copy.
    pub(super) fn begin_send(
        &mut self,
        client: ClientOrderId,
        trade: TradeId,
        event_id: UUID4,
    ) -> bool {
        let Some(row) = self.bound.get_mut(&(client, trade)) else {
            return false;
        };
        if row.state == ApplicationState::Accepted
            || (row.verification_due() && row.proof.is_some())
        {
            return false;
        }
        // A conflicting observation is evidence. It is not permission to offer.
        if row.established_conflict_at != 0 {
            return false;
        }
        // A Declined retry needs a clear predecessor. Verification without proof,
        // Conflict, or effects still installed are not a reservation.
        if row.state == ApplicationState::Declined
            && (row.attempt_verification_due()
                || row.conflicted_attempt.is_some()
                || row.proof.is_some()
                || row.deferred_rejection.is_some()
                || row.order_effect.is_some()
                || row.net_effect.is_some())
        {
            return false;
        }
        if row.state == ApplicationState::Pending || row.reserved.is_some() {
            return false;
        }
        if !matches!(
            row.state,
            ApplicationState::Noticed | ApplicationState::Declined
        ) {
            return false;
        }
        row.reserved = Some(row.state);
        row.reserved_attempt = Some(event_id);
        true
    }

    /// Worker: publish `Pending` after `try_send_order_event` accepted the event.
    ///
    /// Called in the same critical section as the reservation and the send. Design:42, Design:56.
    /// A positive that already owns the key is not demoted to `Pending`.
    pub(super) fn commit_send(&mut self, client: ClientOrderId, trade: TradeId) -> bool {
        let Some(row) = self.bound.get_mut(&(client, trade)) else {
            return false;
        };
        if row.state == ApplicationState::Accepted || row.reserved.is_none() {
            row.reserved = None;
            row.reserved_attempt = None;
            return false;
        }
        row.attempt = row.reserved_attempt.take();
        row.reserved = None;
        // Successful supersession resets this attempt's rejection evidence only.
        row.deferred_rejection = None;
        row.conflicted_attempt = None;
        row.state = ApplicationState::Pending;
        true
    }

    /// Worker: channel rejection restores the exact predecessor. No private effect is installed.
    ///
    /// Design:42. Inclusion from an earlier successful send is left for the decline rollback.
    pub(super) fn abort_send(&mut self, client: ClientOrderId, trade: TradeId) {
        let Some(row) = self.bound.get_mut(&(client, trade)) else {
            return;
        };
        if let Some(previous) = row.reserved.take() {
            row.state = previous;
        }
        row.reserved_attempt = None;
    }

    /// Owner thread: record a scoped positive. Duplicate positives leave `Accepted` in place.
    ///
    /// Scoped publication and Cache observations merge attribution before recording application.
    /// The first applied proof of an owned row wakes the retained pass. A new proof closes
    /// admission when the accepted row still owes evidence or either private effect.
    pub(super) fn record_positive(
        &mut self,
        client: ClientOrderId,
        trade: TradeId,
        source: ProofSource,
        lookback: UnixNanos,
        owned_if_new: bool,
    ) -> bool {
        self.index_binding(client, trade);
        self.adopt_intake(trade);
        let (already, owned, was_blocked, blocked) = {
            let row = self
                .bound
                .entry((client, trade))
                .or_insert_with(|| BoundFill::noticed(lookback, owned_if_new));
            let already = row.state == ApplicationState::Accepted;
            let owned = row.owned;
            let was_blocked = row.admission_blocked();
            row.state = ApplicationState::Accepted;
            row.proof = Some(source);
            row.attempt = None;
            row.reserved = None;
            row.reserved_attempt = None;
            row.receipt_conflict = false;
            row.deferred_rejection = None;
            row.conflicted_attempt = None;
            row.lookback = tighten_lookback(row.lookback, lookback);
            (already, owned, was_blocked, row.admission_blocked())
        };
        if !was_blocked && blocked {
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

        let verified_missing = {
            let Some(row) = self.bound.get_mut(&(client, trade)) else {
                return false;
            };
            if row.state == ApplicationState::Accepted {
                return false;
            }
            if row.attempt != Some(event_id) || row.state != ApplicationState::Pending {
                return false;
            }
            // This attempt's Conflict already ended its negative authority. A later
            // absence, unavailable lookup, or replay cannot decline or re-arm it.
            if row.conflicted_attempt == Some(event_id) {
                row.deferred_rejection = None;
                row.receipt_conflict = true;
                return true;
            }
            if !Self::binding_agrees(row, venue_order_id, instrument_id) {
                return false;
            }

            match lookup {
                CacheLookup::Exact => false,
                CacheLookup::Conflict => {
                    // A conflicting receipt ends deferred absence authority. It does not
                    // decline, roll back, or retry. The key stays unresolved.
                    row.conflicted_attempt = Some(event_id);
                    row.deferred_rejection = None;
                    row.receipt_conflict = true;
                    self.wake(false);
                    false
                }
                CacheLookup::Unavailable => {
                    // Only this arm creates deferred negative evidence: the attempt is
                    // Pending and the Cache lookup itself failed. No fault yet.
                    row.deferred_rejection = Some(event_id);
                    row.receipt_conflict = true;
                    self.wake(false);
                    false
                }
                CacheLookup::Missing => true,
            }
        };
        if verified_missing {
            self.decline_verified(client, trade, event_id)
        } else {
            lookup != CacheLookup::Exact
        }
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
            row.deferred_rejection = None;
            row.state = ApplicationState::Declined;
            row.receipt_conflict = false;
            row.attempt = Some(event_id);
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
        &mut self, order: &OrderAny, fill: &OrderFilled, account: AccountId, hydrate: bool,
    ) {
        let lookup = self.cache_receipt(order, fill, account, hydrate);
        let (client, trade) = (order.client_order_id(), fill.trade_id);
        let Some(row) = self.bound.get_mut(&(client, trade)) else { return };
        if row.state == ApplicationState::Accepted {
            return;
        }
        if lookup == CacheLookup::Exact {
            self.record_positive(client, trade, ProofSource::CacheReceipt, fill.ts_event, false);
        } else {
            row.receipt_conflict = true;
            if row.state == ApplicationState::Pending {
                row.conflicted_attempt = row.attempt;
                row.deferred_rejection = None;
            }
        }
    }

    /// Spend a deferred rejection once, and only if it still names this attempt.
    fn spend_deferred_rejection(&mut self, client: ClientOrderId, trade: TradeId) -> bool {
        let recorded = {
            let Some(row) = self.bound.get_mut(&(client, trade)) else {
                return false;
            };
            let Some(recorded) = row.deferred_rejection else {
                return false;
            };
            if row.conflicted_attempt.is_some() {
                row.deferred_rejection = None;
                row.receipt_conflict = true;
                return false;
            }
            if row.state != ApplicationState::Pending || row.attempt != Some(recorded) {
                row.deferred_rejection = None;
                return false;
            }
            recorded
        };
        self.decline_verified(client, trade, recorded)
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
            let intake = self.rest.get(&trade).filter(|row| row.matches(client, venue, instrument));
            // A covered dispatched attempt can acquire ownership with its exact publication.
            if awaiting_publication && intake.is_none() && bound.is_some_and(|row| {
                row.state == ApplicationState::Pending && row.attempt.is_some() && row.reading(None).credits()
            }) {
                continue;
            }
            if let Some(time) = bound.map(|row| row.lookback).or(intake.map(|row| row.ts_event)) {
                self.observe_bound(client, trade, time, true, Some(venue), Some(instrument));
            }
        }
    }

    pub(super) fn observe_order(
        &mut self, client: ClientOrderId, order: Option<&OrderAny>, account: AccountId,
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
        row.owned && (row.state != ApplicationState::Accepted || row.attempt_verification_due())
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
            bare: PartialFill::new(
                fill.order_side,
                fill.last_qty,
                fill.last_px,
                fill.venue_order_id,
                fill.instrument_id,
                fill.ts_event,
            ),
            event_id: fill.event_id,
            hydrate,
        };
        self.integrate(client, trade, incoming);
    }

    fn cache_receipt(
        &mut self, order: &OrderAny, fill: &OrderFilled, account: AccountId, hydrate: bool,
    ) -> CacheLookup {
        let client = fill.client_order_id;
        let trade = fill.trade_id;
        if fill.account_id != account
            || order.client_order_id() != client
            || order.instrument_id() != fill.instrument_id
            || order.order_side() != fill.order_side
            || order.venue_order_id().is_some_and(|id| id != fill.venue_order_id)
        {
            return CacheLookup::Conflict;
        }
        let terms = FillTerms::from_event(fill);
        if hydrate || self.bound.contains_key(&(client, trade)) {
            self.observe_cache_fill(fill, terms, hydrate, !order.strategy_id().is_external());
        }
        if terms.is_some_and(|terms| {
            self.expectation(client, trade) == Some(terms)
                && self.evaluate(client, trade, Some(terms)).source_eligible()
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
                OrderEventAny::Filled(fill) if fill.trade_id == trade => Some((
                    self.cache_receipt(order, fill, declined.account_id, false),
                    fill.ts_event,
                )),
                _ => None,
            })
            .unwrap_or((CacheLookup::Missing, declined.ts_event))
    }

    pub(super) fn fill_notice_pending(&self, instrument: InstrumentId, cutoff: u64) -> bool {
        self.notices.values().any(|notice| {
            notice.sequence <= cutoff
                && !notice.rest_covered
                && notice.instrument == Some(instrument)
        })
    }

    pub(super) fn coverage_time(&self, instrument: InstrumentId) -> Option<UnixNanos> {
        self.coverage.get(&instrument).copied()
    }

    /// Order source time still owned by a live notice or the live summary.
    ///
    /// A time with neither owner has expired. Callers must not treat a missing
    /// value as an older timestamp that can skip the volume check. Design:117.
    pub(super) fn position_source_time(&self, instrument: InstrumentId) -> Option<UnixNanos> {
        let summary = self
            .coverage
            .contains_key(&instrument)
            .then(|| self.summary_source.get(&instrument).copied())
            .flatten();
        let notices = self.notice_contribution(instrument);
        match (summary, notices) {
            (Some(summary), Some(notices)) => Some(summary.max(notices)),
            (Some(summary), None) => Some(summary),
            (None, Some(notices)) => Some(notices),
            (None, None) => None,
        }
    }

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

    /// Cover matched versions, then retire when this caller cannot name the client.
    ///
    /// Production finish names the client and uses `cover_validated_for`.
    /// `version == 0` is not evidence. Unaccepted notices stay uncovered.
    #[cfg(test)]
    pub(super) fn cover_validated(
        &mut self,
        validated: &[(TradeId, u64, UnixNanos)],
        position_instruments: &[InstrumentId],
    ) {
        self.mark_covered(validated, position_instruments);
        self.retire_authorized(validated);
    }

    fn mark_covered(
        &mut self,
        validated: &[(TradeId, u64, UnixNanos)],
        position_instruments: &[InstrumentId],
    ) {
        for (trade, version, rest_ts) in validated {
            if *version == 0 {
                continue;
            }
            let instrument = {
                let Some(notice) = self.notices.get_mut(trade) else {
                    continue;
                };
                if notice.version != *version || notice.conflicting_order.is_some() {
                    continue;
                }
                notice.rest_covered = true;
                notice.covered_version = Some(*version);
                // Position-coverage summary uses the REST time. The notice keeps
                // its earlier searchable timestamp. A later partial must not lose
                // that floor when this summary moves forward.
                notice.instrument
            };
            if let Some(instrument) = instrument {
                // The REST seed stays the summary timestamp when the notice is not
                // yet Accepted and this pass does not clear the position. A later
                // order source stays on the notice and is copied onto the summary
                // so a later read can omit the order plan. Design:117.
                self.coverage
                    .entry(instrument)
                    .and_modify(|timestamp| *timestamp = (*timestamp).max(*rest_ts))
                    .or_insert(*rest_ts);
                if let Some(held) = self.notice_contribution(instrument) {
                    let slot = self.summary_source.entry(instrument).or_insert(held);
                    *slot = (*slot).max(held);
                }
            }
        }
        // Clear the position summary and the source times it owns. A surviving
        // notice keeps only the contribution recorded on itself. Retiring an
        // Accepted notice afterwards may seed the next summary from that notice.
        // `stage_notices` already consumed these when it cleared the position
        // notice. Clearing again is idempotent and still runs for a direct caller.
        // Design:117.
        self.consume_position_summaries(position_instruments);
    }

    /// Cover the same versions, then retire only the named client's Accepted key.
    pub(super) fn cover_validated_for(
        &mut self,
        validated: &[(ClientOrderId, TradeId, u64, UnixNanos)],
        position_instruments: &[InstrumentId],
    ) {
        let trades: Vec<(TradeId, u64, UnixNanos)> = validated
            .iter()
            .map(|(_, trade, version, rest_ts)| (*trade, *version, *rest_ts))
            .collect();
        self.mark_covered(&trades, position_instruments);
        self.retire_bound(validated);
    }

    /// The sole Accepted owner of `trade` whose objections are clear.
    ///
    /// Two owners are not a match. This is only the caller that cannot name a client.
    #[cfg(test)]
    fn accepted_owner(&self, trade: TradeId) -> Option<ClientOrderId> {
        let mut owners = self.bound.iter().filter_map(|((client, id), row)| {
            (*id == trade && self.row_may_retire(row)).then_some(*client)
        });
        let first = owners.next()?;
        owners.next().is_none().then_some(first)
    }

    #[cfg(test)]
    fn row_may_retire(&self, row: &BoundFill) -> bool {
        // Test fixtures can observe delivery separately from private installation.
        row.state == ApplicationState::Accepted && !row.verification_due()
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

    /// Drop coverage that this pass did not just authorize.
    ///
    /// `rest_covered` left by an earlier pass is not a source order, a lookback
    /// exemption, or a grant. The same pass's staged rows stay covered. Design:101.
    pub(super) fn restrict_coverage_to(&mut self, authorized: &[(TradeId, u64, UnixNanos)]) {
        for (trade, notice) in &mut self.notices {
            let allowed = notice.version != 0
                && authorized
                    .iter()
                    .any(|(id, version, _)| id == trade && *version == notice.version);
            if !allowed {
                notice.rest_covered = false;
                notice.covered_version = None;
            }
        }
    }

    /// A discarded, replaced, or stale pass no longer covers any notice.
    ///
    /// The next query can then see the inclusive floor. Retirement does not use
    /// the flags this clears. Design:101.
    pub(super) fn expire_coverage_authority(&mut self) {
        for notice in self.notices.values_mut() {
            notice.rest_covered = false;
            notice.covered_version = None;
        }
    }

    /// Retire versions this caller names when it cannot name the client.
    ///
    /// Production names the client and uses `retire_bound`. A version of zero,
    /// a notice this pass did not cover, or a row with an open objection stays.
    #[cfg(test)]
    pub(super) fn retire_authorized(&mut self, authorized: &[(TradeId, u64, UnixNanos)]) {
        for &(trade, version, _) in authorized {
            let Some(notice) = self.notices.get(&trade) else {
                continue;
            };
            if version != 0
                && notice.version == version
                && notice.rest_covered
                && notice.covered_version == Some(version)
                && let Some(owner) = self.accepted_owner(trade)
            {
                self.bound
                    .get_mut(&(owner, trade))
                    .unwrap()
                    .retired_ws_version = Some(version);
                self.seed_retired_notice(
                    trade,
                    notice.instrument,
                    notice.ts_event,
                    notice.contributed,
                );
            }
        }
    }

    /// Retire one Accepted key. A different order's acceptance does not match.
    pub(super) fn retire_bound(&mut self, authorized: &[(ClientOrderId, TradeId, u64, UnixNanos)]) {
        for &(client, trade, version, _) in authorized {
            let Some(notice) = self.notices.get(&trade) else {
                continue;
            };
            if version != 0
                && notice.version == version
                && notice.rest_covered
                && notice.covered_version == Some(version)
                && self.is_accepted(client, trade)
                && self.evaluate(client, trade, None).credits()
            {
                self.bound
                    .get_mut(&(client, trade))
                    .expect("accepted fill")
                    .retired_ws_version = Some(version);
                self.seed_retired_notice(
                    trade,
                    notice.instrument,
                    notice.ts_event,
                    notice.contributed,
                );
            }
        }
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
            !registry.can_discharge(client, trade, first, cutoff_before, Some(zero), zero),
            "a cutoff from before the objection cannot clear it"
        );
        registry.record_positive(
            client,
            trade,
            ProofSource::Publication,
            first.ts_event,
            true,
        );
        registry.install_order_effect(client, trade, first);
        registry.install_net_effect(client, trade, NetEffect::Committed(first));
        assert!(
            registry.verification_is_due(client, trade),
            "installing the effects still leaves the objection"
        );
        assert!(
            !registry.can_discharge(client, trade, first, u64::MAX, None, zero),
            "an omitted opening cannot clear a flat objection"
        );
        assert!(
            !registry.can_discharge(client, trade, first, u64::MAX, Some(one), zero),
            "a different explicit net cannot clear the objection"
        );
        assert!(registry.can_discharge(client, trade, first, u64::MAX, Some(zero), zero));
        assert!(registry.discharge_candidate(client, trade, first, u64::MAX, Some(zero), zero));
        assert!(!registry.verification_is_due(client, trade));
        assert!(
            !registry.discharge_candidate(client, trade, first, u64::MAX, None, zero),
            "omission cannot discharge after the effects exist"
        );
        let stale_cutoff = registry.occurrence();
        registry.observe_candidate(client, trade, later);
        assert!(
            !registry.can_discharge(client, trade, first, stale_cutoff, Some(zero), zero),
            "a renewed objection is newer than the pass that already read"
        );
        assert!(
            !registry.can_discharge(client, trade, first, u64::MAX, None, zero),
            "a renewed objection still needs an explicit opening"
        );
        assert!(registry.can_discharge(client, trade, first, u64::MAX, Some(zero), zero));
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
        registry.install_order_effect(client, trade, first);
        registry.install_net_effect(client, trade, NetEffect::Committed(first));
        let zero = Decimal::ZERO;
        assert!(!registry.can_discharge(client, trade, first, before_objection, Some(zero), zero));
        assert!(registry.can_discharge(client, trade, first, cutoff, Some(zero), zero));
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
        assert!(registry.begin_send(client, trade, attempt));
        registry.commit_send(client, trade);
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
        assert_eq!(registry.finish_debt(&HashSet::new()), (false, false));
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
        assert_eq!(registry.finish_debt(&HashSet::new()), (true, !accepted));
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
            assert_eq!(registry.finish_debt(&HashSet::new()), (false, false));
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
        assert_eq!(registry.finish_debt(&HashSet::new()), (true, true));
        assert_eq!(registry.obligation_floor(), Some(terms.ts_event));
        assert!(
            registry
                .open_fill_instruments()
                .contains(&terms.instrument_id)
        );
        assert!(!registry.verification_is_due(client, trade));
        assert!(registry.hard_trade_fault().is_none());

        assert!(registry.begin_send(client, trade, UUID4::new()));
        assert!(registry.commit_send(client, trade));
        assert_eq!(registry.finish_debt(&HashSet::new()), (false, true));
        assert!(registry.record_positive(
            client,
            trade,
            ProofSource::Publication,
            terms.ts_event,
            true
        ));
        registry.install_order_effect(client, trade, terms);
        registry.install_net_effect(client, trade, NetEffect::Committed(terms));
        ready.store(true, Ordering::Release);
        bind(&mut registry, true);
        registry.observe_candidate(client, trade, terms);
        assert_eq!(registry.finish_debt(&HashSet::new()), (false, false));
        assert_eq!(registry.obligation_floor(), None);
        assert!(ready.load(Ordering::Acquire));
    }

    use super::*;

    #[test]
    fn positive_overrides_pending_and_a_duplicate_does_not_close_again() {
        let mut registry = FillRegistry::new();
        let client = ClientOrderId::from("A");
        let trade = TradeId::from("T");
        registry.observe_bound(client, trade, UnixNanos::from(1), true, None, None);
        assert!(registry.begin_send(client, trade, UUID4::new()));
        registry.commit_send(client, trade);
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
        assert!(!registry.begin_send(client, trade, UUID4::new()));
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
        let bare = PartialFill::new(
            applied.side,
            applied.quantity,
            applied.price,
            applied.venue_order_id,
            applied.instrument_id,
            applied.ts_event,
        );
        registry.merge_publication(client, trade, Some(applied), bare, true);
        registry.record_positive(
            client,
            trade,
            ProofSource::Publication,
            applied.ts_event,
            true,
        );
        registry.install_order_effect(client, trade, applied);
        registry.install_net_effect(client, trade, NetEffect::Committed(applied));

        registry.observe_report(client, trade, contrary);
        assert!(registry.verification_is_due(client, trade));
        assert_eq!(registry.obligation_floor(), Some(applied.ts_event));
        assert_ne!(registry.expectation(client, trade), Some(contrary));
        registry.observe_report(client, trade, applied);
        let zero = Decimal::ZERO;
        assert!(registry.can_discharge(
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
        assert!(registry.begin_send(client, trade, first));
        assert!(registry.commit_send(client, trade));
        registry.install_order_effect(client, trade, exact);
        registry.install_net_effect(client, trade, NetEffect::Committed(exact));

        registry.observe_report(client, trade, earlier);
        let objection = registry.objection_for(client, trade);
        assert_eq!(
            registry.state(client, trade),
            Some(ApplicationState::Pending)
        );
        assert!(registry.rollback_candidates().is_empty());
        assert!(!registry.declined_retry_ready(client, trade, first, exact));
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
        assert!(registry.retry_predecessor_ids().is_empty());
        let [rollback] = registry.rollback_candidates().try_into().unwrap();

        registry.observe_report(client, trade, earlier);
        let latest = registry.objection_for(client, trade);
        assert!(latest > objection);
        assert!(registry.candidate_still_current(&rollback));
        registry.commit_rollback(client, trade);
        assert_eq!(registry.objection_for(client, trade), latest);
        assert_eq!(registry.obligation_floor(), Some(earlier.ts_event));
        assert_eq!(registry.expectation(client, trade), Some(exact));
        assert_eq!(
            registry.retry_predecessor_ids(),
            [(client, trade, first)].into()
        );
        assert!(!registry.declined_retry_ready(client, trade, first, earlier));
        assert!(registry.declined_retry_ready(client, trade, first, exact));

        let retry = UUID4::new();
        assert!(registry.begin_send(client, trade, retry));
        registry.abort_send(client, trade);
        assert_eq!(registry.objection_for(client, trade), latest);
        assert_eq!(registry.obligation_floor(), Some(earlier.ts_event));
        assert!(registry.declined_retry_ready(client, trade, first, exact));
        assert!(registry.begin_send(client, trade, retry));
        assert!(registry.commit_send(client, trade));
        assert_eq!(registry.attempt_id(client, trade), Some(retry));
        assert_eq!(registry.objection_for(client, trade), latest);
        assert_eq!(registry.obligation_floor(), Some(earlier.ts_event));

        let bare = PartialFill::new(
            exact.side,
            exact.quantity,
            exact.price,
            exact.venue_order_id,
            exact.instrument_id,
            exact.ts_event,
        );
        registry.merge_publication(client, trade, Some(exact), bare, true);
        assert!(registry.record_positive(
            client,
            trade,
            ProofSource::Publication,
            exact.ts_event,
            true,
        ));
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
        assert!(registry.begin_send(client, trade, first));
        registry.commit_send(client, trade);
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
        assert!(registry.begin_send(client, trade, second));
        registry.commit_send(client, trade);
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
        let event_id = UUID4::new();
        assert!(registry.begin_send(client, trade, event_id));
        registry.abort_send(client, trade);
        assert_eq!(
            registry.state(client, trade),
            Some(ApplicationState::Noticed)
        );
        assert!(!registry.evaluate(client, trade, None).order_present());

        assert!(registry.begin_send(client, trade, event_id));
        registry.commit_send(client, trade);
        assert!(registry.record_decline(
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
        assert!(registry.begin_send(client, trade, first));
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
        registry.commit_send(client, trade);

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
        assert!(registry.begin_send(client, second_trade, second));
        registry.commit_send(client, second_trade);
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
        assert!(registry.begin_send(external, external_trade, external_event));
        registry.commit_send(external, external_trade);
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
                    ticker: "POS".into(),
                    ts_event: UnixNanos::from(ts),
                    sequence: 1,
                    version: 0,
                    covered_version: None,
                    rest_covered: false,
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
        registry.cover_validated(&[(trade, version, UnixNanos::from(200))], &[instrument]);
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
        let (trade, version) = noticed(&mut registry, "T1", 100);
        let (later, _) = noticed(&mut registry, "T2", 80);
        registry.note_execution_time(instrument, UnixNanos::from(500));
        registry.cover_validated(&[(trade, version, UnixNanos::from(200))], &[instrument]);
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

    #[test]
    fn first_coverage_without_a_position_clear_keeps_the_rest_seed() {
        let mut registry = FillRegistry::new();
        let instrument = InstrumentId::from("POS.KALSHI");
        let (trade, version) = noticed(&mut registry, "T1", 100);
        registry.note_execution_time(instrument, UnixNanos::from(500));
        registry.cover_validated(&[(trade, version, UnixNanos::from(200))], &[]);
        assert_eq!(
            registry.coverage_time(instrument),
            Some(UnixNanos::from(200))
        );
        assert_eq!(registry.notices()[&trade].ts_event, UnixNanos::from(100));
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
        registry.cover_validated(&[(trade, version, UnixNanos::from(200))], &[]);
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
        registry.cover_validated(&[], &[instrument]);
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
        registry.cover_validated(&[(replay, replay_version, UnixNanos::from(332))], &[]);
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
        registry.cover_validated(&[(trade, version, UnixNanos::from(200))], &[]);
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
        registry.cover_validated(&[(replay, replay_version, UnixNanos::from(332))], &[]);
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
        let bare = PartialFill::new(
            priced.side,
            priced.quantity,
            priced.price,
            priced.venue_order_id,
            priced.instrument_id,
            priced.ts_event,
        );
        registry.merge_publication(client, trade, None, bare, true);
        assert!(registry.record_positive(
            client,
            trade,
            ProofSource::Publication,
            priced.ts_event,
            true,
        ));
        assert!(registry.verification_is_due(client, trade));
        assert!(!registry.credits_installed(client, trade));

        let mut zero = priced;
        zero.commission =
            Money::from_decimal_exact(rust_decimal::Decimal::ZERO, Currency::USD()).expect("zero");
        let reading = registry.observe_candidate(client, trade, zero);
        assert!(reading.expectation.is_none());
        assert!(!reading.source_eligible);
        assert!(reading.row.is_some_and(|row| row.objection_at != 0));
        assert_eq!(registry.expectation(client, trade), None);
        assert!(!registry.credits_installed(client, trade));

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
        registry.install_order_effect(client, trade, priced);
        registry.install_net_effect(client, trade, NetEffect::Committed(priced));
        let zero_net = rust_decimal::Decimal::ZERO;
        assert!(
            registry.can_discharge(client, trade, priced, u64::MAX, Some(zero_net), zero_net),
            "the scoped fee is known, and the candidate objection can discharge"
        );
        assert!(
            !registry.credits_installed(client, trade),
            "discharge, not the scoped page, is what removes the candidate objection"
        );
        assert!(
            !registry.can_discharge(client, trade, priced, u64::MAX, None, zero_net),
            "an omitted opening still cannot discharge"
        );
    }
}
