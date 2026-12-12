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

use nautilus_core::{UUID4, UnixNanos};
use nautilus_model::{
    enums::OrderSide,
    identifiers::{ClientOrderId, InstrumentId, TradeId, VenueOrderId},
    orders::{Order, OrderAny},
    types::{Money, Price, Quantity},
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
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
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

/// Retained WebSocket or pre-bind venue evidence. This is not an application state.
///
/// Coverage is the validated `(trade, version)` pair. `sequence == 0` is the producer
/// default and is never a cutoff that marks the row read. A later record of the same
/// fill gets a new version; an older validation does not cover it.
#[derive(Clone, Debug)]
pub(super) struct FillNotice {
    pub instrument: Option<InstrumentId>,
    pub order: Option<VenueOrderId>,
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
    pub observed_at: u64,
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

/// One pure reading of what the retained facts prove. It is valid only while
/// the registry guard that produced it is still held and the facts are unchanged.
/// It is not permission that can be stored and reused after an unlock.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Evidence {
    /// The bound order actually carries this fill.
    pub order_present: bool,
    /// This private base actually carries the signed contribution, or the seed accounts for it.
    pub net_present: bool,
    /// The candidate matches the established facts and may be used for a missing effect.
    ///
    /// `None` as the candidate asks only whether the retained facts themselves agree.
    pub source_eligible: bool,
    /// Established witnesses disagree, or a required field is unknown.
    pub disputed: bool,
    /// Established facts agree and a candidate failed.
    ///
    /// Only the guarded finish of a collection that still holds this objection
    /// may clear it, and only after that collection's effects are installed.
    pub candidate_blocked: bool,
    pub verification_due: bool,
    /// First applicable scoped expectation, including a copy that is still only in intake.
    pub expectation: Option<FillTerms>,
}

/// What an incoming observation is. One merge compares it with the facts already held.
enum Incoming {
    /// Validated scoped report. May establish the first expectation.
    Scoped(FillTerms),
    /// A page time with no terms. It can only lower a floor.
    Floor(UnixNanos),
    /// Engine publication with a known commission.
    Published(FillTerms),
    /// Engine publication that named the fill and omitted the fee.
    ///
    /// The other fields stay. A zero candidate fee is not this witness.
    PublishedUnpriced(PartialFill),
    /// Worker or page candidate. It cannot establish the expectation against a contrary publication.
    Candidate { terms: FillTerms, mapped: bool },
    /// Cache order event. It does not establish the expectation and does not clear a candidate.
    Cached(Option<FillTerms>),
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
    /// Strategy-owned delivery. External report rows do not block admission.
    owned: bool,
    proof: Option<ProofSource>,
    verification_due: bool,
    /// Established witnesses disagree or a required field is unknown.
    ///
    /// A later page that matches only one side cannot clear this.
    disputed: bool,
    /// A candidate failed while the established facts still agree.
    ///
    /// The next exact mapped collection clears only this objection.
    candidate_blocked: bool,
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
            verification_due: false,
            disputed: false,
            candidate_blocked: false,
            deferred_rejection: None,
            conflicted_attempt: None,
            lookback,
            venue_order_id: None,
            instrument_id: None,
            economics: None,
            economics_at: 0,
            objection_at: 0,
            applied: None,
            partial_publication: None,
            commission_unknown: false,
        }
    }
}

/// Owned Accepted evidence that the pure reading still cannot credit.
fn admission_blocked(row: &BoundFill) -> bool {
    row.owned && row.state == ApplicationState::Accepted && !row_credits(row)
}

fn row_credits(row: &BoundFill) -> bool {
    !row.disputed
        && !row.candidate_blocked
        && !row.verification_due
        && !row.commission_unknown
        && row
            .order_effect
            .is_some_and(|effect| effect_agrees(row, effect))
        && row
            .net_effect
            .is_some_and(|effect| effect_agrees(row, effect.terms()))
}

fn effect_agrees(row: &BoundFill, terms: FillTerms) -> bool {
    !row.disputed
        && row.economics.is_none_or(|expected| expected == terms)
        && row.applied.is_none_or(|applied| applied == terms)
}

fn established_agree(row: &BoundFill) -> bool {
    !row.disputed
        && match (row.economics, row.applied) {
            (Some(expected), Some(applied)) => expected == applied,
            _ => true,
        }
        && row
            .order_effect
            .is_none_or(|effect| effect_agrees(row, effect))
        && row
            .net_effect
            .is_none_or(|effect| effect_agrees(row, effect.terms()))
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
    /// Orders `hydrate_order` examined. A visit is not a receipt.
    #[cfg(test)]
    hydrated_orders: Vec<ClientOrderId>,
    /// Monotonic observation order for this client. Zero is unused.
    occurrence: AtomicU64,
    /// Trades whose Cache fill omitted commission. They stay unclassified.
    unpriced: HashSet<TradeId>,
    /// Exact mapped sources recorded since the last cutoff. Not a grant.
    exact_pass: Vec<(ClientOrderId, TradeId)>,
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

/// Client, trade, instrument, and venue are one binding. Trade id alone is not.
fn rest_terms_match(
    intake: &RestIntake,
    terms: FillTerms,
    instrument: Option<InstrumentId>,
    venue: VenueOrderId,
) -> bool {
    if terms.venue_order_id != venue {
        return false;
    }
    if !intake.venue_order_id.is_empty() && intake.venue_order_id != venue.as_str() {
        return false;
    }
    let Some(instrument) = instrument else {
        return false;
    };
    if terms.instrument_id != instrument {
        return false;
    }
    intake.ticker.is_empty() || intake.ticker == instrument.symbol.as_str()
}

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

/// Venue and instrument must agree when both sides name them. Trade id alone does not.
fn intake_conflicts_binding(
    intake: &RestIntake,
    venue: Option<VenueOrderId>,
    instrument: Option<InstrumentId>,
) -> bool {
    if let Some(venue) = venue {
        if !intake.venue_order_id.is_empty() && intake.venue_order_id != venue.as_str() {
            return true;
        }
        if intake
            .terms
            .is_some_and(|terms| terms.venue_order_id != venue)
        {
            return true;
        }
    }
    if let Some(instrument) = instrument {
        if !intake.ticker.is_empty() && intake.ticker != instrument.symbol.as_str() {
            return true;
        }
        if intake
            .terms
            .is_some_and(|terms| terms.instrument_id != instrument)
        {
            return true;
        }
    }
    false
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
            .is_some_and(|row| row.verification_due)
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
    /// Acceptance is not projection. A successful send records the order effect
    /// and contributes nothing to final accounting. Final accounting is the set
    /// of `Accepted` keys.
    pub(super) fn is_projected(&self, client: ClientOrderId, trade: TradeId) -> bool {
        self.is_order_included(client, trade)
    }

    /// The private order already contains this fill.
    pub(super) fn is_order_included(&self, client: ClientOrderId, trade: TradeId) -> bool {
        self.bound
            .get(&(client, trade))
            .is_some_and(|row| row.order_effect.is_some())
    }

    /// The private signed net already contains this fill, or the seed accounts for it.
    ///
    /// Production reads this through `evaluate`. The direct accessor is for tests.
    #[cfg(test)]
    pub(super) fn is_net_included(&self, client: ClientOrderId, trade: TradeId) -> bool {
        self.bound
            .get(&(client, trade))
            .is_some_and(|row| row.net_effect.is_some())
    }

    /// Close-only. Construction wires the client's ready flag. A later call replaces it.
    pub(super) fn attach_ready(&mut self, ready: Arc<AtomicBool>) {
        self.ready_close = Some(ready);
    }

    fn revoke_ready(&self) {
        if let Some(ready) = &self.ready_close {
            ready.store(false, Ordering::Release);
        }
        self.wake(true);
    }

    /// Pure reading for this key and optional candidate. The caller must still hold the guard.
    pub(super) fn evaluate(
        &self,
        client: ClientOrderId,
        trade: TradeId,
        candidate: Option<FillTerms>,
    ) -> Evidence {
        let expectation = self.expectation(client, trade);
        let Some(row) = self.bound.get(&(client, trade)) else {
            let intake_conflict = candidate.is_some_and(|terms| {
                self.rest.get(&trade).is_some_and(|intake| {
                    intake.terms.is_some_and(|held| held != terms)
                        || intake_conflicts_binding(
                            intake,
                            Some(terms.venue_order_id),
                            Some(terms.instrument_id),
                        )
                })
            });
            return Evidence {
                order_present: false,
                net_present: false,
                source_eligible: candidate.is_none_or(|terms| {
                    !intake_conflict && expectation.is_none_or(|expected| expected == terms)
                }),
                disputed: false,
                candidate_blocked: false,
                verification_due: false,
                expectation,
            };
        };
        let source_eligible = match candidate {
            // An omitted fee is not a source. A later candidate cannot fill it in.
            None => established_agree(row) && !row.commission_unknown,
            Some(terms) => {
                established_agree(row)
                    && !row.commission_unknown
                    && expectation.is_none_or(|expected| expected == terms)
                    && row.applied.is_none_or(|applied| applied == terms)
                    && row.order_effect.is_none_or(|effect| effect == terms)
                    && row.net_effect.is_none_or(|effect| effect.terms() == terms)
                    && row
                        .partial_publication
                        .is_none_or(|known| known.agrees(terms))
            }
        };
        Evidence {
            order_present: row.order_effect.is_some(),
            net_present: row.net_effect.is_some(),
            source_eligible,
            disputed: row.disputed,
            candidate_blocked: row.candidate_blocked,
            verification_due: row.verification_due,
            expectation,
        }
    }

    /// Record one candidate under the guard and return the reading that follows.
    ///
    /// An exact mapped candidate is remembered for this pass. It does not clear
    /// an objection. Only [`Self::discharge_candidate`] does that, and only from
    /// the guarded finish after the effects it relies on are installed.
    pub(super) fn observe_candidate(
        &mut self,
        client: ClientOrderId,
        trade: TradeId,
        terms: FillTerms,
        mapped: bool,
    ) -> Evidence {
        if self.bound.contains_key(&(client, trade)) {
            let revoke = self.integrate(client, trade, Incoming::Candidate { terms, mapped });
            if revoke {
                self.revoke_ready();
            }
        }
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
        owned_if_new: bool,
    ) {
        let ts = terms.map(|terms| terms.ts_event).unwrap_or(bare.ts_event);
        self.bound
            .entry((client, trade))
            .or_insert_with(|| BoundFill::noticed(ts, owned_if_new));
        let incoming = match terms {
            Some(terms) => Incoming::Published(terms),
            None => Incoming::PublishedUnpriced(bare),
        };
        let revoke = self.integrate(client, trade, incoming);
        if revoke {
            self.revoke_ready();
        }
    }

    /// Record the fill event actually applied to the private order. This is not a grant.
    pub(super) fn install_order_effect(
        &mut self,
        client: ClientOrderId,
        trade: TradeId,
        terms: FillTerms,
    ) {
        self.install_effect(client, trade, true, NetEffect::Committed(terms));
    }

    /// Record the signed contribution actually committed on this base. This is not a grant.
    pub(super) fn install_net_effect(
        &mut self,
        client: ClientOrderId,
        trade: TradeId,
        effect: NetEffect,
    ) {
        self.install_effect(client, trade, false, effect);
    }

    /// Drop seeded net facts the successful base no longer covers. Committed effects stay.
    pub(super) fn clear_seeded_unless(
        &mut self,
        mut covers: impl FnMut(ClientOrderId, TradeId, FillTerms) -> bool,
    ) {
        for ((client, trade), row) in &mut self.bound {
            if let Some(NetEffect::Seeded { terms, .. }) = row.net_effect
                && !covers(*client, *trade, terms)
            {
                row.net_effect = None;
            }
        }
    }

    fn install_effect(
        &mut self,
        client: ClientOrderId,
        trade: TradeId,
        order: bool,
        effect: NetEffect,
    ) {
        let terms = effect.terms();
        let held_disagrees = self
            .expectation(client, trade)
            .is_some_and(|expected| expected != terms);
        let revoke = {
            let occurrence = &self.occurrence;
            let Some(row) = self.bound.get_mut(&(client, trade)) else {
                return;
            };
            let mut raised = false;
            if order {
                match row.order_effect {
                    None => row.order_effect = Some(terms),
                    Some(existing) if existing != terms => {
                        row.disputed = true;
                        row.verification_due = true;
                        raised = true;
                    }
                    Some(_) => {}
                }
            } else {
                match row.net_effect {
                    None => row.net_effect = Some(effect),
                    Some(existing) if existing.terms() != terms => {
                        row.disputed = true;
                        row.verification_due = true;
                        raised = true;
                    }
                    Some(_) => {}
                }
            }
            if held_disagrees || row.applied.is_some_and(|applied| applied != terms) {
                row.disputed = true;
                row.verification_due = true;
                raised = true;
            }
            if raised {
                row.objection_at = occurrence.fetch_add(1, Ordering::AcqRel) + 1;
            }
            row.disputed && row.owned && row.state == ApplicationState::Accepted
        };
        if revoke {
            // The new fact defeats credit.
            self.revoke_ready();
        }
    }

    /// Compare `incoming` with the facts already held, then merge what the comparison keeps.
    ///
    /// Returns whether admission must close. The caller revokes before unlocking.
    /// A matching mapped candidate is recorded on `exact_pass` and does not clear
    /// `candidate_blocked`. A disagreement renews `objection_at`.
    fn integrate(&mut self, client: ClientOrderId, trade: TradeId, incoming: Incoming) -> bool {
        let held = self.expectation(client, trade);
        let earlier = self.rest.get(&trade).and_then(|intake| intake.terms);
        let intake_at = self
            .rest
            .get(&trade)
            .map(|intake| intake.observed_at)
            .unwrap_or(0);
        let cached_scope_conflict = match &incoming {
            Incoming::Cached(Some(terms)) => self
                .scoped_rest_terms(trade, terms.venue_order_id, terms.instrument_id)
                .is_some_and(|expected| expected != *terms),
            _ => false,
        };
        let (revoke, note_exact) = {
            let occurrence = &self.occurrence;
            let Some(row) = self.bound.get_mut(&(client, trade)) else {
                return false;
            };
            let was_blocked = admission_blocked(row);
            let mut raised = false;
            let mut note_exact = false;
            match incoming {
                Incoming::Floor(ts) => {
                    row.lookback = tighten_lookback(row.lookback, ts);
                }
                Incoming::Scoped(terms) => {
                    row.lookback = tighten_lookback(row.lookback, terms.ts_event);
                    if row
                        .partial_publication
                        .is_some_and(|known| !known.agrees(terms))
                    {
                        row.disputed = true;
                        row.verification_due = true;
                        raised = true;
                    }
                    let at = Self::terms_observed_at(earlier, intake_at, terms, occurrence);
                    raised |= Self::merge_terms(
                        row,
                        terms,
                        true,
                        earlier.is_some_and(|held_terms| held_terms != terms),
                        at,
                    );
                    // A scoped fee is venue evidence. It resolves an unpriced
                    // publication only when the non-fee identity agrees and this
                    // merge raised no objection. A candidate fee cannot do this.
                    // An existing candidate objection stays until discharge.
                    if row.commission_unknown
                        && !raised
                        && !row.disputed
                        && row
                            .partial_publication
                            .is_none_or(|known| known.agrees(terms))
                    {
                        row.commission_unknown = false;
                        row.partial_publication = None;
                        if !row.candidate_blocked {
                            row.verification_due = false;
                        }
                    }
                }
                Incoming::Candidate { terms, mapped } => {
                    row.lookback = tighten_lookback(row.lookback, terms.ts_event);
                    if row
                        .partial_publication
                        .is_some_and(|known| !known.agrees(terms))
                    {
                        // The published identity is already established. This candidate
                        // cannot replace it or supply the missing fee, including zero.
                        if established_agree(row) && !row.disputed {
                            row.candidate_blocked = true;
                        } else {
                            row.disputed = true;
                        }
                        row.verification_due = true;
                        raised = true;
                    } else if row.commission_unknown {
                        // The publication named the fill and omitted the fee. A candidate
                        // fee, including an explicit zero, is not that fee and cannot
                        // become the first expectation.
                        if established_agree(row) && !row.disputed {
                            row.candidate_blocked = true;
                        } else {
                            row.disputed = true;
                        }
                        row.verification_due = true;
                        raised = true;
                    } else if held.is_some_and(|expected| expected != terms) {
                        // A candidate cannot replace the first expectation, and a match
                        // against one later copy cannot retire the objection.
                        if established_agree(row) && !row.disputed {
                            row.candidate_blocked = true;
                            row.verification_due = true;
                        } else {
                            row.disputed = true;
                            row.verification_due = true;
                        }
                        raised = true;
                    } else {
                        let at = Self::terms_observed_at(earlier, intake_at, terms, occurrence);
                        raised |= Self::merge_terms(
                            row,
                            terms,
                            false,
                            earlier.is_some_and(|held_terms| held_terms != terms),
                            at,
                        );
                        let matches = Self::candidate_matches(row, terms);
                        if mapped && matches && !row.disputed && established_agree(row) {
                            note_exact = true;
                        } else if !matches && established_agree(row) && !row.disputed {
                            row.candidate_blocked = true;
                            row.verification_due = true;
                            raised = true;
                        }
                    }
                }
                Incoming::Published(terms) => {
                    row.lookback = tighten_lookback(row.lookback, terms.ts_event);
                    row.partial_publication = None;
                    row.commission_unknown = false;
                    raised |= Self::merge_applied(row, Some(terms));
                }
                Incoming::PublishedUnpriced(known) => {
                    row.lookback = tighten_lookback(row.lookback, known.ts_event);
                    row.commission_unknown = true;
                    row.verification_due = true;
                    raised = true;
                    match row.partial_publication {
                        Some(existing) if existing != known => {
                            row.disputed = true;
                        }
                        Some(_) => {}
                        None => {
                            if row.economics.is_some_and(|terms| !known.agrees(terms))
                                || row.applied.is_some_and(|terms| !known.agrees(terms))
                                || row.order_effect.is_some_and(|terms| !known.agrees(terms))
                                || row
                                    .net_effect
                                    .is_some_and(|effect| !known.agrees(effect.terms()))
                            {
                                row.disputed = true;
                            }
                            row.partial_publication = Some(known);
                        }
                    }
                }
                Incoming::Cached(Some(terms)) => {
                    // A cache event is an established witness. It does not replace the
                    // first expectation and it does not clear a candidate objection.
                    // A fee on that event is independent evidence for an unpriced publication.
                    if cached_scope_conflict
                        || held.is_some_and(|expected| expected != terms)
                        || row.economics.is_some_and(|expected| expected != terms)
                        || row.applied.is_some_and(|applied| applied != terms)
                        || row
                            .partial_publication
                            .is_some_and(|known| !known.agrees(terms))
                    {
                        row.disputed = true;
                        row.verification_due = true;
                        raised = true;
                    } else if row.commission_unknown {
                        row.commission_unknown = false;
                        row.partial_publication = None;
                        if !row.disputed && !row.candidate_blocked {
                            row.verification_due = false;
                        }
                    }
                }
                Incoming::Cached(None) => {
                    row.disputed = true;
                    row.verification_due = true;
                    raised = true;
                }
            }
            if raised {
                row.objection_at = occurrence.fetch_add(1, Ordering::AcqRel) + 1;
            }
            let revoke = row.owned && !was_blocked && admission_blocked(row);
            (revoke, note_exact)
        };
        if note_exact {
            let key = (client, trade);
            if !self.exact_pass.contains(&key) {
                self.exact_pass.push(key);
            }
        }
        revoke
    }

    /// Observation number for `terms`. Reuse intake's number when these are the first terms.
    fn terms_observed_at(
        earlier: Option<FillTerms>,
        intake_at: u64,
        terms: FillTerms,
        occurrence: &AtomicU64,
    ) -> u64 {
        if earlier == Some(terms) && intake_at > 0 {
            intake_at
        } else {
            occurrence.fetch_add(1, Ordering::AcqRel) + 1
        }
    }

    fn candidate_matches(row: &BoundFill, terms: FillTerms) -> bool {
        row.economics.is_none_or(|expected| expected == terms)
            && row.applied.is_none_or(|applied| applied == terms)
            && row.order_effect.is_none_or(|effect| effect == terms)
            && row.net_effect.is_none_or(|effect| effect.terms() == terms)
            && row
                .partial_publication
                .is_none_or(|known| known.agrees(terms))
    }

    /// First scoped terms stick. A worker candidate contradicted by the publication cannot set them.
    ///
    /// `earlier_conflict` means intake already holds different full terms. Those stay
    /// first. `at` is their observation number, or a fresh number when these terms are first.
    /// Returns whether this call raised an objection.
    fn merge_terms(
        row: &mut BoundFill,
        terms: FillTerms,
        scoped: bool,
        earlier_conflict: bool,
        at: u64,
    ) -> bool {
        match row.economics {
            Some(existing) if existing != terms => {
                if established_agree(row) {
                    row.candidate_blocked = true;
                    row.verification_due = true;
                } else {
                    row.disputed = true;
                    row.verification_due = true;
                }
                true
            }
            None => {
                let applied_conflict = row.applied.is_some_and(|applied| applied != terms);
                let effect_conflict = row.order_effect.is_some_and(|effect| effect != terms)
                    || row.net_effect.is_some_and(|effect| effect.terms() != terms);
                if earlier_conflict || (!scoped && (applied_conflict || effect_conflict)) {
                    // A later page or a contradicted candidate cannot establish the expectation.
                    if earlier_conflict && scoped {
                        row.disputed = true;
                    } else {
                        row.candidate_blocked = true;
                    }
                    row.verification_due = true;
                    return true;
                }
                row.economics = Some(terms);
                if row.economics_at == 0 {
                    row.economics_at = at.max(1);
                }
                if row.venue_order_id.is_none() {
                    row.venue_order_id = Some(terms.venue_order_id);
                }
                if row.instrument_id.is_none() {
                    row.instrument_id = Some(terms.instrument_id);
                }
                if applied_conflict || effect_conflict {
                    row.disputed = true;
                    row.verification_due = true;
                    return true;
                }
                false
            }
            Some(_) => {
                if row.applied.is_some_and(|applied| applied != terms) {
                    row.disputed = true;
                    row.verification_due = true;
                    true
                } else {
                    false
                }
            }
        }
    }

    fn merge_applied(row: &mut BoundFill, terms: Option<FillTerms>) -> bool {
        let Some(terms) = terms else {
            row.disputed = true;
            row.verification_due = true;
            return true;
        };
        match row.applied {
            None => {
                row.applied = Some(terms);
                if row.economics.is_some_and(|expected| expected != terms)
                    || row.order_effect.is_some_and(|effect| effect != terms)
                    || row.net_effect.is_some_and(|effect| effect.terms() != terms)
                {
                    row.disputed = true;
                    row.verification_due = true;
                    true
                } else {
                    false
                }
            }
            Some(existing) if existing != terms => {
                row.disputed = true;
                row.verification_due = true;
                true
            }
            Some(_) => false,
        }
    }

    /// The installed effects already satisfy the one credit rule for this key.
    pub(super) fn credits_installed(&self, client: ClientOrderId, trade: TradeId) -> bool {
        self.bound.get(&(client, trade)).is_some_and(row_credits)
    }

    /// Owned `Accepted` keys whose effects are missing or still unresolved.
    pub(super) fn has_missing_accepted_inclusion(&self) -> bool {
        self.bound.values().any(admission_blocked)
    }

    /// Same rows as [`Self::has_missing_accepted_inclusion`], with their keys.
    pub(super) fn missing_accepted_keys(&self) -> Vec<(ClientOrderId, TradeId)> {
        self.bound
            .iter()
            .filter(|(_, row)| admission_blocked(row))
            .map(|(key, _)| *key)
            .collect()
    }

    /// Bound expectation only. Intake stays a separate fact until the merge copies it.
    pub(super) fn economics(&self, client: ClientOrderId, trade: TradeId) -> Option<FillTerms> {
        self.bound
            .get(&(client, trade))
            .and_then(|row| row.economics)
    }

    /// The one precedence read. The earlier full terms win, whether they sit on the
    /// bound row or still in intake. A later copy does not replace them.
    ///
    /// This does not write. The venue timestamp is not the order.
    pub(super) fn expectation(&self, client: ClientOrderId, trade: TradeId) -> Option<FillTerms> {
        let bound = self.bound.get(&(client, trade));
        let bound_terms = bound.and_then(|row| row.economics);
        let bound_at = bound.map(|row| row.economics_at).unwrap_or(0);
        let intake = self.rest.get(&trade).filter(|intake| {
            bound.is_none_or(|row| {
                !intake_conflicts_binding(intake, row.venue_order_id, row.instrument_id)
            })
        });
        let intake_terms = intake.and_then(|row| row.terms);
        let intake_at = intake.map(|row| row.observed_at).unwrap_or(0);
        match (bound_terms, intake_terms) {
            (Some(bound_terms), Some(intake_terms)) if bound_terms != intake_terms => {
                if intake_at > 0 && (bound_at == 0 || intake_at < bound_at) {
                    Some(intake_terms)
                } else {
                    Some(bound_terms)
                }
            }
            (Some(bound_terms), _) => Some(bound_terms),
            (None, Some(intake_terms)) => Some(intake_terms),
            (None, None) => {
                let row = bound?;
                let venue = row.venue_order_id?;
                let instrument = row.instrument_id?;
                self.scoped_rest_terms(trade, venue, instrument)
            }
        }
    }

    /// Latest observation number issued. A pass snapshots this before it reads.
    pub(super) fn occurrence(&self) -> u64 {
        self.occurrence.load(Ordering::Acquire)
    }

    /// Drop exact sources from the previous pass. The next read records its own.
    pub(super) fn clear_exact_sources(&mut self) {
        self.exact_pass.clear();
    }

    /// Sources this pass mapped exactly. Taking them leaves the registry empty for the next read.
    pub(super) fn take_exact_sources(&mut self) -> Vec<(ClientOrderId, TradeId)> {
        std::mem::take(&mut self.exact_pass)
    }

    /// Instrument stored with the bound row. Missing identity is not an opening.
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
        cutoff: u64,
        reported_net: Option<Decimal>,
        installed_net: Decimal,
    ) -> bool {
        let Some(row) = self.bound.get(&(client, trade)) else {
            return false;
        };
        row.owned
            && row.state == ApplicationState::Accepted
            && row.candidate_blocked
            && !row.disputed
            && row.objection_at > 0
            && row.objection_at <= cutoff
            && row.conflicted_attempt.is_none()
            && row.deferred_rejection.is_none()
            && established_agree(row)
            && row
                .order_effect
                .is_some_and(|effect| effect_agrees(row, effect))
            && row
                .net_effect
                .is_some_and(|effect| effect_agrees(row, effect.terms()))
            && !row.commission_unknown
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
        cutoff: u64,
        reported_net: Option<Decimal>,
        installed_net: Decimal,
    ) -> bool {
        if !self.can_discharge(client, trade, cutoff, reported_net, installed_net) {
            return false;
        }
        let Some(row) = self.bound.get_mut(&(client, trade)) else {
            return false;
        };
        row.candidate_blocked = false;
        row.verification_due = false;
        row.objection_at = 0;
        true
    }

    /// Venue debt, ignoring candidate objections `clear` will retire on this same finish.
    pub(super) fn retry_blocks_except(&self, clear: &HashSet<(ClientOrderId, TradeId)>) -> bool {
        self.bound.iter().any(|(key, row)| {
            if !row.owned {
                return false;
            }
            if row.state == ApplicationState::Declined {
                return true;
            }
            row.verification_due && !clear.contains(key)
        })
    }

    /// Accepted rows that would still lack a matching effect after `clear`.
    pub(super) fn missing_blocks_except(&self, clear: &HashSet<(ClientOrderId, TradeId)>) -> bool {
        self.bound
            .iter()
            .any(|(key, row)| admission_blocked(row) && !clear.contains(key))
    }

    /// Delivery still open after `clear`. A dischargeable Accepted key is not waiting.
    pub(super) fn unresolved_except(&self, clear: &HashSet<(ClientOrderId, TradeId)>) -> bool {
        self.bound.iter().any(|(key, row)| {
            if !row.owned {
                return false;
            }
            if clear.contains(key)
                && row.state == ApplicationState::Accepted
                && row.reserved.is_none()
            {
                return false;
            }
            row.state != ApplicationState::Accepted
                || row.verification_due
                || row.reserved.is_some()
        })
    }

    /// Declined attempts whose effects are already gone. A pass freezes this before it reads.
    pub(super) fn retry_predecessor_ids(&self) -> HashSet<(ClientOrderId, TradeId, UUID4)> {
        self.bound
            .iter()
            .filter_map(|((client, trade), row)| {
                if row.state == ApplicationState::Declined
                    && row.order_effect.is_none()
                    && !matches!(row.net_effect, Some(NetEffect::Committed(_)))
                    && !row.verification_due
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

    /// Established witnesses on this key disagree.
    pub(super) fn row_disputed(&self, client: ClientOrderId, trade: TradeId) -> bool {
        self.bound
            .get(&(client, trade))
            .is_some_and(|row| row.disputed)
    }

    /// Every known full-term witness for `trade` accepts `agrees`.
    ///
    /// No known terms returns true. One contrary witness returns false.
    /// Trade id alone is not a witness: intake is skipped when its binding conflicts.
    pub(super) fn known_terms_agree(
        &self,
        trade: TradeId,
        agrees: impl Fn(&FillTerms) -> bool,
    ) -> bool {
        let keys: Vec<(ClientOrderId, TradeId)> = self
            .bound
            .keys()
            .filter(|(_, id)| *id == trade)
            .copied()
            .collect();
        for (client, id) in keys {
            if let Some(terms) = self.expectation(client, id)
                && !agrees(&terms)
            {
                return false;
            }
        }
        if let Some(intake) = self.rest.get(&trade)
            && let Some(terms) = intake.terms
            && !agrees(&terms)
        {
            return false;
        }
        true
    }

    /// Declined rows whose provisional order or net effect is still installed.
    pub(super) fn declined_provisional(&self) -> Vec<(ClientOrderId, TradeId, bool, bool)> {
        self.bound
            .iter()
            .filter(|(_, row)| {
                row.state == ApplicationState::Declined
                    && (row.order_effect.is_some()
                        || matches!(row.net_effect, Some(NetEffect::Committed(_))))
                    && !row.verification_due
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
                    && !row.verification_due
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

    pub(super) fn has_unclassified_intake(&self) -> bool {
        self.identity_conflict || !self.unpriced.is_empty() || !self.rest_rows().is_empty()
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
            if row.owned
                && (row.state != ApplicationState::Accepted || admission_blocked(row))
                && let Some(id) = row.instrument_id
            {
                ids.insert(id);
            }
        }
        ids
    }

    /// A fill obligation still pins the recovery window. Design:592, Design:68.
    ///
    /// A missing Accepted projection is search work even after delivery debt is gone.
    pub(super) fn has_open_fill_debt(&self) -> bool {
        self.has_uncovered_notice()
            || self.has_application_debt()
            || self.has_missing_accepted_inclusion()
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

    /// Move this intake onto every compatible bound row under one precedence rule.
    ///
    /// The floor always tightens. Terms move only when this intake is the first
    /// applicable expectation. A disagreement keeps that expectation and keeps
    /// the intake. Returns true when the intake copy can be dropped.
    fn merge_intake(&mut self, trade: TradeId, intake: &RestIntake) -> bool {
        let keys: Vec<(ClientOrderId, TradeId)> = self
            .bound
            .iter()
            .filter(|((_, id), _)| *id == trade)
            .map(|(key, _)| *key)
            .collect();
        if keys.is_empty() {
            return false;
        }
        let mut drop_copy = true;
        let mut revoke = false;
        for key in keys {
            let Some(row) = self.bound.get(&key) else {
                continue;
            };
            if intake_conflicts_binding(intake, row.venue_order_id, row.instrument_id) {
                drop_copy = false;
                continue;
            }
            let (client, trade_id) = key;
            let incoming = match intake.terms {
                Some(terms) => Incoming::Scoped(terms),
                None => Incoming::Floor(intake.ts_event),
            };
            revoke |= self.integrate(client, trade_id, incoming);
            let Some(row) = self.bound.get(&key) else {
                continue;
            };
            if let Some(terms) = intake.terms {
                if row.economics != Some(terms) {
                    drop_copy = false;
                }
            }
        }
        if revoke {
            self.revoke_ready();
        }
        drop_copy
    }

    /// Drop REST intake whose bound key is already `Accepted`. Design:33, Design:57.
    ///
    /// The intake minimum moves onto each matching Accepted row first. A venue,
    /// instrument, or economics disagreement keeps the intake searchable.
    pub(super) fn adopt_accepted_rest(&mut self) {
        let done: Vec<TradeId> = self
            .rest
            .keys()
            .copied()
            .filter(|trade| {
                self.bound
                    .iter()
                    .any(|((_, id), row)| id == trade && row.state == ApplicationState::Accepted)
            })
            .collect();
        for trade in done {
            let Some(intake) = self.rest.get(&trade).cloned() else {
                continue;
            };
            if self.merge_intake(trade, &intake) {
                self.rest.remove(&trade);
            }
        }
    }

    /// Earliest unresolved fill time. Design:68.
    pub(super) fn obligation_floor(&self) -> Option<UnixNanos> {
        let notice = self.earliest_notice();
        let rest = self.rest.values().map(|row| row.ts_event).min();
        let bound = self
            .bound
            .values()
            .filter(|row| {
                row.owned && (row.state != ApplicationState::Accepted || admission_blocked(row))
            })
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
    /// Finish uses [`Self::retry_blocks_except`]. Tests and the execution harness still read this.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(super) fn has_retry_obligation(&self) -> bool {
        self.bound.values().any(|row| {
            row.owned && (row.state == ApplicationState::Declined || row.verification_due)
        })
    }

    /// Owned fills that still block `can_complete`. External report rows do not.
    pub(super) fn has_unresolved_owned(&self) -> bool {
        self.bound.values().any(|row| {
            row.owned
                && (row.state != ApplicationState::Accepted
                    || row.verification_due
                    || row.reserved.is_some())
        })
    }

    /// Worker: adopt venue evidence or the first bound REST row as `Noticed`.
    ///
    /// An existing `Accepted` row keeps that discriminant. A positive that already won the key
    /// is not demoted. Only the worker calls this.
    pub(super) fn observe_bound(
        &mut self,
        client: ClientOrderId,
        trade: TradeId,
        lookback: UnixNanos,
        owned: bool,
        venue_order_id: Option<VenueOrderId>,
        instrument_id: Option<InstrumentId>,
    ) {
        let intake = self.rest.get(&trade).cloned();
        let row = self
            .bound
            .entry((client, trade))
            .or_insert_with(|| BoundFill::noticed(lookback, owned));
        row.lookback = row.lookback.min(lookback);
        row.owned = owned;
        if row.venue_order_id.is_none() {
            row.venue_order_id = venue_order_id;
        }
        if row.instrument_id.is_none() {
            row.instrument_id = instrument_id;
        }
        if let Some(intake) = intake.as_ref() {
            if !intake_conflicts_binding(intake, row.venue_order_id, row.instrument_id) {
                row.lookback = tighten_lookback(row.lookback, intake.ts_event);
            }
        }
        if row.state == ApplicationState::Accepted {
            return;
        }
        if row.attempt.is_some() || row.reserved.is_some() {
            return;
        }
        if row.state == ApplicationState::Declined
            && (row.order_effect.is_some() || row.net_effect.is_some())
        {
            return;
        }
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
        if !fill_id.is_empty() && fill_id != trade_id {
            self.identity_conflict = true;
            return;
        }
        let Ok(trade) = TradeId::new_checked(trade_id) else {
            self.identity_conflict = true;
            return;
        };
        if self
            .bound
            .iter()
            .any(|((_, id), row)| *id == trade && row.state == ApplicationState::Accepted)
        {
            // Acceptance does not consume an earlier minimum. A time-only page
            // can lower the floor and cannot become the expectation. Full terms
            // move onto the matching row or stay in intake.
            let arrival = RestIntake {
                ticker: ticker.to_string(),
                venue_order_id: venue_order_id.to_string(),
                ts_event,
                terms,
                observed_at: self
                    .rest
                    .get(&trade)
                    .map(|row| row.observed_at)
                    .unwrap_or(0),
            };
            if self.merge_intake(trade, &arrival) && !self.rest.contains_key(&trade) {
                return;
            }
        }
        let needs_stamp = {
            let entry = self.rest.entry(trade).or_insert_with(|| RestIntake {
                ticker: ticker.to_string(),
                venue_order_id: venue_order_id.to_string(),
                ts_event,
                terms,
                observed_at: 0,
            });
            if entry.venue_order_id.is_empty() && !venue_order_id.is_empty() {
                entry.venue_order_id = venue_order_id.to_string();
            }
            // The first full terms stay. A later page can only lower the time.
            if entry.terms.is_none() {
                entry.terms = terms;
            }
            entry.ts_event = entry.ts_event.min(ts_event);
            if entry.ticker.is_empty() {
                entry.ticker = ticker.to_string();
            }
            entry.observed_at == 0 && entry.terms.is_some()
        };
        if needs_stamp {
            let at = self.occurrence.fetch_add(1, Ordering::AcqRel) + 1;
            if let Some(entry) = self.rest.get_mut(&trade)
                && entry.observed_at == 0
            {
                entry.observed_at = at;
            }
        }
    }

    pub(super) fn rest_rows(&self) -> &HashMap<TradeId, RestIntake> {
        &self.rest
    }

    /// Move validated intake terms onto the matching bound row, then drop that copy.
    ///
    /// Client, trade, instrument, and venue must all match. A page timestamp or a
    /// search floor is not receipt terms and is removed. A mismatch keeps the intake.
    /// The bound lookback stays the earliest inclusive floor and is not replaced by
    /// the receipt instant. One obligation remains, in either location.
    pub(super) fn adopt_rest(
        &mut self,
        client: ClientOrderId,
        trade: TradeId,
        instrument: Option<InstrumentId>,
        venue: VenueOrderId,
    ) {
        let Some(intake) = self.rest.get(&trade).cloned() else {
            return;
        };
        let Some(terms) = intake.terms else {
            // A page time is not receipt terms. Drop it only after a matching
            // bound row holds the same minimum. Otherwise keep the intake.
            if self.merge_intake(trade, &intake) {
                self.rest.remove(&trade);
            }
            return;
        };
        if !rest_terms_match(&intake, terms, instrument, venue) {
            return;
        }
        let Some(row) = self.bound.get(&(client, trade)) else {
            return;
        };
        if row.venue_order_id.is_some_and(|bound| bound != venue) {
            return;
        }
        if row
            .instrument_id
            .is_some_and(|bound| instrument.is_some_and(|id| bound != id))
        {
            return;
        }
        let revoke = self.integrate(client, trade, Incoming::Scoped(terms));
        if revoke {
            self.revoke_ready();
        }
        let landed = self
            .bound
            .get(&(client, trade))
            .is_some_and(|row| row.economics == Some(terms));
        if landed {
            self.rest.remove(&trade);
        }
    }

    fn next_notice_version(&mut self) -> u64 {
        self.notice_version = self.notice_version.saturating_add(1).max(1);
        self.notice_version
    }

    /// Preserve a named venue id when a later legacy notice omits it. Design:55, root 3.
    ///
    /// Every record takes a new nonzero version and drops coverage. An earlier
    /// validation does not cover this arrival, including a sequence-zero producer row.
    pub(super) fn record_ws_notice(&mut self, trade: TradeId, mut notice: FillNotice) {
        let version = self.next_notice_version();
        if notice.malformed_order
            && let Some(existing) = self.notices.get(&trade)
        {
            let mut kept = existing.clone();
            kept.rest_covered = false;
            kept.covered_version = None;
            kept.version = version;
            kept.sequence = kept.sequence.max(notice.sequence);
            if notice.ts_event != UnixNanos::default() {
                kept.ts_event = kept.ts_event.min(notice.ts_event);
            }
            if kept.ticker.is_empty() {
                kept.ticker = notice.ticker;
            }
            self.notices.insert(trade, kept);
            return;
        }
        let carried = self
            .notices
            .get(&trade)
            .and_then(|existing| existing.contributed);
        if let Some(existing) = self.notices.get(&trade) {
            if existing.order.is_some() && notice.order.is_none() {
                notice.order = existing.order;
                notice.instrument = notice.instrument.or(existing.instrument);
                notice.malformed_order = existing.malformed_order;
                if notice.ticker.is_empty() {
                    notice.ticker.clone_from(&existing.ticker);
                }
            }
            if existing.ts_event != UnixNanos::default() {
                notice.ts_event = existing.ts_event.min(notice.ts_event);
            }
            if notice.ticker.is_empty() {
                notice.ticker.clone_from(&existing.ticker);
            }
            if notice.sequence == 0 {
                notice.sequence = existing.sequence;
            }
        }
        notice.version = version;
        notice.covered_version = None;
        notice.rest_covered = false;
        // The replacement is the same fill's surviving notice, so it keeps the
        // contribution it already owned. It does not pick up a summary-only time.
        if notice.contributed.is_none() {
            notice.contributed = carried;
        }
        self.notices.insert(trade, notice);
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
            && !row.verification_due
            && row.conflicted_attempt.is_none()
            && row.proof.is_none()
            && row.deferred_rejection.is_none()
            && row.reserved.is_none()
            && row.order_effect.is_none()
            && row.net_effect.is_none()
            && row.economics == Some(terms)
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
        if row.state == ApplicationState::Accepted || (row.verification_due && row.proof.is_some())
        {
            return false;
        }
        // A conflicting observation is evidence. It is not permission to offer.
        if row.disputed {
            return false;
        }
        // A Declined retry needs a clear predecessor. Verification without proof,
        // Conflict, or effects still installed are not a reservation.
        if row.state == ApplicationState::Declined
            && (row.verification_due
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
    /// `owned_if_new` applies only when this proof creates the row. An existing external row
    /// stays external. Returns whether admission must close. Only the first proof of an owned
    /// row does: the worker then finishes the retained pass. An external report or a second
    /// proof does not close admission and does not start another read.
    pub(super) fn record_positive(
        &mut self,
        client: ClientOrderId,
        trade: TradeId,
        source: ProofSource,
        lookback: UnixNanos,
        owned_if_new: bool,
    ) -> bool {
        let intake = self.rest.get(&trade).cloned();
        let (already, owned, revoke) = {
            let row = self
                .bound
                .entry((client, trade))
                .or_insert_with(|| BoundFill::noticed(lookback, owned_if_new));
            let already = row.state == ApplicationState::Accepted;
            let owned = row.owned;
            let was_blocked = admission_blocked(row);
            row.state = ApplicationState::Accepted;
            row.proof = Some(source);
            row.attempt = None;
            row.reserved = None;
            row.reserved_attempt = None;
            // A dispute or a failed candidate stays unproved. An exact receipt
            // clears verification only when neither objection is present.
            if !row.disputed && !row.candidate_blocked && !row.commission_unknown {
                row.verification_due = false;
            }
            row.deferred_rejection = None;
            row.conflicted_attempt = None;
            // Accepted ends delivery. It does not install either private effect.
            // A known floor only moves earlier. A cache time does not replace a scoped one.
            row.lookback = if row.lookback == UnixNanos::default() {
                lookback
            } else {
                row.lookback.min(lookback)
            };
            if let Some(intake) = intake.as_ref()
                && !intake_conflicts_binding(intake, row.venue_order_id, row.instrument_id)
            {
                row.lookback = tighten_lookback(row.lookback, intake.ts_event);
            }
            (
                already,
                owned,
                owned && !was_blocked && admission_blocked(row),
            )
        };
        if revoke {
            self.revoke_ready();
        }
        if already || !owned {
            return false;
        }
        // The first owned proof closes admission until the worker decides again.
        self.wake(true);
        true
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
            return self.record_positive(client, trade, ProofSource::CacheReceipt, lookback, true);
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
                row.verification_due = true;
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
                    row.verification_due = true;
                    self.wake(false);
                    false
                }
                CacheLookup::Unavailable => {
                    // Only this arm creates deferred negative evidence: the attempt is
                    // Pending and the Cache lookup itself failed. No fault yet.
                    row.deferred_rejection = Some(event_id);
                    row.verification_due = true;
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
            row.verification_due = false;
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
        self.wake(false);
        true
    }

    /// Private read of the first hard trade fault. `None` is not a cleared fault.
    pub(super) fn hard_trade_fault(&self) -> Option<HardTradeFault> {
        self.hard_fault
    }

    /// Owner verification after the Cache borrow was dropped.
    ///
    /// Rechecks the current attempt under this guard. An exact receipt wins.
    /// A readable missing order or missing trade spends one matching deferred
    /// rejection. A conflict ends that authority without a negative. A bare
    /// `Pending` row with no recorded rejection stays `Pending`.
    pub(super) fn resolve_readable(
        &mut self,
        client: ClientOrderId,
        trade: TradeId,
        order: Option<&OrderAny>,
    ) -> bool {
        let Some(row) = self.bound.get(&(client, trade)) else {
            return false;
        };
        if row.state == ApplicationState::Accepted {
            return false;
        }
        let terms = self.expectation(client, trade);
        let lookup = match order {
            Some(order) => Self::classify_receipt(order, trade, terms),
            None => CacheLookup::Missing,
        };
        match lookup {
            CacheLookup::Exact => {
                let ts_event = order
                    .and_then(|order| {
                        order.events().iter().find_map(|event| {
                            let nautilus_model::events::OrderEventAny::Filled(fill) = event else {
                                return None;
                            };
                            (fill.trade_id == trade).then_some(fill.ts_event)
                        })
                    })
                    .unwrap_or_else(|| {
                        self.bound
                            .get(&(client, trade))
                            .map(|row| row.lookback)
                            .unwrap_or_default()
                    });
                self.record_positive(client, trade, ProofSource::CacheReceipt, ts_event, true)
            }
            CacheLookup::Conflict => {
                if let Some(row) = self.bound.get_mut(&(client, trade))
                    && row.state != ApplicationState::Accepted
                {
                    // The readable Conflict belongs to the attempt still Pending.
                    if row.state == ApplicationState::Pending {
                        row.conflicted_attempt = row.attempt;
                        row.deferred_rejection = None;
                    }
                    row.verification_due = true;
                }
                false
            }
            CacheLookup::Missing => {
                if let Some(order) = order {
                    let agrees = self.bound.get(&(client, trade)).is_none_or(|row| {
                        Self::binding_agrees(
                            row,
                            order.venue_order_id(),
                            Some(order.instrument_id()),
                        )
                    });
                    if !agrees {
                        return false;
                    }
                }
                self.spend_deferred_rejection(client, trade)
            }
            CacheLookup::Unavailable => false,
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
                row.verification_due = true;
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

    /// Validated REST or report terms for this trade, venue order, and instrument.
    ///
    /// A different venue order or instrument is a different binding. Empty intake
    /// venue text does not override the terms. Trade id alone does not match.
    fn scoped_rest_terms(
        &self,
        trade: TradeId,
        venue: VenueOrderId,
        instrument: InstrumentId,
    ) -> Option<FillTerms> {
        let intake = self.rest.get(&trade)?;
        let terms = intake.terms?;
        rest_terms_match(intake, terms, Some(instrument), venue).then_some(terms)
    }

    /// Owner hydration from fill events already on a Cache order. Seeds replay suppression.
    pub(super) fn hydrate_order(&mut self, order: &OrderAny) {
        use nautilus_model::events::OrderEventAny;

        #[cfg(test)]
        self.hydrated_orders.push(order.client_order_id());

        let owned = !order.strategy_id().is_external();
        for event in order.events() {
            let OrderEventAny::Filled(fill) = event else {
                continue;
            };
            let trade = fill.trade_id;
            // A cache fill with no commission cannot match validated terms. Design:45-46, root 6.
            let Some(commission) = fill.commission else {
                let client = order.client_order_id();
                // Unknown commission cannot certify the fill. Do not open a delivery
                // row for it: an owner may record the gap without an attempt.
                if self.bound.contains_key(&(client, trade)) {
                    let revoke = self.integrate(client, trade, Incoming::Cached(None));
                    if revoke {
                        self.revoke_ready();
                    }
                } else {
                    self.unpriced.insert(trade);
                    self.revoke_ready();
                }
                continue;
            };
            let terms = FillTerms {
                side: fill.order_side,
                quantity: fill.last_qty,
                price: fill.last_px,
                commission,
                venue_order_id: fill.venue_order_id,
                instrument_id: fill.instrument_id,
                ts_event: fill.ts_event,
            };
            // Retained report terms count even before bound economics exist.
            // A disagreement must not seed the expectation or grant CacheReceipt.
            let intake = self.rest.get(&trade).cloned();
            let scoped = self.scoped_rest_terms(trade, fill.venue_order_id, fill.instrument_id);
            let rest_disagrees = scoped.is_some_and(|expected| expected != terms);
            let lookback = if rest_disagrees {
                scoped
                    .map(|expected| expected.ts_event)
                    .unwrap_or(fill.ts_event)
            } else {
                fill.ts_event
            };
            let client = order.client_order_id();
            self.bound
                .entry((client, trade))
                .or_insert_with(|| BoundFill::noticed(lookback, owned));
            let economics_disagree = self
                .economics(client, trade)
                .is_some_and(|expected| expected != terms);
            let applied_disagrees = self
                .bound
                .get(&(client, trade))
                .is_some_and(|row| row.applied.is_some_and(|applied| applied != terms));
            let revoke = self.integrate(client, trade, Incoming::Cached(Some(terms)));
            if revoke {
                self.revoke_ready();
            }
            if rest_disagrees || economics_disagree || applied_disagrees {
                // Conflicting scoped evidence stays unresolved. Design:57, root 6.
                // The cache event's time is not a substitute for the scoped floor,
                // and it cannot become the expectation or a receipt.
                let expected_ts = self
                    .economics(client, trade)
                    .map(|expected| expected.ts_event)
                    .or_else(|| scoped.map(|expected| expected.ts_event));
                if let Some(expected_ts) = expected_ts {
                    let revoke = self.integrate(client, trade, Incoming::Floor(expected_ts));
                    if revoke {
                        self.revoke_ready();
                    }
                }
                if let Some(intake) = intake.as_ref() {
                    let venue = scoped
                        .map(|expected| expected.venue_order_id)
                        .or(Some(fill.venue_order_id));
                    let instrument = scoped
                        .map(|expected| expected.instrument_id)
                        .or(Some(fill.instrument_id));
                    if !intake_conflicts_binding(intake, venue, instrument) {
                        let revoke =
                            self.integrate(client, trade, Incoming::Floor(intake.ts_event));
                        if revoke {
                            self.revoke_ready();
                        }
                    }
                }
                continue;
            }
            // Pending is not skipped. Reconnect hydration records the exact receipt.
            // Design:45-46, root 6. A timer must not enqueue another copy.
            // A matching cache event can record the receipt. It does not clear a
            // candidate objection and it does not overwrite an existing expectation.
            self.record_positive(
                client,
                trade,
                ProofSource::CacheReceipt,
                fill.ts_event,
                owned,
            );
            let at = self.occurrence.fetch_add(1, Ordering::AcqRel) + 1;
            if let Some(row) = self.bound.get_mut(&(client, trade)) {
                if row.economics.is_none() {
                    // The caller already rejected a contrary intake. These terms agree.
                    Self::merge_terms(row, terms, true, false, at);
                }
                row.venue_order_id = Some(fill.venue_order_id);
                row.instrument_id = Some(fill.instrument_id);
            }
        }
    }

    /// Compare a bound order's retained fill with the validated terms. Design:45-46, root 6.
    ///
    /// A missing order that was readable is `Missing`. The caller reports `Unavailable` when
    /// the cache borrow itself fails. An id hit with different economics is `Conflict`.
    pub(super) fn classify_receipt(
        order: &OrderAny,
        trade: TradeId,
        terms: Option<FillTerms>,
    ) -> CacheLookup {
        use nautilus_model::events::OrderEventAny;

        let Some(found) = order.events().iter().find_map(|event| {
            let OrderEventAny::Filled(fill) = event else {
                return None;
            };
            (fill.trade_id == trade).then_some(fill)
        }) else {
            return CacheLookup::Missing;
        };
        let Some(terms) = terms else {
            // The order carries the trade, but no validated terms exist to match. Design:57.
            return CacheLookup::Conflict;
        };
        let exact = found.order_side == terms.side
            && found.last_qty == terms.quantity
            && found.last_px == terms.price
            && found.commission == Some(terms.commission)
            && found.venue_order_id == terms.venue_order_id
            && found.instrument_id == terms.instrument_id
            && found.ts_event == terms.ts_event;
        if exact {
            CacheLookup::Exact
        } else {
            CacheLookup::Conflict
        }
    }

    /// Owned keys the owner thread may promote from an exact Cache receipt.
    pub(super) fn unverified_owned(&self) -> Vec<(ClientOrderId, TradeId)> {
        self.bound
            .iter()
            .filter(|(_, row)| row.owned && row.state != ApplicationState::Accepted)
            .map(|(key, _)| *key)
            .collect()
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
                if notice.version != *version {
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

    fn row_may_retire(&self, row: &BoundFill) -> bool {
        // Notice retirement is the proved delivery, not the two private effects.
        // Admission credit stays on `row_credits`, which also requires both effects.
        row.state == ApplicationState::Accepted
            && !row.disputed
            && !row.candidate_blocked
            && !row.verification_due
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
        let accepted: Vec<(TradeId, Option<InstrumentId>, UnixNanos, Option<UnixNanos>)> =
            authorized
                .iter()
                .filter_map(|(trade, version, _)| {
                    if *version == 0 {
                        return None;
                    }
                    let notice = self.notices.get(trade)?;
                    if notice.version != *version
                        || !notice.rest_covered
                        || notice.covered_version != Some(*version)
                    {
                        return None;
                    }
                    let proved = self.accepted_owner(*trade).is_some();
                    proved.then_some((
                        *trade,
                        notice.instrument,
                        notice.ts_event,
                        notice.contributed,
                    ))
                })
                .collect();

        for (trade, instrument, ts_event, contributed) in accepted {
            self.seed_retired_notice(trade, instrument, ts_event, contributed);
        }
    }

    /// Retire one Accepted key. A different order's acceptance does not match.
    pub(super) fn retire_bound(&mut self, authorized: &[(ClientOrderId, TradeId, u64, UnixNanos)]) {
        let accepted: Vec<(TradeId, Option<InstrumentId>, UnixNanos, Option<UnixNanos>)> =
            authorized
                .iter()
                .filter_map(|(client, trade, version, _)| {
                    if *version == 0 {
                        return None;
                    }
                    let notice = self.notices.get(trade)?;
                    if notice.version != *version
                        || !notice.rest_covered
                        || notice.covered_version != Some(*version)
                    {
                        return None;
                    }
                    let proved = self
                        .bound
                        .get(&(*client, *trade))
                        .is_some_and(|row| self.row_may_retire(row));
                    proved.then_some((
                        *trade,
                        notice.instrument,
                        notice.ts_event,
                        notice.contributed,
                    ))
                })
                .collect();
        for (trade, instrument, ts_event, contributed) in accepted {
            self.seed_retired_notice(trade, instrument, ts_event, contributed);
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
        registry.adopt_rest(
            client,
            trade,
            Some(first.instrument_id),
            first.venue_order_id,
        );
        assert_eq!(registry.expectation(client, trade), Some(first));
        let cutoff_before = registry.occurrence();
        registry.observe_candidate(client, trade, later, true);
        assert!(
            registry.verification_is_due(client, trade),
            "the later row raises the objection"
        );
        assert_eq!(
            registry.expectation(client, trade),
            Some(first),
            "the later row does not replace the first terms"
        );
        registry.observe_candidate(client, trade, first, true);
        assert!(
            registry.verification_is_due(client, trade),
            "an exact mapped row does not clear the objection"
        );
        let zero = rust_decimal::Decimal::ZERO;
        let one = rust_decimal::Decimal::ONE;
        assert!(
            !registry.can_discharge(client, trade, cutoff_before, Some(zero), zero),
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
            !registry.can_discharge(client, trade, u64::MAX, None, zero),
            "an omitted opening cannot clear a flat objection"
        );
        assert!(
            !registry.can_discharge(client, trade, u64::MAX, Some(one), zero),
            "a different explicit net cannot clear the objection"
        );
        assert!(registry.can_discharge(client, trade, u64::MAX, Some(zero), zero));
        assert!(registry.discharge_candidate(client, trade, u64::MAX, Some(zero), zero));
        assert!(!registry.verification_is_due(client, trade));
        assert!(
            !registry.discharge_candidate(client, trade, u64::MAX, None, zero),
            "omission cannot discharge after the effects exist"
        );
        let stale_cutoff = registry.occurrence();
        registry.observe_candidate(client, trade, later, true);
        assert!(
            !registry.can_discharge(client, trade, stale_cutoff, Some(zero), zero),
            "a renewed objection is newer than the pass that already read"
        );
        assert!(
            !registry.can_discharge(client, trade, u64::MAX, None, zero),
            "a renewed objection still needs an explicit opening"
        );
        assert!(registry.can_discharge(client, trade, u64::MAX, Some(zero), zero));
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

    /// A deferred rejection belongs to one attempt. Spending it once leaves
    /// `Declined` and does not move that UUID onto the next send.
    #[rstest]
    fn deferred_rejection_is_spent_once_and_does_not_follow_the_retry() {
        let mut registry = FillRegistry::new();
        let client = ClientOrderId::from("A");
        let trade = TradeId::from("T");
        registry.observe_bound(client, trade, UnixNanos::from(3), true, None, None);
        let first = UUID4::new();
        assert!(registry.begin_send(client, trade, first));
        registry.commit_send(client, trade);
        assert!(registry.deferred_rejection_of(client, trade).is_none());
        assert!(!registry.verification_is_due(client, trade));
        assert!(!registry.resolve_readable(client, trade, None));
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
        assert!(registry.resolve_readable(client, trade, None));
        assert_eq!(
            registry.state(client, trade),
            Some(ApplicationState::Declined)
        );
        assert!(registry.deferred_rejection_of(client, trade).is_none());
        assert!(!registry.verification_is_due(client, trade));
        assert!(registry.has_retry_obligation());
        assert_eq!(registry.attempt_id(client, trade), Some(first));
        assert!(!registry.resolve_readable(client, trade, None));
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
        assert!(!registry.resolve_readable(client, trade, None));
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
        assert!(!registry.is_projected(client, trade));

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

        assert!(registry.resolve_readable(client, trade, None));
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
        registry.record_ws_notice(
            trade,
            FillNotice {
                instrument: Some(InstrumentId::from("POS.KALSHI")),
                order: None,
                ticker: "POS".into(),
                ts_event: UnixNanos::from(ts),
                sequence: 1,
                version: 0,
                covered_version: None,
                rest_covered: false,
                malformed_order: false,
                contributed: None,
            },
        );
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
        let (replay, replay_version) = noticed(&mut registry, "T1", 332);
        registry.note_execution_time(instrument, UnixNanos::from(332));
        registry.cover_validated(&[(replay, replay_version, UnixNanos::from(332))], &[]);
        assert_eq!(
            registry.coverage_time(instrument),
            Some(UnixNanos::from(332)),
            "the replay's own evidence does not restore the consumed 06:00"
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
        let (replay, replay_version) = noticed(&mut registry, "T1", 332);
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
        let reading = registry.observe_candidate(client, trade, zero, true);
        assert!(reading.expectation.is_none());
        assert!(!reading.source_eligible);
        assert!(reading.candidate_blocked);
        assert_eq!(registry.expectation(client, trade), None);
        assert!(!registry.credits_installed(client, trade));

        let mut other = priced;
        other.quantity = Quantity::from("1");
        registry.observe_candidate(client, trade, other, true);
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
        registry.adopt_rest(
            client,
            trade,
            Some(priced.instrument_id),
            priced.venue_order_id,
        );
        assert_eq!(registry.expectation(client, trade), Some(priced));
        assert!(registry.verification_is_due(client, trade));
        registry.install_order_effect(client, trade, priced);
        registry.install_net_effect(client, trade, NetEffect::Committed(priced));
        let zero_net = rust_decimal::Decimal::ZERO;
        assert!(
            registry.can_discharge(client, trade, u64::MAX, Some(zero_net), zero_net),
            "the scoped fee is known, and the candidate objection can discharge"
        );
        assert!(
            !registry.credits_installed(client, trade),
            "discharge, not the scoped page, is what removes the candidate objection"
        );
        assert!(
            !registry.can_discharge(client, trade, u64::MAX, None, zero_net),
            "an omitted opening still cannot discharge"
        );
    }
}
