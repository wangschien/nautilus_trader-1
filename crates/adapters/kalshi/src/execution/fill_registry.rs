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
    sync::{Arc, Mutex},
};

use nautilus_core::{UUID4, UnixNanos};
use nautilus_model::{
    enums::OrderSide,
    identifiers::{ClientOrderId, InstrumentId, TradeId, VenueOrderId},
    orders::{Order, OrderAny},
    types::{Money, Price, Quantity},
};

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
}

#[derive(Clone, Debug)]
struct BoundFill {
    state: ApplicationState,
    /// Outstanding attempt. Published to readers only after a successful enqueue.
    attempt: Option<UUID4>,
    /// Set between reservation and commit/abort. Not visible as `Pending`.
    reserved: Option<ApplicationState>,
    reserved_attempt: Option<UUID4>,
    /// The private order already has this fill applied. Design:106, root 2.
    order_included: bool,
    /// The private signed net already has this fill's quantity. Design:106, root 2.
    net_included: bool,
    /// Strategy-owned delivery. External report rows do not block admission.
    owned: bool,
    proof: Option<ProofSource>,
    verification_due: bool,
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
    /// Publication witness. Not REST coverage, private inclusion, or a grant.
    ///
    /// An incomplete publication leaves this empty. It does not invent terms.
    applied: Option<FillTerms>,
    /// An Accepted effect is unproved. `record_positive` must not clear it.
    /// A later exact collection still can.
    credit_withheld: bool,
}

impl BoundFill {
    fn noticed(lookback: UnixNanos, owned: bool) -> Self {
        Self {
            state: ApplicationState::Noticed,
            attempt: None,
            reserved: None,
            reserved_attempt: None,
            order_included: false,
            net_included: false,
            owned,
            proof: None,
            verification_due: false,
            deferred_rejection: None,
            conflicted_attempt: None,
            lookback,
            venue_order_id: None,
            instrument_id: None,
            economics: None,
            applied: None,
            credit_withheld: false,
        }
    }
}

/// Owned Accepted evidence that still cannot credit an effect.
fn accepted_unproved(row: &BoundFill) -> bool {
    row.owned
        && row.state == ApplicationState::Accepted
        && (!row.order_included || !row.net_included || row.verification_due || row.credit_withheld)
}

/// One declined row copied under the registry guard before scratch is built.
///
/// The worker rechecks this exact attempt, terms, and inclusion pair before
/// installing. A later positive makes the copy stale.
#[derive(Clone, Copy, Debug)]
pub(super) struct RollbackCandidate {
    pub client: ClientOrderId,
    pub trade: TradeId,
    pub order_included: bool,
    pub net_included: bool,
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
    /// Orders `hydrate_order` examined. A visit is not a receipt.
    #[cfg(test)]
    hydrated_orders: Vec<ClientOrderId>,
}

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

    /// Inclusion flags for every bound key. The rollback snapshot reads these
    /// after the registry guard is released.
    #[cfg(test)]
    pub(super) fn inclusion_flags(&self) -> Vec<(ClientOrderId, TradeId, bool, bool)> {
        let mut flags: Vec<_> = self
            .bound
            .iter()
            .map(|((client, trade), row)| (*client, *trade, row.order_included, row.net_included))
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

    /// True when this fill is already in the private order projection or positively proved.
    ///
    /// A successful send sets order inclusion and contributes nothing to final accounting.
    /// Final accounting is the set of `Accepted` keys. Design:106.
    pub(super) fn is_projected(&self, client: ClientOrderId, trade: TradeId) -> bool {
        self.bound
            .get(&(client, trade))
            .is_some_and(|row| row.order_included || row.state == ApplicationState::Accepted)
    }

    /// The private order already contains this fill.
    pub(super) fn is_order_included(&self, client: ClientOrderId, trade: TradeId) -> bool {
        self.bound
            .get(&(client, trade))
            .is_some_and(|row| row.order_included)
    }

    /// The private signed net already contains this fill.
    pub(super) fn is_net_included(&self, client: ClientOrderId, trade: TradeId) -> bool {
        self.bound
            .get(&(client, trade))
            .is_some_and(|row| row.net_included)
    }

    /// Both projections. Kept for callers that mean "the base already counted this fill".
    pub(super) fn is_included(&self, client: ClientOrderId, trade: TradeId) -> bool {
        self.is_order_included(client, trade) && self.is_net_included(client, trade)
    }

    /// Owned `Accepted` keys missing order inclusion or signed-net inclusion.
    ///
    /// Acceptance ends delivery. It does not prove either private effect.
    /// Withheld credit stays missing even when both flags were set.
    pub(super) fn has_missing_accepted_inclusion(&self) -> bool {
        self.bound.values().any(accepted_unproved)
    }

    /// Same rows as [`Self::has_missing_accepted_inclusion`], with their keys.
    pub(super) fn missing_accepted_keys(&self) -> Vec<(ClientOrderId, TradeId)> {
        self.bound
            .iter()
            .filter(|(_, row)| accepted_unproved(row))
            .map(|(key, _)| *key)
            .collect()
    }

    /// A missing Accepted effect may use this candidate.
    ///
    /// Absent and non-Accepted rows stay on the existing send and retry checks.
    /// A time-only comparison is not equality. Applied evidence and the scoped
    /// expectation are separate facts.
    pub(super) fn accepts_projection(
        &self,
        client: ClientOrderId,
        trade: TradeId,
        terms: FillTerms,
    ) -> bool {
        let Some(row) = self.bound.get(&(client, trade)) else {
            return true;
        };
        if row.state != ApplicationState::Accepted {
            return true;
        }
        if row.applied.is_some_and(|applied| applied != terms) {
            return false;
        }
        if self
            .economics(client, trade)
            .is_some_and(|expected| expected != terms)
        {
            return false;
        }
        true
    }

    /// Keep an Accepted effect closed. Does not remove a later exact collection.
    pub(super) fn withhold_credit(&mut self, client: ClientOrderId, trade: TradeId) {
        let Some(row) = self.bound.get_mut(&(client, trade)) else {
            return;
        };
        if row.state == ApplicationState::Accepted {
            row.verification_due = true;
            row.credit_withheld = true;
        }
    }

    /// Both effects are on the current base and match the known facts.
    pub(super) fn release_proved_credit(
        &mut self,
        client: ClientOrderId,
        trade: TradeId,
        terms: FillTerms,
    ) {
        let Some(row) = self.bound.get_mut(&(client, trade)) else {
            return;
        };
        if row.state != ApplicationState::Accepted {
            return;
        }
        if !row.order_included || !row.net_included {
            return;
        }
        if row.applied.is_some_and(|applied| applied != terms) {
            return;
        }
        if row.economics.is_some_and(|expected| expected != terms) {
            return;
        }
        row.credit_withheld = false;
        row.verification_due = false;
    }

    /// Store the applied event. Does not write the scoped expectation or inclusion.
    pub(super) fn note_applied(
        &mut self,
        client: ClientOrderId,
        trade: TradeId,
        terms: FillTerms,
        owned_if_new: bool,
    ) {
        let row = self
            .bound
            .entry((client, trade))
            .or_insert_with(|| BoundFill::noticed(terms.ts_event, owned_if_new));
        if row.venue_order_id.is_none() {
            row.venue_order_id = Some(terms.venue_order_id);
        }
        if row.instrument_id.is_none() {
            row.instrument_id = Some(terms.instrument_id);
        }
        match row.applied {
            None => row.applied = Some(terms),
            Some(existing) if existing != terms => {
                row.verification_due = true;
                row.credit_withheld = true;
            }
            Some(_) => {}
        }
    }

    pub(super) fn mark_order_included(&mut self, client: ClientOrderId, trade: TradeId) {
        if let Some(row) = self.bound.get_mut(&(client, trade)) {
            row.order_included = true;
        }
    }

    pub(super) fn mark_net_included(&mut self, client: ClientOrderId, trade: TradeId) {
        if let Some(row) = self.bound.get_mut(&(client, trade)) {
            row.net_included = true;
        }
    }

    /// Bootstrap import: the cached order and the canonical position both contain the fill.
    ///
    /// Design:106. This does not change the application discriminant.
    pub(super) fn mark_included(&mut self, client: ClientOrderId, trade: TradeId) {
        self.mark_order_included(client, trade);
        self.mark_net_included(client, trade);
    }

    pub(super) fn note_economics(
        &mut self,
        client: ClientOrderId,
        trade: TradeId,
        terms: FillTerms,
    ) {
        let Some(row) = self.bound.get_mut(&(client, trade)) else {
            return;
        };
        // A candidate cannot replace its comparator or fill an unknown term by assumption.
        let contradicts_applied = row.applied.is_some_and(|applied| applied != terms);
        let contradicts_economics = row.economics.is_some_and(|existing| existing != terms);
        if contradicts_applied || contradicts_economics {
            row.verification_due = true;
            if row.state == ApplicationState::Accepted {
                row.credit_withheld = true;
            }
            return;
        }
        row.economics = Some(terms);
    }

    pub(super) fn economics(&self, client: ClientOrderId, trade: TradeId) -> Option<FillTerms> {
        let row = self.bound.get(&(client, trade))?;
        if let Some(terms) = row.economics {
            return Some(terms);
        }
        // Bound economics can be empty while the only validated copy is still intake.
        // Trade id alone is not the match. Venue and instrument must agree.
        let venue = row.venue_order_id?;
        let instrument = row.instrument_id?;
        self.scoped_rest_terms(trade, venue, instrument)
    }

    /// Conflicting economics stay unresolved until a later exact receipt. Design:57, root 6.
    pub(super) fn mark_verification_due(&mut self, client: ClientOrderId, trade: TradeId) {
        if let Some(row) = self.bound.get_mut(&(client, trade))
            && row.state != ApplicationState::Accepted
        {
            row.verification_due = true;
        }
    }

    /// Declined rows whose provisional order or net effect is still installed. Design:108.
    pub(super) fn declined_provisional(&self) -> Vec<(ClientOrderId, TradeId, bool, bool)> {
        self.bound
            .iter()
            .filter(|(_, row)| {
                row.state == ApplicationState::Declined
                    && (row.order_included || row.net_included)
                    && !row.verification_due
            })
            .map(|((client, trade), row)| (*client, *trade, row.order_included, row.net_included))
            .collect()
    }

    /// Verified declined rows with installed effects. A copy authorizes no write.
    pub(super) fn rollback_candidates(&self) -> Vec<RollbackCandidate> {
        self.declined_provisional()
            .into_iter()
            .filter_map(|(client, trade, order_included, net_included)| {
                let row = self.bound.get(&(client, trade))?;
                Some(RollbackCandidate {
                    client,
                    trade,
                    order_included,
                    net_included,
                    terms: row.economics,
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
                    && row.order_included == candidate.order_included
                    && row.net_included == candidate.net_included
                    && row.economics == candidate.terms
                    && row.attempt == candidate.attempt
                    && (row.order_included || row.net_included)
            })
    }

    /// Clears provisional flags after the order, net, and hold were rebuilt together.
    pub(super) fn commit_rollback(&mut self, client: ClientOrderId, trade: TradeId) {
        if let Some(row) = self.bound.get_mut(&(client, trade))
            && row.state == ApplicationState::Declined
        {
            row.order_included = false;
            row.net_included = false;
        }
    }

    pub(super) fn has_identity_conflict(&self) -> bool {
        self.identity_conflict
    }

    pub(super) fn has_unclassified_intake(&self) -> bool {
        self.identity_conflict || !self.rest_rows().is_empty()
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
                && (row.state != ApplicationState::Accepted || accepted_unproved(row))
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

    /// Copy full terms onto each compatible bound row.
    ///
    /// Returns false when any row still needs the intake copy. A disagreement
    /// keeps the first expectation and withholds Accepted credit.
    fn preserve_validated_terms(&mut self, trade: TradeId, intake: &RestIntake) -> bool {
        let Some(terms) = intake.terms else {
            return false;
        };
        let keys: Vec<(ClientOrderId, TradeId)> = self
            .bound
            .iter()
            .filter(|((_, id), _)| *id == trade)
            .map(|(key, _)| *key)
            .collect();
        if keys.is_empty() {
            return false;
        }
        let mut preserved = true;
        for key in keys {
            let Some(row) = self.bound.get_mut(&key) else {
                continue;
            };
            if intake_conflicts_binding(intake, row.venue_order_id, row.instrument_id) {
                preserved = false;
                continue;
            }
            match row.economics {
                Some(existing) if existing != terms => {
                    row.verification_due = true;
                    if row.state == ApplicationState::Accepted {
                        row.credit_withheld = true;
                    }
                    preserved = false;
                }
                None => {
                    row.economics = Some(terms);
                    if row.venue_order_id.is_none() {
                        row.venue_order_id = Some(terms.venue_order_id);
                    }
                    if row.instrument_id.is_none() {
                        row.instrument_id = Some(terms.instrument_id);
                    }
                    if row.applied.is_some_and(|applied| applied != terms) {
                        row.verification_due = true;
                        row.credit_withheld = true;
                    }
                }
                Some(_) => {
                    if row.applied.is_some_and(|applied| applied != terms) {
                        row.verification_due = true;
                        row.credit_withheld = true;
                    }
                }
            }
        }
        preserved
    }

    /// Lower every compatible bound floor. A conflict does not take the time.
    ///
    /// Terms stay where they already are. Callers that discard the intake copy
    /// use [`Self::transfer_intake_floor`] so the expectation moves first.
    fn lower_bound_floors(&mut self, trade: TradeId, intake: &RestIntake) -> bool {
        let keys: Vec<(ClientOrderId, TradeId)> = self
            .bound
            .iter()
            .filter(|((_, id), _)| *id == trade)
            .map(|(key, _)| *key)
            .collect();
        if keys.is_empty() {
            return false;
        }
        let mut blocked = false;
        for key in &keys {
            let Some(row) = self.bound.get(key) else {
                continue;
            };
            if intake_conflicts_binding(intake, row.venue_order_id, row.instrument_id)
                || row
                    .economics
                    .is_some_and(|existing| intake.terms.is_some_and(|terms| existing != terms))
            {
                blocked = true;
            }
        }
        for key in &keys {
            let Some(row) = self.bound.get_mut(key) else {
                continue;
            };
            if intake_conflicts_binding(intake, row.venue_order_id, row.instrument_id) {
                continue;
            }
            row.lookback = tighten_lookback(row.lookback, intake.ts_event);
        }
        !blocked
    }

    /// Move this intake's minimum, and its terms when the row has none, onto
    /// each compatible bound row. The caller deletes the copy only on `true`.
    fn transfer_intake_floor(&mut self, trade: TradeId, intake: &RestIntake) -> bool {
        let safe = self.lower_bound_floors(trade, intake);
        if !safe {
            return false;
        }
        let keys: Vec<(ClientOrderId, TradeId)> = self
            .bound
            .iter()
            .filter(|((_, id), _)| *id == trade)
            .map(|(key, _)| *key)
            .collect();
        for key in keys {
            let Some(row) = self.bound.get_mut(&key) else {
                continue;
            };
            if row.economics.is_none() {
                if let Some(terms) = intake.terms {
                    row.economics = Some(terms);
                    if row.venue_order_id.is_none() {
                        row.venue_order_id = Some(terms.venue_order_id);
                    }
                    if row.instrument_id.is_none() {
                        row.instrument_id = Some(terms.instrument_id);
                    }
                    if row.applied.is_some_and(|applied| applied != terms) {
                        row.verification_due = true;
                        row.credit_withheld = true;
                    }
                }
            }
        }
        true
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
            if self.transfer_intake_floor(trade, &intake) {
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
                row.owned && (row.state != ApplicationState::Accepted || accepted_unproved(row))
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
        if row.state == ApplicationState::Declined && (row.order_included || row.net_included) {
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
            };
            if arrival.terms.is_none() {
                let safe = self.lower_bound_floors(trade, &arrival);
                if safe && !self.rest.contains_key(&trade) {
                    return;
                }
            } else {
                let _ = self.lower_bound_floors(trade, &arrival);
                if self.preserve_validated_terms(trade, &arrival) && !self.rest.contains_key(&trade)
                {
                    return;
                }
            }
        }
        let entry = self.rest.entry(trade).or_insert_with(|| RestIntake {
            ticker: ticker.to_string(),
            venue_order_id: venue_order_id.to_string(),
            ts_event,
            terms,
        });
        if entry.venue_order_id.is_empty() && !venue_order_id.is_empty() {
            entry.venue_order_id = venue_order_id.to_string();
        }
        if entry.terms.is_none() {
            entry.terms = terms;
        }
        entry.ts_event = entry.ts_event.min(ts_event);
        if entry.ticker.is_empty() {
            entry.ticker = ticker.to_string();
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
            if self.transfer_intake_floor(trade, &intake) {
                self.rest.remove(&trade);
            }
            return;
        };
        if !rest_terms_match(&intake, terms, instrument, venue) {
            return;
        }
        let transfer = {
            let Some(row) = self.bound.get_mut(&(client, trade)) else {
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
            match row.economics {
                Some(existing) if existing != terms => {
                    // The first expectation stays. A contradiction does not overwrite it
                    // and cannot raise the floor. Accepted evidence stays withheld.
                    row.verification_due = true;
                    if row.state == ApplicationState::Accepted {
                        row.credit_withheld = true;
                    }
                    row.lookback = tighten_lookback(row.lookback, intake.ts_event);
                    false
                }
                None => {
                    row.economics = Some(terms);
                    if row.venue_order_id.is_none() {
                        row.venue_order_id = Some(terms.venue_order_id);
                    }
                    if row.instrument_id.is_none() {
                        row.instrument_id = Some(terms.instrument_id);
                    }
                    if row.applied.is_some_and(|applied| applied != terms) {
                        row.verification_due = true;
                        row.credit_withheld = true;
                    }
                    row.lookback = tighten_lookback(row.lookback, intake.ts_event);
                    true
                }
                Some(_) => {
                    if row.applied.is_some_and(|applied| applied != terms) {
                        row.verification_due = true;
                        row.credit_withheld = true;
                    }
                    row.lookback = tighten_lookback(row.lookback, intake.ts_event);
                    true
                }
            }
        };
        if transfer {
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
            && !row.order_included
            && !row.net_included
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
        // A Declined retry needs a clear predecessor. Verification without proof,
        // Conflict, or effects still installed are not a reservation.
        if row.state == ApplicationState::Declined
            && (row.verification_due
                || row.conflicted_attempt.is_some()
                || row.proof.is_some()
                || row.deferred_rejection.is_some()
                || row.order_included
                || row.net_included)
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
        let row = self
            .bound
            .entry((client, trade))
            .or_insert_with(|| BoundFill::noticed(lookback, owned_if_new));
        let already = row.state == ApplicationState::Accepted;
        let owned = row.owned;
        row.state = ApplicationState::Accepted;
        row.proof = Some(source);
        row.attempt = None;
        row.reserved = None;
        row.reserved_attempt = None;
        // A conflicting applied event or expectation stays unproved. An exact
        // receipt clears that only when the caller has already released it.
        if !row.credit_withheld {
            row.verification_due = false;
        }
        row.deferred_rejection = None;
        row.conflicted_attempt = None;
        // Accepted is application. It does not mean the private base already contains
        // the quantity. The worker marks inclusion when it projects the fill.
        // A known floor only moves earlier. A cache time does not replace a scoped one.
        row.lookback = if row.lookback == UnixNanos::default() {
            lookback
        } else {
            row.lookback.min(lookback)
        };
        if let Some(intake) = intake.as_ref() {
            if !intake_conflicts_binding(intake, row.venue_order_id, row.instrument_id) {
                row.lookback = tighten_lookback(row.lookback, intake.ts_event);
            }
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
    ) -> bool {
        if lookup == CacheLookup::Exact {
            return self.record_positive(client, trade, ProofSource::CacheReceipt, lookback, true);
        }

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

        match lookup {
            CacheLookup::Exact => false,
            CacheLookup::Conflict => {
                // A conflicting receipt ends deferred absence authority. It does not
                // decline, roll back, or retry. The key stays unresolved.
                row.conflicted_attempt = Some(event_id);
                row.deferred_rejection = None;
                row.verification_due = true;
                self.wake(false);
                true
            }
            CacheLookup::Unavailable => {
                // Only this arm creates deferred negative evidence: the attempt is
                // Pending and the Cache lookup itself failed.
                row.deferred_rejection = Some(event_id);
                row.verification_due = true;
                self.wake(false);
                true
            }
            CacheLookup::Missing => {
                row.deferred_rejection = None;
                row.state = ApplicationState::Declined;
                row.verification_due = false;
                row.attempt = Some(event_id);
                self.wake(false);
                true
            }
        }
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
        let terms = self.economics(client, trade);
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
                    && row.state == ApplicationState::Pending
                {
                    // The readable Conflict belongs to the attempt still Pending.
                    row.conflicted_attempt = row.attempt;
                    row.deferred_rejection = None;
                }
                self.mark_verification_due(client, trade);
                false
            }
            CacheLookup::Missing => self.spend_deferred_rejection(client, trade),
            CacheLookup::Unavailable => false,
        }
    }

    /// Spend a deferred rejection once, and only if it still names this attempt.
    fn spend_deferred_rejection(&mut self, client: ClientOrderId, trade: TradeId) -> bool {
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
        row.deferred_rejection = None;
        row.state = ApplicationState::Declined;
        row.verification_due = false;
        row.attempt = Some(recorded);
        self.wake(false);
        true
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
                let row = self
                    .bound
                    .entry((order.client_order_id(), trade))
                    .or_insert_with(|| BoundFill::noticed(fill.ts_event, owned));
                if row.state != ApplicationState::Accepted {
                    row.verification_due = true;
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
            let row = self
                .bound
                .entry((order.client_order_id(), trade))
                .or_insert_with(|| BoundFill::noticed(lookback, owned));
            let economics_disagree = row.economics.is_some_and(|expected| expected != terms);
            let applied_disagrees = row.applied.is_some_and(|applied| applied != terms);
            if rest_disagrees || economics_disagree || applied_disagrees {
                // Conflicting scoped evidence stays unresolved. Design:57, root 6.
                // The cache event's time is not a substitute for the scoped floor.
                // It also cannot certify a private projection.
                row.verification_due = true;
                if row.state == ApplicationState::Accepted {
                    row.credit_withheld = true;
                }
                let expected_ts = row
                    .economics
                    .map(|expected| expected.ts_event)
                    .or_else(|| scoped.map(|expected| expected.ts_event));
                if let Some(expected_ts) = expected_ts {
                    row.lookback = tighten_lookback(row.lookback, expected_ts);
                }
                if let Some(intake) = intake.as_ref() {
                    let venue = scoped
                        .map(|expected| expected.venue_order_id)
                        .or(Some(fill.venue_order_id));
                    let instrument = scoped
                        .map(|expected| expected.instrument_id)
                        .or(Some(fill.instrument_id));
                    if !intake_conflicts_binding(intake, venue, instrument) {
                        row.lookback = tighten_lookback(row.lookback, intake.ts_event);
                    }
                }
                continue;
            }
            // Pending is not skipped. Reconnect hydration records the exact receipt.
            // Design:45-46, root 6. A timer must not enqueue another copy.
            let client = order.client_order_id();
            if let Some(row) = self.bound.get_mut(&(client, trade))
                && row.applied.map_or(true, |applied| applied == terms)
                && row.economics.map_or(true, |expected| expected == terms)
            {
                // This receipt matches the known facts. It does not prove a
                // projection that was withheld for a different page.
                row.credit_withheld = false;
            }
            self.record_positive(
                client,
                trade,
                ProofSource::CacheReceipt,
                fill.ts_event,
                owned,
            );
            if let Some(row) = self.bound.get_mut(&(client, trade)) {
                if row.economics.is_none() {
                    row.economics = Some(terms);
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

    /// Cover only the versions a scoped collection just matched.
    ///
    /// `version == 0` is not evidence. A sequence-zero row is not covered by being zero,
    /// and a version that is no longer current stays uncovered. Position instruments
    /// drop their summary so the next volume check uses orders. Unaccepted notices stay.
    pub(super) fn cover_validated(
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
        self.retire_authorized(validated);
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

    /// Retire only the versions `authorized` names, and only when the bound fill is `Accepted`.
    ///
    /// Scanning every saved `rest_covered` flag would let a later pass erase a
    /// notice whose source order that pass discarded. An Accepted notice retired
    /// here may seed the next position summary from its own contribution.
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
                    let proved = self.bound.iter().any(|((_, id), row)| {
                        id == trade && row.state == ApplicationState::Accepted
                    });
                    proved.then_some((
                        *trade,
                        notice.instrument,
                        notice.ts_event,
                        notice.contributed,
                    ))
                })
                .collect();

        for (trade, instrument, ts_event, contributed) in accepted {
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
}

#[cfg(test)]
mod tests {
    use nautilus_model::identifiers::{ClientOrderId, InstrumentId, TradeId};
    use rstest::rstest;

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
        ));
        assert!(registry.state(client, trade).is_none());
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
}
