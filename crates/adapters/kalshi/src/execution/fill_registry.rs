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
    lookback: UnixNanos,
    venue_order_id: Option<VenueOrderId>,
    instrument_id: Option<InstrumentId>,
    economics: Option<FillTerms>,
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
            lookback,
            venue_order_id: None,
            instrument_id: None,
            economics: None,
        }
    }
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
    /// Later contributing order source time. Independent of a fill's searchable floor.
    ///
    /// Recorded only while this instrument already has a fill notice or a coverage
    /// summary, so the first summary can keep a later contributing time. A maximum
    /// taken before either exists is not evidence and must not skip a later volume
    /// check. Design:117.
    position_source: HashMap<InstrumentId, UnixNanos>,
    /// Next notice version. Zero is never assigned.
    notice_version: u64,
    wake: Option<Wake>,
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

    /// Publication or exact Cache receipt. A private send is not a proof. Design:144.
    #[cfg(test)]
    pub(super) fn proof_of(&self, client: ClientOrderId, trade: TradeId) -> Option<ProofSource> {
        self.bound.get(&(client, trade)).and_then(|row| row.proof)
    }

    /// Inclusive lookback pinned on the bound row. Design:144.
    #[cfg(test)]
    pub(super) fn lookback_of(&self, client: ClientOrderId, trade: TradeId) -> Option<UnixNanos> {
        self.bound.get(&(client, trade)).map(|row| row.lookback)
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
        match row.economics {
            Some(existing) if existing != terms => {
                // Two observations of the same fill disagree. Recovery investigates. Design:57.
                row.verification_due = true;
            }
            _ => row.economics = Some(terms),
        }
    }

    pub(super) fn economics(&self, client: ClientOrderId, trade: TradeId) -> Option<FillTerms> {
        self.bound
            .get(&(client, trade))
            .and_then(|row| row.economics)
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
                && row.state != ApplicationState::Accepted
                && let Some(id) = row.instrument_id
            {
                ids.insert(id);
            }
        }
        ids
    }

    /// A fill obligation still pins the recovery window. Design:592, Design:68.
    pub(super) fn has_open_fill_debt(&self) -> bool {
        self.has_uncovered_notice() || self.has_application_debt()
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

    /// Drop REST intake whose bound key is already `Accepted`. Design:33, Design:57.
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
            self.rest.remove(&trade);
        }
    }

    /// Earliest unresolved fill time. Design:68.
    pub(super) fn obligation_floor(&self) -> Option<UnixNanos> {
        let notice = self.earliest_notice();
        let rest = self.rest.values().map(|row| row.ts_event).min();
        let bound = self
            .bound
            .values()
            .filter(|row| row.owned && row.state != ApplicationState::Accepted)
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
            return;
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

    /// The worker adopted the row onto a bound key. One copy of the obligation remains.
    pub(super) fn adopt_rest(&mut self, trade: TradeId) {
        self.rest.remove(&trade);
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
        self.notices.insert(trade, notice);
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
        row.verification_due = false;
        // Accepted is application. It does not mean the private base already contains
        // the quantity. The worker marks inclusion when it projects the fill.
        row.lookback = if row.lookback == UnixNanos::default() {
            lookback
        } else {
            row.lookback.min(lookback)
        };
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

        match lookup {
            CacheLookup::Exact => false,
            CacheLookup::Conflict | CacheLookup::Unavailable => {
                row.verification_due = true;
                // Contradictory evidence needs a fresh venue read, not the retained pass.
                self.wake(false);
                true
            }
            CacheLookup::Missing => {
                row.state = ApplicationState::Declined;
                row.verification_due = false;
                row.attempt = Some(event_id);
                self.wake(false);
                true
            }
        }
    }

    /// Owner hydration from fill events already on a Cache order. Seeds replay suppression.
    pub(super) fn hydrate_order(&mut self, order: &OrderAny) {
        use nautilus_model::events::OrderEventAny;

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
            let row = self
                .bound
                .entry((order.client_order_id(), trade))
                .or_insert_with(|| BoundFill::noticed(fill.ts_event, owned));
            let terms = FillTerms {
                side: fill.order_side,
                quantity: fill.last_qty,
                price: fill.last_px,
                commission,
                venue_order_id: fill.venue_order_id,
                instrument_id: fill.instrument_id,
            };
            if let Some(expected) = row.economics
                && expected != terms
            {
                // Conflicting economics stay unresolved. Design:57, root 6.
                row.verification_due = true;
                continue;
            }
            // Pending is not skipped. Reconnect hydration records the exact receipt.
            // Design:45-46, root 6. A timer must not enqueue another copy.
            let client = order.client_order_id();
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
            && found.instrument_id == terms.instrument_id;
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

    /// Order source time retained for a later position check. Not a fill floor.
    pub(super) fn position_source_time(&self, instrument: InstrumentId) -> Option<UnixNanos> {
        self.position_source.get(&instrument).copied()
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
    /// The source time is kept when a notice exists and no summary exists yet, so
    /// the first REST seed is not the only timestamp a later position check can see
    /// when the order plan is absent. It is not recorded before either a notice or
    /// a summary exists. Design:117.
    pub(super) fn note_execution_time(&mut self, instrument: InstrumentId, source_ts: UnixNanos) {
        let noticed = self
            .notices
            .values()
            .any(|notice| notice.instrument == Some(instrument));
        let summarized = self.coverage.contains_key(&instrument);
        if !noticed && !summarized {
            return;
        }
        let slot = self.position_source.entry(instrument).or_insert(source_ts);
        *slot = (*slot).max(source_ts);
        if let Some(timestamp) = self.coverage.get_mut(&instrument) {
            *timestamp = (*timestamp).max(source_ts);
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
            if let Some(instrument) = notice.instrument {
                // The REST seed stays the summary when no position instrument is
                // cleared and the notice is not yet Accepted. A later order source
                // is `position_source`, not this seed and not `notice.ts_event`.
                self.coverage
                    .entry(instrument)
                    .and_modify(|timestamp| *timestamp = (*timestamp).max(*rest_ts))
                    .or_insert(*rest_ts);
            }
        }
        // Clear the position summary first. Accepted retirement restores it.
        // Retiring first and erasing last drops a time the next position replay needs.
        for instrument in position_instruments {
            self.coverage.remove(instrument);
        }
        self.retire_covered_accepted();
    }

    /// Drop notices whose current version was covered and whose bound key is `Accepted`.
    ///
    /// A newer version of the same fill is not this retirement. Unaccepted notices stay.
    pub(super) fn retire_covered_accepted(&mut self) {
        let accepted: Vec<(TradeId, Option<InstrumentId>, UnixNanos)> =
            self.notices
                .iter()
                .filter(|(_, notice)| {
                    notice.version != 0
                        && notice.rest_covered
                        && notice.covered_version == Some(notice.version)
                })
                .filter_map(|(trade, notice)| {
                    let proved = self.bound.iter().any(|((_, id), row)| {
                        id == trade && row.state == ApplicationState::Accepted
                    });
                    proved.then_some((*trade, notice.instrument, notice.ts_event))
                })
                .collect();

        for (trade, instrument, ts_event) in accepted {
            self.notices.remove(&trade);
            if let Some(instrument) = instrument {
                let restored = self
                    .position_source
                    .get(&instrument)
                    .copied()
                    .map_or(ts_event, |source| source.max(ts_event));
                self.coverage
                    .entry(instrument)
                    .and_modify(|timestamp| *timestamp = (*timestamp).max(restored))
                    .or_insert(restored);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use nautilus_model::identifiers::{ClientOrderId, InstrumentId, TradeId};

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
}
