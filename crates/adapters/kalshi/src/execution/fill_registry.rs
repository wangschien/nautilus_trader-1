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
    collections::HashMap,
    sync::{Arc, Mutex},
};

use nautilus_core::{UUID4, UnixNanos};
use nautilus_model::{
    identifiers::{ClientOrderId, InstrumentId, TradeId, VenueOrderId},
    orders::{Order, OrderAny},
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

/// Retained WebSocket or pre-bind venue evidence. This is not an application state.
#[derive(Clone, Copy, Debug)]
pub(super) struct FillNotice {
    pub instrument: Option<InstrumentId>,
    pub order: Option<VenueOrderId>,
    pub ts_event: UnixNanos,
    pub sequence: u64,
    /// REST has validated this notice. It stays until the bound key is `Accepted`.
    pub rest_covered: bool,
}

#[derive(Clone, Debug)]
struct BoundFill {
    state: ApplicationState,
    /// Outstanding attempt. Published to readers only after a successful enqueue.
    attempt: Option<UUID4>,
    /// Set between reservation and commit/abort. Not visible as `Pending`.
    reserved: Option<ApplicationState>,
    reserved_attempt: Option<UUID4>,
    included: bool,
    /// Strategy-owned delivery. External report rows do not block admission.
    owned: bool,
    proof: Option<ProofSource>,
    verification_due: bool,
    lookback: UnixNanos,
    venue_order_id: Option<VenueOrderId>,
    instrument_id: Option<InstrumentId>,
}

impl BoundFill {
    fn noticed(lookback: UnixNanos, owned: bool) -> Self {
        Self {
            state: ApplicationState::Noticed,
            attempt: None,
            reserved: None,
            reserved_attempt: None,
            included: false,
            owned,
            proof: None,
            verification_due: false,
            lookback,
            venue_order_id: None,
            instrument_id: None,
        }
    }
}

/// One registry per execution client. The same instance survives stop and reconnect.
#[derive(Debug, Default)]
pub(super) struct FillRegistry {
    bound: HashMap<(ClientOrderId, TradeId), BoundFill>,
    notices: HashMap<TradeId, FillNotice>,
    /// Instrument time of retired fill evidence, for position-notice checks only.
    coverage: HashMap<InstrumentId, UnixNanos>,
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

    /// True when this fill is already in the private projection or positively proved.
    ///
    /// A successful send sets `included` and contributes nothing to final accounting.
    /// Final accounting is the set of `Accepted` keys.
    pub(super) fn is_projected(&self, client: ClientOrderId, trade: TradeId) -> bool {
        self.bound
            .get(&(client, trade))
            .is_some_and(|row| row.included || row.state == ApplicationState::Accepted)
    }

    /// The private order or net base already contains this fill's quantity.
    pub(super) fn is_included(&self, client: ClientOrderId, trade: TradeId) -> bool {
        self.bound
            .get(&(client, trade))
            .is_some_and(|row| row.included)
    }

    /// Mark the private projection. This does not change the application discriminant.
    pub(super) fn mark_included(&mut self, client: ClientOrderId, trade: TradeId) {
        if let Some(row) = self.bound.get_mut(&(client, trade)) {
            row.included = true;
        }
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
            row.owned
                && (row.state == ApplicationState::Declined || row.verification_due)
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
        if row.state == ApplicationState::Declined && row.included {
            return;
        }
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

    /// Worker: publish `Pending` after the channel accepted the event.
    pub(super) fn commit_send(&mut self, client: ClientOrderId, trade: TradeId) {
        let Some(row) = self.bound.get_mut(&(client, trade)) else {
            return;
        };
        row.attempt = row.reserved_attempt.take();
        row.reserved = None;
        row.state = ApplicationState::Pending;
        row.included = true;
    }

    /// Worker: channel rejection restores the exact predecessor. No private effect is installed.
    pub(super) fn abort_send(&mut self, client: ClientOrderId, trade: TradeId) {
        let Some(row) = self.bound.get_mut(&(client, trade)) else {
            return;
        };
        if let Some(previous) = row.reserved.take() {
            row.state = previous;
        }
        row.reserved_attempt = None;
        row.included = false;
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
            let row = self
                .bound
                .entry((order.client_order_id(), trade))
                .or_insert_with(|| BoundFill::noticed(fill.ts_event, owned));
            if row.reserved.is_some() || row.state == ApplicationState::Pending {
                continue;
            }
            // Acceptance does not mean the private base already contains the quantity.
            // A restored order can be proved while the projection still owes the delta.
            row.state = ApplicationState::Accepted;
            row.proof = Some(ProofSource::CacheReceipt);
            row.owned = owned;
            row.verification_due = false;
            row.attempt = None;
            row.lookback = row.lookback.min(fill.ts_event);
            row.venue_order_id = Some(fill.venue_order_id);
            row.instrument_id = Some(fill.instrument_id);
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

    pub(super) fn has_fill_notice(&self, instrument: InstrumentId) -> bool {
        self.coverage.contains_key(&instrument)
            || self
                .notices
                .values()
                .any(|notice| notice.instrument == Some(instrument))
    }

    /// Uncovered venue evidence still blocks settlement. A REST-covered notice does not.
    pub(super) fn has_market_fill_notice(&self, instrument: InstrumentId) -> bool {
        self.notices.values().any(|notice| {
            !notice.rest_covered && notice.instrument.is_none_or(|id| id == instrument)
        })
    }

    pub(super) fn note_execution_time(&mut self, instrument: InstrumentId, source_ts: UnixNanos) {
        for notice in self.notices.values_mut() {
            if notice.instrument == Some(instrument) {
                notice.ts_event = notice.ts_event.max(source_ts);
            }
        }
        if let Some(timestamp) = self.coverage.get_mut(&instrument) {
            *timestamp = (*timestamp).max(source_ts);
        }
    }

    /// Record REST coverage for notices at or below `cutoff`. Accepted keys may retire.
    ///
    /// A position notice cleared in the same cutoff drops the instrument summary so the next
    /// volume check uses orders. Unaccepted notices stay.
    pub(super) fn mark_rest_covered(&mut self, cutoff: u64, position_instruments: &[InstrumentId]) {
        let staged: Vec<(Option<InstrumentId>, UnixNanos)> = self
            .notices
            .values()
            .filter(|notice| notice.sequence <= cutoff)
            .map(|notice| (notice.instrument, notice.ts_event))
            .collect();
        for (instrument, ts_event) in staged {
            if let Some(instrument) = instrument {
                self.coverage
                    .entry(instrument)
                    .and_modify(|timestamp| *timestamp = (*timestamp).max(ts_event))
                    .or_insert(ts_event);
            }
        }
        for notice in self.notices.values_mut() {
            if notice.sequence <= cutoff {
                notice.rest_covered = true;
            }
        }
        for instrument in position_instruments {
            self.coverage.remove(instrument);
        }
        self.retire_accepted_notices(cutoff);
    }

    /// Drop covered notices whose bound key is already `Accepted`. Unaccepted notices stay.
    pub(super) fn retire_accepted_notices(&mut self, cutoff: u64) {
        let accepted: Vec<(TradeId, Option<InstrumentId>, UnixNanos)> =
            self.notices
                .iter()
                .filter(|(_, notice)| notice.sequence <= cutoff)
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
                self.coverage
                    .entry(instrument)
                    .and_modify(|timestamp| *timestamp = (*timestamp).max(ts_event))
                    .or_insert(ts_event);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use nautilus_model::identifiers::{ClientOrderId, TradeId};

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
}
