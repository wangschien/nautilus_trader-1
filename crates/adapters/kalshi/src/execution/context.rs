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
    sync::{Arc, Mutex, RwLock, atomic::AtomicBool},
};

use anyhow::Context;
use nautilus_common::{cache::Cache, live::dst::time::Instant, messages::ExecutionReport};
use nautilus_core::{Params, UUID4, UnixNanos, time::get_atomic_clock_realtime};
use nautilus_live::{
    ExecutionEventEmitter,
    execution::context::{OrderContext, OrderIdentity},
};
use nautilus_model::{
    enums::{AccountType, OrderSide, OrderStatus, OrderType, PositionSide, TimeInForce},
    events::{
        AccountState, OrderAccepted, OrderCanceled, OrderDenied, OrderEventAny, OrderFilled,
        OrderRejected, OrderSubmitted, OrderUpdated,
    },
    identifiers::{AccountId, ClientOrderId, InstrumentId, StrategyId, TradeId, VenueOrderId},
    instruments::BinaryOption,
    orders::{LimitOrder, Order, OrderAny},
    reports::{FillReport, OrderStatusReport, PositionStatusReport},
    types::{Currency, Money, Price, Quantity},
};
use rust_decimal::Decimal;

/// Design:42, Design:56, root 1. Armed only by a proof. The worker calls [`wait_send_fence`]
/// while it holds the registry lock, after `begin_send` and before `try_send_order_event`.
#[cfg(test)]
struct SendFence {
    armed: bool,
    entered: bool,
    release: bool,
}

#[cfg(test)]
static SEND_FENCE: Mutex<SendFence> = Mutex::new(SendFence {
    armed: false,
    entered: false,
    release: false,
});

/// Owner-first ordering waits before the registry lock. Design:42, Design:56, root 1.
#[cfg(test)]
static OWNER_FIRST: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// Set immediately before `registry.lock` so the owner can see the worker blocked on it.
#[cfg(test)]
static REGISTRY_WAIT: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

#[cfg(test)]
static SEND_FENCE_CV: std::sync::Condvar = std::sync::Condvar::new();

#[cfg(test)]
static SEND_FENCE_HOOK: Mutex<Option<Box<dyn FnOnce() + Send>>> = Mutex::new(None);

/// Close the sender, or let another thread observe the lock, before `try_send`.
///
/// # Panics
///
/// Panics if the fence lock is poisoned.
#[cfg(test)]
pub(super) fn wait_send_fence() {
    let hook = SEND_FENCE_HOOK.lock().expect("send fence").take();
    if let Some(hook) = hook {
        hook();
        let mut fence = SEND_FENCE.lock().expect("send fence");
        fence.armed = false;
        fence.entered = true;
        fence.release = true;
        return;
    }
    let mut fence = SEND_FENCE.lock().expect("send fence");
    if !fence.armed {
        return;
    }
    fence.entered = true;
    SEND_FENCE_CV.notify_all();
    let started = std::time::Instant::now();
    while fence.armed && !fence.release {
        let (guard, timeout) = SEND_FENCE_CV
            .wait_timeout(fence, std::time::Duration::from_secs(5))
            .expect("send fence");
        fence = guard;
        if timeout.timed_out() && started.elapsed() > std::time::Duration::from_secs(5) {
            fence.armed = false;
            break;
        }
    }
}

/// Only this registry's worker enters the fence. Other tests send at the same time.
/// Design:42, root 1.
#[cfg(test)]
static FENCE_REGISTRY: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

#[cfg(test)]
fn bind_send_fence(registry: &Arc<Mutex<FillRegistry>>) {
    FENCE_REGISTRY.store(
        Arc::as_ptr(registry) as usize,
        std::sync::atomic::Ordering::SeqCst,
    );
}

#[cfg(test)]
fn send_fence_targets(registry: &Arc<Mutex<FillRegistry>>) -> bool {
    let target = FENCE_REGISTRY.load(std::sync::atomic::Ordering::SeqCst);
    target != 0 && target == Arc::as_ptr(registry) as usize
}

/// The next reserved send runs `hook` on the worker before `try_send`. Design:42, root 1.
///
/// # Panics
///
/// Panics if the fence lock is poisoned.
#[cfg(test)]
pub(super) fn arm_send_failure(
    registry: &Arc<Mutex<FillRegistry>>,
    hook: impl FnOnce() + Send + 'static,
) {
    bind_send_fence(registry);
    *SEND_FENCE_HOOK.lock().expect("send fence") = Some(Box::new(hook));
    OWNER_FIRST.store(false, std::sync::atomic::Ordering::SeqCst);
    let mut fence = SEND_FENCE.lock().expect("send fence");
    fence.armed = true;
    fence.entered = false;
    fence.release = false;
}

/// Worker-first lock ordering. The owner waits until the worker is inside the send section.
///
/// # Panics
///
/// Panics if the fence lock is poisoned.
#[cfg(test)]
pub(super) fn arm_send_contention(registry: &Arc<Mutex<FillRegistry>>) {
    bind_send_fence(registry);
    *SEND_FENCE_HOOK.lock().expect("send fence") = None;
    OWNER_FIRST.store(false, std::sync::atomic::Ordering::SeqCst);
    REGISTRY_WAIT.store(false, std::sync::atomic::Ordering::SeqCst);
    let mut fence = SEND_FENCE.lock().expect("send fence");
    fence.armed = true;
    fence.entered = false;
    fence.release = false;
}

/// Owner holds the registry lock while the worker, already holding private state, blocks on it.
///
/// Design:42, Design:56, root 1. The wait is before the registry lock. The failure and
/// worker-first fences stay inside the lock, after `begin_send`.
///
/// # Panics
///
/// Panics if the fence lock is poisoned.
#[cfg(test)]
pub(super) fn arm_owner_first(registry: &Arc<Mutex<FillRegistry>>) {
    bind_send_fence(registry);
    *SEND_FENCE_HOOK.lock().expect("send fence") = None;
    OWNER_FIRST.store(true, std::sync::atomic::Ordering::SeqCst);
    REGISTRY_WAIT.store(false, std::sync::atomic::Ordering::SeqCst);
    let mut fence = SEND_FENCE.lock().expect("send fence");
    fence.armed = true;
    fence.entered = false;
    fence.release = false;
}

/// True once the worker is about to take the registry lock under an owner-first fence.
#[cfg(test)]
pub(super) fn registry_wait_started() -> bool {
    REGISTRY_WAIT.load(std::sync::atomic::Ordering::SeqCst)
}

/// Clear a fence so a later test cannot inherit a closed sender or a wait.
///
/// # Panics
///
/// Panics if the fence lock is poisoned.
#[cfg(test)]
pub(super) fn disarm_send_fence() {
    FENCE_REGISTRY.store(0, std::sync::atomic::Ordering::SeqCst);
    *SEND_FENCE_HOOK.lock().expect("send fence") = None;
    OWNER_FIRST.store(false, std::sync::atomic::Ordering::SeqCst);
    REGISTRY_WAIT.store(false, std::sync::atomic::Ordering::SeqCst);
    release_send_fence();
}

/// True once the worker holds the registry lock inside the send section.
///
/// # Panics
///
/// Panics if the fence lock is poisoned.
#[cfg(test)]
pub(super) fn send_fence_entered() -> bool {
    SEND_FENCE.lock().expect("send fence").entered
}

/// Let the reserved send continue. Design:42, Design:56, root 1.
///
/// # Panics
///
/// Panics if the fence lock is poisoned.
#[cfg(test)]
pub(super) fn release_send_fence() {
    let mut fence = SEND_FENCE.lock().expect("send fence");
    fence.release = true;
    fence.armed = false;
    drop(fence);
    SEND_FENCE_CV.notify_all();
}
use serde::Deserialize;

use super::{
    KalshiExecutionSnapshot, ReportOmissions,
    account::{AccountLedger, BalanceAmounts, BalanceObservation},
    fill_registry::{FillNotice, FillRegistry, FillTerms, RollbackCandidate},
    mutation::{Command, PendingMutation},
    reports,
    settlement::SettlementBarrier,
    submit, timestamp,
};
use crate::{
    common::enums::OrderType as VenueOrderType,
    http::models::{
        BookSide, Field, Fill, FixedPoint, MarketPosition, Order as VenueOrder,
        OrderStatus as VenueStatus, OutcomeSide,
    },
};

/// Inputs of one coherent pass that is waiting on delivery or a guard.
///
/// An application wake finishes this pass in place. It does not read REST again.
/// `guards` is the membership captured before this pass's first read. Design:70.
#[derive(Clone, Debug)]
pub(super) struct RetainedAdmission {
    epoch: (u64, u64),
    /// Generation of the worker that collected this pass, captured when that
    /// worker was spawned.
    ///
    /// Retirement compares it with the installed counter. A dropped connect
    /// advances that counter and must not rewrite this stamp, including when
    /// the drop lands after preparation and before retention. Design:102.
    worker_generation: u64,
    session: String,
    notices_sequence: u64,
    started_at: UnixNanos,
    mapped: bool,
    /// The pre-commit amendment check failed. A `true` saved result is not admission.
    order_evidence_rejected: bool,
    /// Set when a claim lands on this pass. Survives later resolution of that claim.
    invalidated: bool,
    /// `PrivateState::mutation_revision` at the moment this pass was retained.
    mutation_revision: u64,
    /// Mutation commands visible before the finish gap. A later command is not these.
    seen_commands: HashSet<UUID4>,
    /// Order terms validated before the finish gap.
    order_evidence: Vec<OrderEvidence>,
    guards: Vec<CapturedGuard>,
    /// Children whose plan in this collection is affirmatively mapped.
    ///
    /// A discarded or unmapped plan is absent. Guard release reads this set.
    /// The whole-pass `mapped` flag still blocks admission and does not veto
    /// a different guard. Finding 2. An empty plan list is not a mapped child.
    mapped_children: HashSet<ClientOrderId>,
    /// Exact versions staged by this pass, with the post-dispatch source binding.
    ///
    /// `finish` rechecks the binding under the registry guard before coverage.
    /// A provisional fill-row match is not this list. Design:101.
    staged_fills: Vec<StagedCoverage>,
    /// Position notices cleared with this collection.
    ///
    /// Their summary is consumed when the notice is staged. `finish` clears it
    /// again, then an Accepted retirement may seed the next summary from that
    /// notice. Design:117.
    position_instruments: Vec<InstrumentId>,
    /// `finish` has already applied the staged versions. A later wake must not
    /// remove the restored position summary again.
    coverage_applied: bool,
    /// Registry occurrence sampled before this pass read. A later objection is newer.
    objection_cutoff: u64,
    /// Validated fill rows from this collection, including no-op replays.
    fill_sources: HashMap<(ClientOrderId, TradeId), FillTerms>,
    /// Explicit current venue nets from this collection. An absent key is not zero.
    current_openings: HashMap<InstrumentId, Decimal>,
    /// Validated pre-settlement contract counts. `None` settlement nets are omitted.
    settlement_openings: HashMap<InstrumentId, Decimal>,
    /// Installed nets captured after dispatch and before this pass settles.
    exposure_before_settlement: HashMap<InstrumentId, Decimal>,
}

/// Reported Cash mark the owner must observe before this session can open.
#[derive(Clone, Debug)]
struct AccountMark {
    event_id: UUID4,
    ts_event: UnixNanos,
    session: String,
}

/// Order terms captured with the collection. A later claim or edit makes them stale.
#[derive(Clone, Debug)]
pub(super) struct OrderEvidence {
    client: ClientOrderId,
    venue: Option<VenueOrderId>,
    status: OrderStatus,
    quantity: Quantity,
    price: Option<Price>,
    filled: Quantity,
    ts_last: UnixNanos,
}

impl OrderEvidence {
    fn capture(order: &OrderAny) -> Self {
        Self {
            client: order.client_order_id(),
            venue: order.venue_order_id(),
            status: order.status(),
            quantity: order.quantity(),
            price: order.price(),
            filled: order.filled_qty(),
            ts_last: order.ts_last(),
        }
    }

    fn matches(&self, order: &OrderAny) -> bool {
        self.client == order.client_order_id()
            && self.venue == order.venue_order_id()
            && self.status == order.status()
            && self.quantity == order.quantity()
            && self.price == order.price()
            && self.filled == order.filled_qty()
            && self.ts_last == order.ts_last()
    }
}

/// A fill row matched during `check_notices`, before this pass stages.
///
/// Not retirement authority and not a market-notice excuse. Only
/// [`StagedCoverage`] from a successful stage may excuse the pre-publication
/// check, and only a row bound to a mapped current source may retire.
/// Design:101.
#[derive(Clone, Debug)]
struct ProvisionalFill {
    trade: TradeId,
    version: u64,
    rest_ts: UnixNanos,
    venue_order: Option<VenueOrderId>,
    terms: Option<FillTerms>,
}

/// One exact version copied when this pass successfully staged notices.
///
/// `client` and `post_dispatch` are set only when the fill's venue order is a
/// surviving mapped plan after `apply_plans`. The market check uses the trade
/// and version. `finish` retires only when that post-dispatch evidence still
/// matches. A fill-row match or a snapshot of every local order is not a
/// substitute. Design:101.
#[derive(Clone, Debug)]
struct StagedCoverage {
    trade: TradeId,
    version: u64,
    rest_ts: UnixNanos,
    client: Option<ClientOrderId>,
    post_dispatch: Option<OrderEvidence>,
    terms: Option<FillTerms>,
}

/// Local identity of one HTTP chunk. Design:70, root 5. Not a fresh UUID.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(super) struct BatchGuardToken {
    pub command: UUID4,
    pub ordinal: u32,
}

/// Chunk membership frozen before the first recovery read. Design:64, Design:70.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct CapturedGuard {
    pub token: BatchGuardToken,
    pub children: Vec<ClientOrderId>,
}

/// Scoped evidence from the collection that is finishing. Design:70, Design:72.
///
/// `orders` and `fills` are the snapshot `ExecutionEngine::reconcile_execution_report`
/// and `reconcile_fill_report` consume for this gap. `holds` is the same collection's
/// reservation map. The worker does not borrow `Cache` under the decision lock.
pub(super) struct GuardEvidence<'a> {
    pub orders: &'a [VenueOrder],
    pub fills: &'a [Fill],
    pub holds: &'a HashMap<super::account::ReservationId, Decimal>,
    pub objection_cutoff: u64,
}

/// The only recovery decision. Ordinary recovery and a retained wake both return this.
///
/// Design:64. No other type may open admission.
#[derive(Debug)]
pub(super) enum RecoveryOutcome {
    Complete,
    Incomplete(anyhow::Error),
}

/// What the caller does after `finish`. It never sets `ready`. Design:100, root 7.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum PassContinuation {
    /// No pass is waiting. Do not revoke a grant that this call did not examine.
    Absent,
    /// The snapshot is current. Only an in-flight application or the barrier remains.
    Waiting,
    /// Mapping, an uncovered command, or an unconfirmed decline still needs venue evidence.
    NeedsVenue,
    /// The session, notice sequence, transport, or receiver changed. Recollect.
    Stale,
    /// `finish` returned [`RecoveryOutcome::Complete`].
    Settled,
}

/// `finish(P)` plus the scheduling continuation. Only `outcome` opens admission.
#[derive(Debug)]
pub(super) struct PassFinish {
    pub outcome: RecoveryOutcome,
    pub continuation: PassContinuation,
}

/// One Application finished while a REST read was still parked.
///
/// The text is the outcome's display. `RecoveryOutcome` is not cloned.
#[cfg(test)]
#[derive(Clone, Debug)]
pub(super) struct InflightFinish {
    pub text: String,
    pub continuation: PassContinuation,
    pub complete: bool,
}

/// One HTTP chunk's admission guard. Membership is the submitted children, not the first id.
///
/// The token is the batch command UUID plus the chunk ordinal. Design:70, Design:72, root 5.
/// The response and its destructor never open admission.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct BatchGuard {
    pub command: UUID4,
    pub ordinal: u32,
    pub children: Vec<ClientOrderId>,
    /// Children whose venue outcome is still unknown. A 429 or a partial omission stays here.
    pub outstanding: Vec<ClientOrderId>,
}

/// Command ids registered by batch submit and batch cancel.
///
/// `insert` and `contains` are the dedup contract for REST command tracking.
/// The chunk token is the `SubmitOrderList` UUID passed by value, not an entry
/// popped from this set. Design:70. Finding 1. Split:119.
#[derive(Debug, Default)]
pub(super) struct BatchCommands {
    known: HashSet<UUID4>,
}

impl BatchCommands {
    /// Returns whether `id` was newly registered. Same contract as `HashSet::insert`.
    pub(super) fn insert(&mut self, id: UUID4) -> bool {
        self.known.insert(id)
    }

    pub(super) fn contains(&self, id: &UUID4) -> bool {
        self.known.contains(id)
    }
}

/// Test-only seam between validation and commit. Not an admission flag.
///
/// `cargo test --lib` can run the producer or a claim while the worker is
/// inside one pass. The production build does not have the field.
#[cfg(test)]
#[derive(Clone, Default)]
pub(super) struct TestGaps {
    commit: Option<std::sync::Arc<dyn Fn() + Send + Sync>>,
    notice: Option<std::sync::Arc<dyn Fn() + Send + Sync>>,
    /// After the transport epoch check and before `apply_collected` takes
    /// private state. Production builds have no field. Design:102.
    prepare: Option<std::sync::Arc<dyn Fn() + Send + Sync>>,
    /// After rollback candidates are copied and before the replacement is installed.
    /// The worker holds private state and does not hold the registry. Production
    /// builds have no field.
    rollback: Option<std::sync::Arc<dyn Fn(RollbackSelection) + Send + Sync>>,
    /// After one fill's order, net, reservation, and Pending UUID are committed.
    /// The hook receives a copy. It must not lock private state or the registry.
    fill_commit: Option<std::sync::Arc<dyn Fn(FillCommit) + Send + Sync>>,
    /// After the installed original and its reservation match, before the
    /// preliminary report or any other fallible send. The hook must not lock
    /// private state.
    original_reserved: Option<std::sync::Arc<dyn Fn(OriginalReservation) + Send + Sync>>,
}

/// Keys the worker has copied for removal and has not installed yet.
#[cfg(test)]
#[derive(Clone, Debug)]
pub(super) struct RollbackSelection {
    pub keys: Vec<(ClientOrderId, TradeId)>,
}

/// Private economics at one fill's guarded commit, copied under the locks already held.
#[cfg(test)]
#[derive(Clone, Debug)]
#[allow(dead_code)]
pub(super) struct FillCommit {
    pub client: ClientOrderId,
    pub trade: TradeId,
    pub filled: Decimal,
    pub leaves: Decimal,
    pub net: Decimal,
    pub locked: Decimal,
    pub order_included: bool,
    pub net_included: bool,
    pub attempt: Option<UUID4>,
    pub reserved: Option<Decimal>,
}

/// Installed original and its client reservation before the next fallible send.
#[cfg(test)]
#[derive(Clone, Debug)]
#[allow(dead_code)]
pub(super) struct OriginalReservation {
    pub client: ClientOrderId,
    pub venue: VenueOrderId,
    pub amount: Option<Decimal>,
    pub status: OrderStatus,
    pub locked: Decimal,
}

/// Private economics at rollback commit, before planning or a balance refresh.
#[cfg(test)]
#[derive(Clone, Debug)]
pub(super) struct RollbackCommit {
    pub filled: Vec<(ClientOrderId, Decimal)>,
    pub leaves: Vec<(ClientOrderId, Decimal)>,
    pub nets: Vec<(InstrumentId, Decimal)>,
    pub holds: Vec<(ClientOrderId, Decimal)>,
    pub locked: Option<Decimal>,
    pub inclusions: Vec<(ClientOrderId, TradeId, bool, bool)>,
    pub installed: bool,
}

#[cfg(test)]
impl std::fmt::Debug for TestGaps {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("TestGaps")
            .field("commit", &self.commit.is_some())
            .field("notice", &self.notice.is_some())
            .field("prepare", &self.prepare.is_some())
            .field("rollback", &self.rollback.is_some())
            .field("fill_commit", &self.fill_commit.is_some())
            .field("original_reserved", &self.original_reserved.is_some())
            .finish()
    }
}

/// One position captured from the canonical seed that actually installed.
///
/// Direct trades and strictly later reconciliation corrections are separate facts.
/// A later Cache read cannot reconstruct this.
#[derive(Clone, Debug)]
pub(super) struct SeedPositionRecord {
    pub account: AccountId,
    pub instrument: InstrumentId,
    pub trades: HashMap<TradeId, Option<(ClientOrderId, FillTerms)>>,
    pub corrections: Vec<UnixNanos>,
}

/// What a venue write is allowed to do while a hard trade fault is latched.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum VenueWrite {
    Create,
    Amend,
    DecreaseOrCancel,
}

/// Why a command cannot proceed. Settlement is stronger than a trade fault.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum CommandBlock {
    Settlement,
    TradeFault,
    Reduction(String),
}

impl CommandBlock {
    pub(super) fn for_create(&self) -> String {
        match self {
            Self::Settlement => "Kalshi submission is blocked by settlement authority".to_owned(),
            Self::TradeFault => "Kalshi submission is blocked by a hard trade fault".to_owned(),
            Self::Reduction(reason) => reason.clone(),
        }
    }

    pub(super) fn for_change(&self) -> String {
        match self {
            Self::Settlement => "Kalshi change is blocked by settlement authority".to_owned(),
            Self::TradeFault => "Kalshi change is blocked by a hard trade fault".to_owned(),
            Self::Reduction(reason) => reason.clone(),
        }
    }
}

/// Reduction inputs captured at preparation. The final check reads live state.
#[derive(Clone, Debug)]
pub(super) struct ReductionGate {
    pub client_order_id: ClientOrderId,
    pub instrument_id: InstrumentId,
    pub strategy_id: StrategyId,
    pub side: OrderSide,
    pub quantity: Decimal,
    pub reduce_only: bool,
    pub position_qty: Option<Decimal>,
    pub accounting_base: u64,
}

impl ReductionGate {
    pub(super) fn from_order(
        order: &OrderAny,
        position_qty: Option<Decimal>,
        accounting_base: u64,
    ) -> Self {
        Self {
            client_order_id: order.client_order_id(),
            instrument_id: order.instrument_id(),
            strategy_id: order.strategy_id(),
            side: order.order_side(),
            quantity: order.quantity().as_decimal(),
            reduce_only: order.is_reduce_only(),
            position_qty,
            accounting_base,
        }
    }
}

#[derive(Clone, Debug, Default)]
pub(super) struct VenueBindings(
    Arc<RwLock<HashMap<VenueOrderId, (OrderIdentity, Option<AccountId>)>>>,
);

impl VenueBindings {
    pub(super) fn get(&self, venue: &VenueOrderId) -> Option<ClientOrderId> {
        self.0
            .read()
            .expect("venue bindings")
            .get(venue)
            .map(|(id, _)| id.client_order_id)
    }

    pub(super) fn proven(&self, venue: VenueOrderId, account: AccountId) -> Option<OrderIdentity> {
        let (identity, owner) = *self.0.read().expect("venue bindings").get(&venue)?;
        (owner == Some(account)).then_some(identity)
    }

    pub(super) fn install(&self, venue: VenueOrderId, order: &OrderAny, owner: Option<AccountId>) {
        let identity = OrderIdentity::from(order);
        let mut bindings = self.0.write().expect("venue bindings");
        if let Some((known, proof)) = bindings.get_mut(&venue)
            && *known == identity
        {
            *proof = owner.or(*proof);
            return;
        }
        bindings.retain(|_, (known, _)| known.client_order_id != identity.client_order_id);
        bindings.insert(venue, (identity, owner));
    }

    pub(super) fn clear_authority(&self) {
        for (_, owner) in self.0.write().expect("venue bindings").values_mut() {
            *owner = None;
        }
    }

    pub(super) fn revoke(&self, client: ClientOrderId) {
        for (identity, owner) in self.0.write().expect("venue bindings").values_mut() {
            if identity.client_order_id == client {
                *owner = None;
            }
        }
    }
}

/// Execution state the private stream uses to turn venue evidence into order events.
#[derive(Debug)]
pub struct PrivateState {
    pub(super) ledger: AccountLedger,
    pub(super) next_balance_attempt: Option<Instant>,
    pub(super) balance_permit: Arc<tokio::sync::Semaphore>,
    pub(super) barrier: Arc<Mutex<SettlementBarrier>>,
    pub(super) orders: HashMap<ClientOrderId, PrivateOrder>,
    pub(super) session: String,
    pub(super) epoch: Option<(u64, u64)>,
    /// Identity of the installed accounting base. Changes only on restore or rebase.
    accounting_base: u64,
    pub(super) start: UnixNanos,
    pub(super) startup_cash: Option<StartupCash>,
    pub(super) startup_initialized: Option<tokio::sync::oneshot::Sender<anyhow::Result<()>>>,
    pub(super) submissions: HashSet<ClientOrderId>,
    pub(super) batches: BatchCommands,
    pub(super) batches_blocking_admission: Vec<BatchGuard>,
    pub(super) mutations: HashMap<ClientOrderId, PendingMutation>,
    pub(super) mutations_dispatched: HashSet<UUID4>,
    pub(super) bindings: VenueBindings,
    pub(super) registry: Arc<Mutex<FillRegistry>>,
    pub(super) positions: HashMap<InstrumentId, Decimal>,
    pub(super) external_leaves: HashMap<(InstrumentId, OrderSide), Decimal>,
    positions_ts: HashMap<InstrumentId, UnixNanos>,
    positions_initialized: bool,
    pub(super) opening_observations: Option<HashMap<InstrumentId, OpeningObservation>>,
    /// Provenance of the successful canonical seed. A failed or skipped seed adds nothing.
    seed_records: Vec<SeedPositionRecord>,
    notices_orders: HashMap<VenueOrderId, OrderNotice>,
    pub(super) notices_positions: HashMap<InstrumentId, PositionNotice>,
    notices_sequence: u64,
    notices_start: Option<UnixNanos>,
    pub(super) reports_admitted: bool,
    /// Fill rows matched by `check_notices` before coverage succeeds.
    ///
    /// Provisional only. A failed position check leaves them populated and they
    /// must not excuse a market notice. `invalidate` keeps them so a later
    /// successful stage in this same pass can still bind. Design:101.
    validated_fills: Vec<ProvisionalFill>,
    /// Exact versions bound by the successful stage of this pass.
    ///
    /// Cleared at the start of `check_notices` and again when coverage does not
    /// stage. The pre-publication market check reads only this set.
    staged_fills: Vec<StagedCoverage>,
    /// Position instruments staged for the final coverage apply.
    staged_positions: Vec<InstrumentId>,
    /// Replacement balance waiting for `Portfolio::update_account` delivery.
    due_account: Option<AccountMark>,
    /// Owner observation of the due mark. Reused only while no replacement is due.
    observed_account: Option<AccountMark>,
    /// Connect's worker installation. Zero means connect has not installed one.
    worker_generation: u64,
    /// Generation whose `stream.run` task was spawned. Stop bumps
    /// `worker_generation` without spawning, so the two differ until the next
    /// successful spawn. A failed spawn never sets this.
    spawned_generation: u64,
    /// Release for `worker_generation`. Stop and failed start leave these unequal.
    released_generation: u64,
    /// Bumped by every claim, including a claim with no retained pass yet.
    mutation_revision: u64,
    /// Retry attempts already eligible before this pass read. `None` is not a streamed collect.
    pub(super) retry_frozen: Option<HashSet<(ClientOrderId, TradeId, UUID4)>>,
    retained: Option<RetainedAdmission>,
    /// Taken after `retain_pass` or after notice validation. Absent in production.
    #[cfg(test)]
    test_gaps: TestGaps,
    /// Commit-time projection from the last rollback. Absent in production.
    #[cfg(test)]
    last_rollback: Option<RollbackCommit>,
    /// Mapped children the last dispatch admitted. An empty plan set is empty here.
    #[cfg(test)]
    last_mapped_clients: Vec<ClientOrderId>,
    /// Admitted retry fills on that same dispatch. A suppressed retry is zero.
    #[cfg(test)]
    last_retry_offers: usize,
    /// Applications finished by `on_inflight_command` while a read is parked.
    #[cfg(test)]
    inflight_finishes: Vec<InflightFinish>,
}

/// Converts an already scoped venue row to the registry's evidence fields.
pub(super) fn snapshot_fill_terms(fill: &Fill) -> Option<FillTerms> {
    if fill.market_ticker != fill.ticker
        || fill.fill_id.is_empty()
        || fill.fill_id != fill.trade_id
        || fill.count_fp.0 <= Decimal::ZERO
        || fill.fee_cost.0 < Decimal::ZERO
    {
        return None;
    }
    reports::complementary(fill.yes_price_dollars, fill.no_price_dollars).ok()?;
    Some(FillTerms {
        side: reports::direction(fill.book_side, fill.outcome_side).ok()?,
        quantity: Quantity::from_decimal(fill.count_fp.0).ok()?,
        price: Price::from_decimal(fill.yes_price_dollars.0).ok()?,
        commission: Money::from_decimal_exact(fill.fee_cost.0, Currency::USD()).ok()?,
        venue_order_id: VenueOrderId::new_checked(&fill.order_id).ok()?,
        instrument_id: crate::common::parse::parse_instrument_id(&fill.ticker).ok()?,
        ts_event: timestamp(&fill.created_time).ok()?,
    })
}

/// Fills of this venue order belong only to it. `fill_id == trade_id`. Design:55, root 5.
///
/// One order may have many fills. One fill never belongs to two orders.
fn fills_belong_to_child(venue: &VenueOrder, fills: &[Fill]) -> bool {
    let mut total = Decimal::ZERO;
    for fill in fills.iter().filter(|fill| fill.order_id == venue.order_id) {
        if fill.fill_id.is_empty() || fill.fill_id != fill.trade_id {
            return false;
        }
        let Some(sum) = total.checked_add(fill.count_fp.0) else {
            return false;
        };
        total = sum;
    }
    total == venue.fill_count_fp.0
}

/// `OrderFilled` last quantities on the order equal `Order::filled_qty`.
///
/// A stale row that omits a known fill cannot match. This does not replay a fill.
/// Finding 4. `Order::events`, `Order::filled_qty`.
fn applied_fills_match(order: &OrderAny) -> bool {
    let mut total = Decimal::ZERO;
    for event in order.events() {
        if let OrderEventAny::Filled(fill) = event {
            let Some(sum) = total.checked_add(fill.last_qty.as_decimal()) else {
                return false;
            };
            total = sum;
        }
    }
    total == order.filled_qty().as_decimal()
}

/// The row establishes `Order::time_in_force` and `Order::expire_time`.
///
/// Same disagreement rule as the order-report converter: GTD iff the venue
/// expiry is present. A present expiry must equal the order's expire time.
/// Finding 3. `reports::order`.
fn expiration_agrees(order: &OrderAny, venue: &VenueOrder) -> bool {
    let venue_expiry = match &venue.expiration_time {
        Field::Value(_) => match timestamp(&venue.expiration_time) {
            Ok(ts) => Some(ts),
            Err(_) => return false,
        },
        Field::Missing | Field::Null => None,
    };
    let gtd = order.time_in_force() == TimeInForce::Gtd;
    if gtd != venue_expiry.is_some() {
        return false;
    }
    match (order.expire_time(), venue_expiry) {
        (Some(order_ts), Some(venue_ts)) => order_ts == venue_ts,
        (None, None) => true,
        _ => false,
    }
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
            next_balance_attempt: None,
            balance_permit: Arc::new(tokio::sync::Semaphore::new(1)),
            barrier: Arc::new(Mutex::new(SettlementBarrier::default())),
            orders: HashMap::new(),
            session: UUID4::new().to_string(),
            epoch: None,
            accounting_base: 0,
            start: get_atomic_clock_realtime().get_time_ns(),
            startup_cash: None,
            startup_initialized: None,
            submissions: HashSet::new(),
            batches: BatchCommands::default(),
            batches_blocking_admission: Vec::new(),
            mutations: HashMap::new(),
            mutations_dispatched: HashSet::new(),
            bindings: VenueBindings::default(),
            registry: FillRegistry::shared(),
            positions: HashMap::new(),
            external_leaves: HashMap::new(),
            positions_ts: HashMap::new(),
            positions_initialized: false,
            opening_observations: None,
            seed_records: Vec::new(),
            notices_orders: HashMap::new(),
            notices_positions: HashMap::new(),
            notices_sequence: 0,
            notices_start: None,
            reports_admitted: false,
            validated_fills: Vec::new(),
            staged_fills: Vec::new(),
            staged_positions: Vec::new(),
            due_account: None,
            observed_account: None,
            worker_generation: 0,
            spawned_generation: 0,
            released_generation: 0,
            mutation_revision: 0,
            retry_frozen: None,
            retained: None,
            #[cfg(test)]
            test_gaps: TestGaps::default(),
            #[cfg(test)]
            last_rollback: None,
            #[cfg(test)]
            last_mapped_clients: Vec::new(),
            #[cfg(test)]
            last_retry_offers: 0,
            #[cfg(test)]
            inflight_finishes: Vec::new(),
        }
    }

    /// Run once, after this pass is retained and before `commit_pass`.
    #[cfg(test)]
    pub(super) fn set_commit_gap(&mut self, hook: Option<std::sync::Arc<dyn Fn() + Send + Sync>>) {
        self.test_gaps.commit = hook;
    }

    #[cfg(test)]
    pub(super) fn take_commit_gap(&mut self) -> Option<std::sync::Arc<dyn Fn() + Send + Sync>> {
        self.test_gaps.commit.take()
    }

    /// Run once, after scoped notice validation and before exact retirement.
    #[cfg(test)]
    pub(super) fn set_notice_gap(&mut self, hook: Option<std::sync::Arc<dyn Fn() + Send + Sync>>) {
        self.test_gaps.notice = hook;
    }

    #[cfg(test)]
    pub(super) fn take_notice_gap(&mut self) -> Option<std::sync::Arc<dyn Fn() + Send + Sync>> {
        self.test_gaps.notice.take()
    }

    /// Pause after REST preparation and the transport epoch check, before this
    /// pass is retained. A cancellation in that window must not stamp the pass
    /// with the advanced counter. Design:102.
    #[cfg(test)]
    pub(super) fn set_prepare_gap(&mut self, hook: Option<std::sync::Arc<dyn Fn() + Send + Sync>>) {
        self.test_gaps.prepare = hook;
    }

    #[cfg(test)]
    pub(super) fn take_prepare_gap(&mut self) -> Option<std::sync::Arc<dyn Fn() + Send + Sync>> {
        self.test_gaps.prepare.take()
    }

    /// Pause after the rollback copy exists and before it can replace the base.
    ///
    /// The hook runs on the worker while private state is held and the registry
    /// is free. It must not lock private state.
    #[cfg(test)]
    pub(super) fn set_rollback_gap(
        &mut self,
        hook: Option<std::sync::Arc<dyn Fn(RollbackSelection) + Send + Sync>>,
    ) {
        self.test_gaps.rollback = hook;
    }

    /// Record each guarded fill commit. The hook must not lock private state.
    #[cfg(test)]
    #[allow(dead_code)]
    pub(super) fn set_fill_commit_gap(
        &mut self,
        hook: Option<std::sync::Arc<dyn Fn(FillCommit) + Send + Sync>>,
    ) {
        self.test_gaps.fill_commit = hook;
    }

    /// Record each installed original after its reservation and before the next send.
    /// The hook must not lock private state.
    #[cfg(test)]
    #[allow(dead_code)]
    pub(super) fn set_original_reserved_gap(
        &mut self,
        hook: Option<std::sync::Arc<dyn Fn(OriginalReservation) + Send + Sync>>,
    ) {
        self.test_gaps.original_reserved = hook;
    }

    /// Projection recorded at the rollback commit, before planning or refresh.
    #[cfg(test)]
    pub(super) fn last_rollback(&self) -> Option<RollbackCommit> {
        self.last_rollback.clone()
    }

    /// Mapped children and admitted retries observed at the last dispatch.
    #[cfg(test)]
    pub(super) fn note_dispatch(&mut self, clients: Vec<ClientOrderId>, offers: usize) {
        self.last_mapped_clients = clients;
        self.last_retry_offers = offers;
    }

    #[cfg(test)]
    pub(super) fn last_mapped_clients(&self) -> &[ClientOrderId] {
        &self.last_mapped_clients
    }

    #[cfg(test)]
    pub(super) fn last_retry_offers(&self) -> usize {
        self.last_retry_offers
    }

    /// Record an Application that finished while REST collection was still parked.
    #[cfg(test)]
    pub(super) fn note_inflight(&mut self, finish: InflightFinish) {
        self.inflight_finishes.push(finish);
    }

    #[cfg(test)]
    pub(super) fn inflight_finishes(&self) -> &[InflightFinish] {
        &self.inflight_finishes
    }

    /// The generation installed with this worker. A later release matches only this value.
    ///
    /// Returns the generation this installation's worker carries from spawn.
    /// Connect copies it onto the worker before the task starts. Design:102.
    pub(super) fn install_worker_generation(&mut self) -> u64 {
        self.startup_initialized = None;
        self.worker_generation = self.worker_generation.wrapping_add(1);
        self.worker_generation
    }

    /// `stream.run` was spawned for the current installation.
    ///
    /// Stop bumps the generation and does not spawn. A failed spawn never calls this,
    /// so that generation is not an installed worker. Design:102.
    pub(super) fn note_worker_spawned(&mut self) {
        self.spawned_generation = self.worker_generation;
    }

    /// The owner observed the current opening Cash replacement.
    pub(super) fn release_worker_generation(&mut self) {
        self.released_generation = self.worker_generation;
    }

    pub(super) fn opening_cash_observed(&self, epoch: Option<(u64, u64)>) -> bool {
        epoch.is_some()
            && self.epoch == epoch
            && self.worker_installed()
            && self.due_account.is_none()
            && self.observed_account.as_ref().is_some_and(|mark| {
                mark.session == self.session
                    && self.startup_cash.as_ref().is_some_and(|cash| {
                        self.ledger.observation().is_some_and(|observation| {
                            observation.sampled_at >= cash.started_at
                                && mark.ts_event == observation.source
                                && cash.covers(mark.ts_event.as_seconds())
                        })
                    })
            })
    }

    fn finish_startup(&mut self, epoch: Option<(u64, u64)>) {
        if self.epoch == epoch
            && let Some(startup) = self.startup_initialized.take()
        {
            self.opening_observations = None;
            let _ = startup.send(Ok(()));
        }
        if self.bootstrap_released()
            && self.opening_cash_observed(epoch)
            && let Some(cash) = &mut self.startup_cash
            && let Some(completion) = cash.completion.take()
        {
            let _ = completion.send(Ok(()));
        }
    }

    pub(super) fn account_observation_required(&self, epoch: (u64, u64)) -> bool {
        self.epoch == Some(epoch)
            && (self.due_account.is_some()
                || self
                    .observed_account
                    .as_ref()
                    .is_none_or(|mark| mark.session != self.session))
    }

    /// A spawned worker is running for this generation. Direct recovery stays at zero.
    ///
    /// Stop and a failed start leave `spawned_generation` behind `worker_generation`.
    /// The account callback must not treat that stopped generation as installed.
    /// Design:102. Frozen clause 2.
    pub(super) fn worker_installed(&self) -> bool {
        self.worker_generation != 0 && self.spawned_generation == self.worker_generation
    }

    /// Whether `spawned` may still retry on this installation.
    ///
    /// Generation zero is direct recovery only while the shared counter is still
    /// zero. A retired worker keeps its nonzero spawned generation and is not
    /// that direct-recovery case.
    pub(super) fn retry_collector_current(&self, spawned: u64) -> bool {
        if spawned == 0 && self.worker_generation == 0 {
            true
        } else {
            self.worker_installed() && self.worker_generation == spawned
        }
    }

    /// The generation stamped on a retained pass. Tests read it while a connect
    /// borrow is held. Production compares the field directly. Design:102.
    pub(super) fn worker_generation(&self) -> u64 {
        self.worker_generation
    }

    /// Versions staged on the retained pass. Empty when no pass is retained.
    ///
    /// A paused finish uses this to show the pass had retirement authority
    /// before a canceled installation was drained. Design:102.
    #[cfg(test)]
    pub(super) fn retained_staged_versions(&self) -> Vec<(TradeId, u64)> {
        self.retained
            .as_ref()
            .map(|pass| {
                pass.staged_fills
                    .iter()
                    .map(|row| (row.trade, row.version))
                    .collect()
            })
            .unwrap_or_default()
    }

    /// The spawned worker's connect future was dropped before `disarm`.
    ///
    /// `stop_session` is skipped on that path, so the spawned and current
    /// generations would otherwise stay equal. Bump only when a worker is
    /// actually installed. A guard drop before spawn does not move the counter.
    /// Design:102.
    pub(super) fn retire_installed_worker(&mut self) {
        if self.worker_installed() {
            self.startup_cash = None;
            self.install_worker_generation();
        }
    }

    /// Direct recovery never installed a worker, so generation zero is not a pending release.
    /// An installed worker is released only for that exact generation.
    pub(super) fn bootstrap_released(&self) -> bool {
        self.worker_generation == 0 || self.released_generation == self.worker_generation
    }

    pub(super) fn order_evidence_snapshot(&self) -> Vec<OrderEvidence> {
        self.orders
            .values()
            .map(|context| OrderEvidence::capture(&context.order))
            .collect()
    }

    pub(super) fn seen_mutation_commands(&self) -> HashSet<UUID4> {
        self.mutations
            .values()
            .map(|pending| pending.command_id)
            .collect()
    }

    pub(super) fn mutation_revision(&self) -> u64 {
        self.mutation_revision
    }

    /// Remember a coherent pass whose only remaining gates are re-checked without REST.
    ///
    /// `order_evidence_rejected` records that the pre-gap check failed. It is not a
    /// saved success that can reopen admission.
    pub(super) fn retain_pass(
        &mut self,
        epoch: (u64, u64),
        started_at: UnixNanos,
        mapped: bool,
        order_evidence_rejected: bool,
        guards: Vec<CapturedGuard>,
        mapped_children: HashSet<ClientOrderId>,
        fill_sources: HashMap<(ClientOrderId, TradeId), FillTerms>,
        seen_commands: HashSet<UUID4>,
        order_evidence: Vec<OrderEvidence>,
        mutation_revision: u64,
        collecting_generation: u64,
        objection_cutoff: u64,
        current_openings: HashMap<InstrumentId, Decimal>,
        settlement_openings: HashMap<InstrumentId, Decimal>,
        exposure_before_settlement: HashMap<InstrumentId, Decimal>,
    ) {
        // Replacing P expires coverage P left on notices. This pass marks only
        // the rows it authorizes in `finish`. Design:101.
        // `collecting_generation` is the worker's spawned generation, not the
        // shared counter. A cancellation after preparation must not stamp the
        // advanced value. Design:102.
        self.registry
            .lock()
            .expect("fill registry")
            .expire_coverage_authority();
        self.retained = Some(RetainedAdmission {
            epoch,
            worker_generation: collecting_generation,
            session: self.session.clone(),
            notices_sequence: self.notices_sequence,
            started_at,
            mapped,
            order_evidence_rejected,
            invalidated: false,
            mutation_revision,
            seen_commands,
            order_evidence,
            guards,
            mapped_children,
            staged_fills: self.staged_fills.clone(),
            position_instruments: self.staged_positions.clone(),
            coverage_applied: false,
            objection_cutoff,
            fill_sources,
            current_openings,
            settlement_openings,
            exposure_before_settlement,
        });
    }

    /// Membership of the guards present now, before this pass reads. Design:64, Design:70.
    pub(super) fn capture_guards(&self) -> Vec<CapturedGuard> {
        self.batches_blocking_admission
            .iter()
            .map(|guard| CapturedGuard {
                token: BatchGuardToken {
                    command: guard.command,
                    ordinal: guard.ordinal,
                },
                children: guard.children.clone(),
            })
            .collect()
    }

    pub(super) fn clear_retained(&mut self) {
        self.retained = None;
        if self.startup_cash.is_some() || self.startup_initialized.is_some() {
            self.epoch = None;
        }
        self.registry
            .lock()
            .expect("fill registry")
            .expire_coverage_authority();
    }

    /// A command claimed after the snapshot cannot reuse the saved amendment grant.
    ///
    /// The revision moves even when no pass is retained yet, so the claim is visible
    /// to the pass installed later in the same gap. Design:64, root 4.
    pub(super) fn note_uncovered_mutation(&mut self) {
        self.mutation_revision = self.mutation_revision.wrapping_add(1);
        if let Some(pass) = self.retained.as_mut() {
            pass.order_evidence_rejected = true;
            pass.invalidated = true;
        }
    }

    pub(super) fn has_retained_pass(&self) -> bool {
        self.retained.is_some()
    }

    /// Staged rows whose source order and installed effects still match.
    ///
    /// A fill-row match with no mapped child, or a local order that no longer
    /// matches the captured terms, is dropped. The whole-order snapshot is not
    /// consulted. Design:101.
    fn authorized_staged(
        &self,
        staged: &[StagedCoverage],
        mapped_children: &HashSet<ClientOrderId>,
        registry: &FillRegistry,
        clear: &HashSet<(ClientOrderId, TradeId)>,
    ) -> Vec<(ClientOrderId, TradeId, u64, UnixNanos)> {
        staged
            .iter()
            .filter_map(|row| {
                if row.version == 0 {
                    return None;
                }
                let client = row.client?;
                if !mapped_children.contains(&client) {
                    return None;
                }
                let evidence = row.post_dispatch.as_ref()?;
                let order = self.orders.get(&client)?;
                let terms = row.terms?;
                let fill = registry.evaluate(client, row.trade, Some(terms));
                let current = registry.notices().get(&row.trade)?.version == row.version;
                (current
                    && evidence.matches(&order.order)
                    && fill.installed()
                    && (fill.credits() || clear.contains(&(client, row.trade))))
                .then_some((client, row.trade, row.version, row.rest_ts))
            })
            .collect()
    }

    /// A canceled or superseded installation cannot retire or erase a search floor.
    ///
    /// The caller already holds the registry. Do not lock it again.
    /// `expire_coverage_authority` clears coverage flags only. The notice and its
    /// inclusive floor stay for a later current collection. Generation zero is
    /// direct recovery and still matches. Design:102.
    fn refuse_retired_installation(
        &mut self,
        pass: &RetainedAdmission,
        registry: &mut FillRegistry,
        ready: &AtomicBool,
    ) -> Option<PassFinish> {
        if pass.worker_generation == self.worker_generation {
            return None;
        }
        self.retained = None;
        registry.expire_coverage_authority();
        ready.store(false, std::sync::atomic::Ordering::Release);
        Some(PassFinish {
            outcome: RecoveryOutcome::Incomplete(anyhow::anyhow!("retained pass is stale")),
            continuation: PassContinuation::Stale,
        })
    }

    /// Explicit venue net paired with the installed net this discharge must match.
    ///
    /// A current row is the witness only while settlement has not already applied.
    /// A validated pre-settlement count is compared with the exposure captured
    /// before settlement, and only when the live position is still that exposure
    /// or has been flattened. An omitted row, an unknown settlement net, and a
    /// post-settlement zero return `None`.
    fn opening_pair(
        &self,
        registry: &FillRegistry,
        pass: &RetainedAdmission,
        barrier: &SettlementBarrier,
        client: ClientOrderId,
        trade: TradeId,
    ) -> (Option<Decimal>, Decimal) {
        let instrument = registry.bound_instrument(client, trade);
        let settlement_applies = instrument.is_some_and(|id| barrier.sealed(id));
        let Some(instrument) = instrument else {
            return (None, Decimal::ZERO);
        };
        let live = self
            .positions
            .get(&instrument)
            .copied()
            .unwrap_or(Decimal::ZERO);
        if settlement_applies {
            let Some(count) = pass.settlement_openings.get(&instrument).copied() else {
                return (None, live);
            };
            let exposure = pass
                .exposure_before_settlement
                .get(&instrument)
                .copied()
                .unwrap_or(Decimal::ZERO);
            if live.is_zero() || live == exposure {
                return (Some(count), exposure);
            }
            return (Some(count), live);
        }
        match pass.current_openings.get(&instrument).copied() {
            Some(reported) => (Some(reported), live),
            None => (None, live),
        }
    }

    /// `finish(P)`. Ordinary recovery and a retained wake both call this.
    ///
    /// The caller holds private state and the producer guard, and has already observed
    /// an empty receiver. This method takes the barrier and then the registry, retires
    /// exact notice versions, and stores `ready` before either guard drops.
    /// Design:64, Design:66, Design:72, roots 4 and 5.
    pub(super) fn finish(
        &mut self,
        epoch_now: Option<(u64, u64)>,
        evidence: Option<&GuardEvidence<'_>>,
        ready: &AtomicBool,
    ) -> PassFinish {
        let Some(pass) = self.retained.clone() else {
            return PassFinish {
                outcome: RecoveryOutcome::Incomplete(anyhow::anyhow!("no retained pass")),
                continuation: PassContinuation::Absent,
            };
        };
        // The pass carries the collecting worker's spawned generation. A dropped
        // or superseded connect advances the installed counter and leaves this
        // pass in place. It is stale before either sweep, so it cannot retire a
        // notice or erase a search floor. Generation zero still matches.
        // Design:102.
        if self.reports_admitted
            || self.session != pass.session
            || self.notices_sequence != pass.notices_sequence
            || epoch_now != Some(pass.epoch)
            || pass.worker_generation != self.worker_generation
        {
            self.clear_retained();
            ready.store(false, std::sync::atomic::Ordering::Release);
            return PassFinish {
                outcome: RecoveryOutcome::Incomplete(anyhow::anyhow!("retained pass is stale")),
                continuation: PassContinuation::Stale,
            };
        }

        let barrier_handle = Arc::clone(&self.barrier);
        let registry_handle = Arc::clone(&self.registry);
        let barrier = barrier_handle.lock().expect("settlement barrier lock");
        let mut registry = registry_handle.lock().expect("fill registry");
        // A decline or an unverified receipt is venue work. A pending send is not.
        // A notice recorded after this pass was frozen is venue work too.
        // The saved check result cannot reopen admission: claims are re-read here.
        let revision_moved = self.mutation_revision != pass.mutation_revision;
        let claims_block = self.mutations_block(&pass);
        // Candidate objections discharge only with this pass's exact sources,
        // and only when the cutoff still covers the latest objection. The flags
        // stay set until the success arm below. A needs-venue or waiting result
        // leaves them in place.
        let clear: HashSet<(ClientOrderId, TradeId)> = if pass.mapped
            && !pass.order_evidence_rejected
            && !pass.invalidated
            && !revision_moved
            && !claims_block
        {
            pass.fill_sources
                .iter()
                .filter_map(|(&(client, trade), &terms)| {
                    if !pass.mapped_children.contains(&client)
                        || !self.orders.get(&client).is_some_and(|context| {
                            pass.order_evidence
                                .iter()
                                .any(|order| order.matches(&context.order))
                        })
                    {
                        return None;
                    }
                    let (reported, installed) =
                        self.opening_pair(&registry, &pass, &barrier, client, trade);
                    registry
                        .can_discharge(
                            client,
                            trade,
                            terms,
                            pass.objection_cutoff,
                            reported,
                            installed,
                        )
                        .then_some((client, trade))
                })
                .collect()
        } else {
            HashSet::new()
        };
        let authorized =
            self.authorized_staged(&pass.staged_fills, &pass.mapped_children, &registry, &clear);
        if let Some(stale) = self.refuse_retired_installation(&pass, &mut registry, ready) {
            return stale;
        }
        if pass.coverage_applied {
            let newly_authorized: Vec<_> = authorized
                .iter()
                .copied()
                .filter(|(_, trade, _, _)| {
                    registry
                        .notices()
                        .get(trade)
                        .is_some_and(|notice| !notice.rest_covered)
                })
                .collect();
            registry.cover_validated_for(&newly_authorized, &[]);
        } else {
            registry.cover_validated_for(&authorized, &pass.position_instruments);
            if let Some(current) = self.retained.as_mut() {
                current.coverage_applied = true;
            }
        }
        let authorized_trades: Vec<_> = authorized
            .iter()
            .map(|(_, trade, version, rest_ts)| (*trade, *version, *rest_ts))
            .collect();
        registry.restrict_coverage_to(&authorized_trades);
        let (fill_needs_venue, unresolved) = registry.finish_debt(&clear);
        let needs_venue = !pass.mapped
            || pass.order_evidence_rejected
            || pass.invalidated
            || revision_moved
            || claims_block
            || fill_needs_venue;
        // Piece 4 reads the registry the caller already holds. Do not lock it again.
        if let Some(evidence) = evidence {
            let captured = pass.guards.clone();
            let mapped_children = pass.mapped_children.clone();
            self.release_proved_guards(&captured, evidence, &mapped_children, &registry, &clear);
        }
        let guards = !self.batches_blocking_admission.is_empty();
        let blocked = barrier.is_blocked();
        let account_ready = self.owner_account_ready();
        let closed = |continuation| {
            ready.store(false, std::sync::atomic::Ordering::Release);
            PassFinish {
                outcome: RecoveryOutcome::Incomplete(anyhow::anyhow!(
                    "recovery admission remains closed"
                )),
                continuation,
            }
        };
        if !(needs_venue || guards || blocked) {
            self.finish_startup(epoch_now);
        } else if self.startup_cash.is_some() || self.startup_initialized.is_some() {
            self.epoch = None;
        }
        if needs_venue || guards {
            return closed(PassContinuation::NeedsVenue);
        }
        // The due account and an unreleased connect keep this same pass. No window advance.
        if unresolved || blocked || !account_ready {
            return closed(PassContinuation::Waiting);
        }

        if let Some(stale) = self.refuse_retired_installation(&pass, &mut registry, ready) {
            return stale;
        }
        for (client, trade) in &clear {
            let (reported, installed) =
                self.opening_pair(&registry, &pass, &barrier, *client, *trade);
            registry.discharge_candidate(
                *client,
                *trade,
                pass.fill_sources[&(*client, *trade)],
                pass.objection_cutoff,
                reported,
                installed,
            );
        }
        registry.retire_bound(&authorized);
        debug_assert!(!registry.has_unresolved_owned());
        self.advance_recovery_held(pass.started_at, &registry, &barrier);
        self.retained = None;
        ready.store(true, std::sync::atomic::Ordering::Release);
        drop(registry);
        drop(barrier);
        PassFinish {
            outcome: RecoveryOutcome::Complete,
            continuation: PassContinuation::Settled,
        }
    }

    /// Current claims and order terms against the evidence retained for P.
    ///
    /// A claim that was not in P's evidence closes P even while it is still
    /// undispatched. `check_amendments` would accept that claim. A claim P
    /// already saw stays open until dispatch, and then only while its order
    /// evidence matches. Resolution does not clear `invalidated`; a later
    /// collection's decision is what opens. Frozen clause 3.
    fn mutations_block(&self, pass: &RetainedAdmission) -> bool {
        if self.mutations.len() != pass.seen_commands.len() {
            return true;
        }
        for (id, pending) in &self.mutations {
            if !pass.seen_commands.contains(&pending.command_id) {
                return true;
            }
            if !pending.dispatched {
                continue;
            }
            let Some(context) = self.orders.get(id) else {
                return true;
            };
            if !pending.covered(&context.order, context.order.ts_last()) {
                return true;
            }
        }
        for stamp in &pass.order_evidence {
            let Some(context) = self.orders.get(&stamp.client) else {
                return true;
            };
            if !stamp.matches(&context.order) {
                return true;
            }
        }
        false
    }

    pub(super) fn owner_account_ready(&self) -> bool {
        self.due_account.is_none()
            && self
                .observed_account
                .as_ref()
                .is_some_and(|mark| mark.session == self.session)
            && self.bootstrap_released()
    }

    /// Account, venue time, and session of the mark this owner just cleared.
    ///
    /// `None` while a replacement is still due. A cached account UUID alone is
    /// not this reading. The event id and `ts_event` are the published Cash mark.
    #[cfg(test)]
    pub(super) fn cleared_cash_mark(&self) -> Option<(UUID4, UnixNanos, String)> {
        if self.due_account.is_some() {
            return None;
        }
        self.observed_account
            .as_ref()
            .map(|mark| (mark.event_id, mark.ts_event, mark.session.clone()))
    }

    /// Latch the owner delivery of the due Cash mark.
    ///
    /// `Portfolio::update_account` has already written `Cache` and published
    /// `events.account.<account_id>`. A different event does not satisfy a
    /// replacement. With no replacement due, a later update keeps the latch
    /// only while the current account still belongs to that session.
    pub(super) fn note_owner_account(
        &mut self,
        current_session: Option<&str>,
        event: &AccountState,
    ) {
        let event_session = event
            .info
            .as_ref()
            .and_then(|info| info.get("kalshi_session"))
            .and_then(serde_json::Value::as_str)
            .unwrap_or("");

        if let Some(due) = self.due_account.clone() {
            if event.event_id == due.event_id
                && event.ts_event == due.ts_event
                && event_session == due.session
                && current_session == Some(due.session.as_str())
            {
                self.observed_account = Some(due);
                self.due_account = None;
            }
            return;
        }

        if self
            .observed_account
            .as_ref()
            .is_some_and(|mark| current_session != Some(mark.session.as_str()))
        {
            self.observed_account = None;
        }
    }

    /// Settlement observation using registry fill debt instead of `SettlementBarrier.reports`.
    ///
    /// An exact fill already on the Cache order is canonical consumption. It records
    /// `Accepted` before the barrier reads open debt, so the window can advance.
    /// Design:45-46, Design:57, Design:592, root 6.
    pub(super) fn observe_cached(&self, cache: &Cache, account: AccountId) {
        let barrier_handle = Arc::clone(&self.barrier);
        let registry_handle = Arc::clone(&self.registry);
        // Barrier then registry, matching `finish`. Both stay held from the
        // open-fill read through observe so a concurrent notice cannot swap the set.
        let mut barrier = barrier_handle.lock().expect("settlement barrier lock");
        let mut registry = registry_handle.lock().expect("fill registry");
        let mut clients: Vec<ClientOrderId> = self.orders.keys().copied().collect();
        for (client, _) in registry.unverified_owned() {
            if !clients.contains(&client) {
                clients.push(client);
            }
        }
        for client in clients {
            if let Some(order) = cache.order_ref(&client)
                && order.account_id().is_none_or(|id| id == account)
                && cache.client_id(&client).is_none_or(|route| {
                    cache.unique_client_id_for_account(account, Some(order.instrument_id().venue))
                        == Some(*route)
                })
            {
                // OrderRef derefs to the canonical order. Receipt hydration stays
                // on this owner path, before the paired debt read.
                registry.hydrate_order(&order);
            }
        }
        let open = registry.open_fill_instruments();
        barrier.observe(cache, account, &open);
    }

    /// Insert a chunk guard and leave admission closed. Design:70, root 5.
    pub(super) fn insert_batch_guard(
        &mut self,
        command: UUID4,
        ordinal: u32,
        children: Vec<ClientOrderId>,
    ) {
        self.batches_blocking_admission.push(BatchGuard {
            command,
            ordinal,
            outstanding: children.clone(),
            children,
        });
    }

    /// A definitive outcome for this chunk only. An uncertain HTTP result does not call this.
    ///
    /// Design:72, root 5. The guard is removed only when this response has resolved every child.
    pub(super) fn resolve_guard_child(
        &mut self,
        command: UUID4,
        ordinal: u32,
        child: ClientOrderId,
    ) {
        let Some(index) = self
            .batches_blocking_admission
            .iter()
            .position(|guard| guard.command == command && guard.ordinal == ordinal)
        else {
            return;
        };
        self.batches_blocking_admission[index]
            .outstanding
            .retain(|id| *id != child);
        if self.batches_blocking_admission[index]
            .outstanding
            .is_empty()
        {
            self.batches_blocking_admission.remove(index);
        }
    }

    /// `release(P)`: current tokens that were captured for P and meet [`Self::covered_guard`].
    ///
    /// Design:72, Design:94, root 5. A later guard stays in `live_guards - release(P)`.
    pub(super) fn release_proved_guards(
        &mut self,
        captured: &[CapturedGuard],
        evidence: &GuardEvidence<'_>,
        mapped_children: &HashSet<ClientOrderId>,
        registry: &FillRegistry,
        clear: &HashSet<(ClientOrderId, TradeId)>,
    ) {
        let proved: Vec<BatchGuardToken> = captured
            .iter()
            .filter(|guard| self.covered_guard(guard, evidence, mapped_children, registry, clear))
            .map(|guard| guard.token)
            .collect();
        self.batches_blocking_admission.retain(|guard| {
            !proved
                .iter()
                .any(|token| token.command == guard.command && token.ordinal == guard.ordinal)
        });
    }

    /// `covered_guard(P, G)`. Design:70, Design:72, Design:94, root 5. Split piece 4.
    ///
    /// The token and child list must be the ones captured before the first read, and
    /// that same membership must still be the live guard. Every still-outstanding child
    /// needs this collection's scoped order, owned fills, and reservation evidence.
    /// A missing row, an absent order, or an order with no venue id is uncovered.
    /// A closed order counts only with a matching terminal row and a released hold.
    pub(super) fn covered_guard(
        &self,
        captured: &CapturedGuard,
        evidence: &GuardEvidence<'_>,
        mapped_children: &HashSet<ClientOrderId>,
        registry: &FillRegistry,
        clear: &HashSet<(ClientOrderId, TradeId)>,
    ) -> bool {
        let Some(live) = self.batches_blocking_admission.iter().find(|guard| {
            guard.command == captured.token.command && guard.ordinal == captured.token.ordinal
        }) else {
            return false;
        };
        if live.children != captured.children || live.outstanding.is_empty() {
            return false;
        }
        if live
            .outstanding
            .iter()
            .any(|child| !captured.children.contains(child))
        {
            return false;
        }
        live.outstanding.iter().all(|child| {
            self.child_scoped_evidence(*child, evidence, mapped_children, registry, clear)
        })
    }

    /// Authoritative scoped evidence for one child. Design:70, root 5.
    ///
    /// The venue row is the order `ExecutionEngine::reconcile_execution_report` would
    /// receive, and the fills are the rows for `reconcile_fill_report`. The private
    /// order is the current order after this collection's `apply_plans`. `Cache::order`
    /// is the owner-side read of that same order; this method does not borrow it.
    /// Retiring this guard is not admission. `OrderFilled` and `OrderRejected` remain
    /// the admission outcomes, and a rejection applies to this child alone.
    fn child_scoped_evidence(
        &self,
        child: ClientOrderId,
        evidence: &GuardEvidence<'_>,
        mapped_children: &HashSet<ClientOrderId>,
        registry: &FillRegistry,
        clear: &HashSet<(ClientOrderId, TradeId)>,
    ) -> bool {
        // Affirmative mapping from this collection's planner. An unmapped or
        // discarded plan is not coverage. Another guard's unmapped child is
        // simply not in this set. Finding 2. Design:68, Design:70.
        if !mapped_children.contains(&child) {
            return false;
        }
        let GuardEvidence {
            orders,
            fills,
            holds,
            objection_cutoff,
        } = *evidence;
        let Some(venue) = self.venue_row_for_child(child, orders) else {
            return false;
        };
        let Some(context) = self.orders.get(&child) else {
            return false;
        };
        let order = &context.order;
        let Some(bound) = order.venue_order_id() else {
            return false;
        };
        if bound.as_str() != venue.order_id {
            return false;
        }
        let Ok(side) = reports::direction(venue.book_side, venue.outcome_side) else {
            return false;
        };
        if order.order_side() != side {
            return false;
        }
        // `Order::price` after the plan, not the strategy's requested price.
        // Nautilus structure sections 4 and 7.
        let Some(price) = order.price() else {
            return false;
        };
        if price.as_decimal() != venue.yes_price_dollars.0 {
            return false;
        }
        if !expiration_agrees(order, venue) {
            return false;
        }
        // A dispatched amendment must be `PendingMutation::covered` for these
        // terms. An unacked resting amendment at the old price stays outstanding.
        // Finding 3. `ExecutionEngine::process(OrderUpdated)` is the application.
        if let Some(pending) = self.mutations.get(&child)
            && pending.dispatched
        {
            let Ok(source_ts) = timestamp(&venue.last_update_time) else {
                return false;
            };
            if !pending.covered(order, source_ts) {
                return false;
            }
        }
        // Open size is filled plus remaining. A canceled order uses its proved
        // current quantity, not `initial_count_fp`. Finding 8. `reports::order`.
        match venue.status {
            VenueStatus::Resting | VenueStatus::Executed => {
                let Some(total) = venue
                    .fill_count_fp
                    .0
                    .checked_add(venue.remaining_count_fp.0)
                else {
                    return false;
                };
                if order.quantity().as_decimal() != total {
                    return false;
                }
            }
            VenueStatus::Canceled => {
                if !order.quantity().is_positive() {
                    return false;
                }
            }
            VenueStatus::Unknown => return false,
        }
        if order.filled_qty().as_decimal() > order.quantity().as_decimal() {
            return false;
        }
        // Exact cumulative execution. A lower venue fill count is not coverage.
        // Finding 4.
        if order.filled_qty().as_decimal() != venue.fill_count_fp.0 || !applied_fills_match(order) {
            return false;
        }
        if !fills_belong_to_child(venue, fills) {
            return false;
        }
        // Both totals above can be zero when the opening check never applied
        // the fill. The bound key is still owed. Design:68, Design:70.
        if !self.collection_corroborates_bound_fills(
            order,
            bound,
            fills,
            registry,
            clear,
            objection_cutoff,
        ) {
            return false;
        }
        let reserved = super::account::ReservationId::Client(child);
        // The collection map is the proof. `holds_client` only checks that refresh
        // installed that same map: an open child keeps its hold, a terminal child
        // has it released. Key presence alone never covers a child. Design:70.
        // Closure or absence alone is not coverage. A terminal child with this
        // scoped evidence and a reconciled hold may retire.
        let installed = self.ledger.holds_client(child);
        match venue.status {
            VenueStatus::Resting => {
                if order.is_closed()
                    || order.leaves_qty().as_decimal() != venue.remaining_count_fp.0
                {
                    return false;
                }
                let Ok(expected) = super::account::hold(
                    order.order_side(),
                    order.leaves_qty().as_decimal(),
                    price.as_decimal(),
                ) else {
                    return false;
                };
                holds.get(&reserved) == Some(&expected)
                    && installed
                    && self.ledger.client_reservation(child) == Some(expected)
            }
            VenueStatus::Canceled | VenueStatus::Executed => {
                order.is_closed() && !holds.contains_key(&reserved) && !installed
            }
            VenueStatus::Unknown => false,
        }
    }

    /// This collection's fills on `venue_order_id` include every unresolved
    /// owned trade already bound to `child`.
    ///
    /// `FillRegistry::unverified_owned` is the production query. A fresh row
    /// corroborates the trade while owner delivery is still pending. A key
    /// bound to another order is not this child's debt, so a covered guard
    /// can retire while that debt blocks admission. Design:68, Design:70.
    ///
    /// Application of the fill is `ExecutionEngine::process(OrderEventAny::Filled)`
    /// or `ExecutionEngine::reconcile_fill_report`. This check does not read
    /// `Cache::order` or `Order::events`: a `Noticed` row is owed before either
    /// observation exists.
    fn collection_corroborates_bound_fills(
        &self,
        order: &OrderAny,
        venue_order_id: VenueOrderId,
        fills: &[Fill],
        registry: &FillRegistry,
        clear: &HashSet<(ClientOrderId, TradeId)>,
        objection_cutoff: u64,
    ) -> bool {
        let child = order.client_order_id();
        let mut present = HashSet::new();
        for fill in fills
            .iter()
            .filter(|fill| fill.order_id == venue_order_id.as_str())
        {
            let (Ok(trade), Some(terms)) = (
                TradeId::new_checked(&fill.trade_id),
                snapshot_fill_terms(fill),
            ) else {
                return false;
            };
            let reading = registry.evaluate(child, trade, Some(terms));
            if !present.insert(trade)
                || !reading.corroborates(objection_cutoff)
                || (registry.is_accepted(child, trade)
                    && !reading.credits()
                    && !clear.contains(&(child, trade)))
            {
                return false;
            }
        }
        registry
            .open_child_fills(child, venue_order_id, order.instrument_id())
            .all(|trade| present.contains(&trade))
    }

    /// The scoped row for `child`. An empty wire client id is valid when the
    /// established venue binding is unique. A conflicting nonempty client id,
    /// a second match, or a row outside this slice is not. Finding 9.
    /// `Cache::venue_order_id` is the framework binding; this map is the
    /// adapter copy already checked by `source_order`.
    fn venue_row_for_child<'a>(
        &self,
        child: ClientOrderId,
        orders: &'a [VenueOrder],
    ) -> Option<&'a VenueOrder> {
        let bound = self.orders.get(&child)?.order.venue_order_id()?;
        let mut matched: Option<&VenueOrder> = None;
        for row in orders {
            let same_child = if row.client_order_id.is_empty() {
                let Ok(venue_id) = VenueOrderId::new_checked(&row.order_id) else {
                    return None;
                };
                self.bindings.get(&venue_id) == Some(child) && row.order_id == bound.as_str()
            } else {
                row.client_order_id == child.to_string()
            };
            if !same_child {
                continue;
            }
            if matched.is_some() {
                return None;
            }
            matched = Some(row);
        }
        let row = matched?;
        if row.order_id != bound.as_str() {
            return None;
        }
        if orders
            .iter()
            .filter(|order| order.order_id == row.order_id)
            .count()
            != 1
        {
            return None;
        }
        Some(row)
    }

    pub(super) fn requires_rebase(&self, order: &OrderAny) -> bool {
        !self.ledger.total_is_unknown()
            && !order.trade_ids().is_empty()
            && !self.orders.contains_key(&order.client_order_id())
    }

    pub(super) fn rebase(&mut self) {
        self.bump_accounting_base();
        self.ledger.rebase();
        self.positions_initialized = false;
        self.invalidate();
    }

    /// A real cache restore or accounting rebase. Notices and ordinary errors do not call this.
    pub(super) fn bump_accounting_base(&mut self) {
        self.accounting_base = self.accounting_base.wrapping_add(1);
    }

    pub(super) fn accounting_base(&self) -> u64 {
        self.accounting_base
    }

    /// Settlement, then the hard trade fault, then live reduction inputs.
    ///
    /// Caller holds the private-state lock. This locks the barrier and then the registry
    /// and drops both before it returns. A decrease or cancel is not stopped by the trade fault.
    pub(super) fn command_block(
        &self,
        kind: VenueWrite,
        gates: &[ReductionGate],
    ) -> Option<CommandBlock> {
        if self
            .barrier
            .lock()
            .expect("settlement barrier lock")
            .is_blocked()
        {
            return Some(CommandBlock::Settlement);
        }
        let faulted = self
            .registry
            .lock()
            .expect("fill registry")
            .hard_trade_fault()
            .is_some();
        if faulted && matches!(kind, VenueWrite::Create | VenueWrite::Amend) {
            return Some(CommandBlock::TradeFault);
        }
        if kind == VenueWrite::Create {
            for gate in gates {
                if let Err(err) = self.reduction_refusal(gate) {
                    return Some(CommandBlock::Reduction(err.to_string()));
                }
            }
        }
        None
    }

    pub(super) fn command_allows(&self, kind: VenueWrite, gates: &[ReductionGate]) -> bool {
        self.command_block(kind, gates).is_none()
    }

    /// Synchronous refusal for a reduce-only create.
    ///
    /// A pending target position notice returns an error here, before a task is spawned.
    /// Capacity, the canonical position, exclusive flow, and external orders are denied
    /// later by `command_block`, so the caller still emits one `OrderDenied`. Settlement
    /// and the trade fault are separate. `position_qty` is the snapshot the caller stores.
    pub(super) fn prepare_reduction(
        &self,
        order: &OrderAny,
        position_qty: Option<Decimal>,
    ) -> anyhow::Result<()> {
        if !order.is_reduce_only() {
            return Ok(());
        }
        let _snapshot = position_qty;
        if self.notices_positions.contains_key(&order.instrument_id()) {
            anyhow::bail!("Kalshi reduce-only waits for the target position notice");
        }
        Ok(())
    }

    /// Live capacity for one captured reduction. The command's own order is excluded.
    fn reduction_refusal(&self, gate: &ReductionGate) -> anyhow::Result<()> {
        if !gate.reduce_only {
            return Ok(());
        }
        if self.accounting_base != gate.accounting_base {
            anyhow::bail!("Kalshi reduce-only accounting base changed");
        }
        if self.notices_positions.contains_key(&gate.instrument_id) {
            anyhow::bail!("Kalshi reduce-only waits for the target position notice");
        }

        let id = gate.instrument_id;
        let side = gate.side;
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
            if pending.client_order_id() == gate.client_order_id {
                continue;
            }
            if !pending.is_closed() && pending.instrument_id() == id && pending.order_side() == side
            {
                available = available
                    .checked_sub(pending.leaves_qty().as_decimal())
                    .context("Kalshi reducible quantity overflow")?;
            }
        }
        anyhow::ensure!(
            gate.quantity <= available,
            "Kalshi reduce-only quantity exceeds the unreserved account net"
        );
        anyhow::ensure!(
            !self.orders.values().any(|context| {
                let pending = &context.order;
                pending.client_order_id() != gate.client_order_id
                    && !pending.is_closed()
                    && pending.instrument_id() == id
                    && pending.strategy_id() == gate.strategy_id
                    && (gate.reduce_only || pending.is_reduce_only())
            }),
            "Kalshi reduce-only requires exclusive strategy-instrument order flow"
        );
        anyhow::ensure!(
            self.external_leaves
                .get(&(id, side))
                .is_none_or(Decimal::is_zero)
                && !self.orders.values().any(|context| {
                    let pending = &context.order;
                    pending.client_order_id() != gate.client_order_id
                        && !pending.is_closed()
                        && pending.instrument_id() == id
                        && pending.order_side() == side
                        && pending.strategy_id().is_external()
                }),
            "Kalshi reduce-only requires resolved external orders on its reducing side"
        );
        let position_qty = gate
            .position_qty
            .context("Kalshi reduce-only requires a strategy-owned canonical position")?;
        anyhow::ensure!(
            position_qty > Decimal::ZERO && side == OrderSide::Sell
                || position_qty < Decimal::ZERO && side == OrderSide::Buy,
            "Kalshi reduce-only side does not reduce the canonical position"
        );
        anyhow::ensure!(
            gate.quantity <= position_qty.abs(),
            "Kalshi reduce-only quantity exceeds the canonical position"
        );
        Ok(())
    }

    /// True until the first successful seed. A failed or skipped seed stays false.
    pub(super) fn positions_need_seed(&self) -> bool {
        !self.positions_initialized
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
        self.positions_ts = timestamps;
        self.positions_initialized = true;
        Ok(())
    }

    /// Replace seed provenance only after a seed succeeds, then requalify seeded nets.
    pub(super) fn remember_seed(&mut self, records: Vec<SeedPositionRecord>) {
        self.seed_records = records;
        self.registry
            .lock()
            .expect("fill registry")
            .replace_net_base();
        let orders: Vec<OrderAny> = self
            .orders
            .values()
            .map(|context| context.order.clone())
            .collect();
        for order in orders {
            self.project_seeded_order(&order, None);
        }
    }

    /// `Some(false)` is a direct seed trade. `Some(true)` is a later covering correction.
    fn coverage_flag(&self, account: Option<AccountId>, fill: &OrderFilled) -> Option<bool> {
        let account = account?;
        for record in &self.seed_records {
            if record.account != account || record.instrument != fill.instrument_id {
                continue;
            }
            if let Some(direct) = record.trades.get(&fill.trade_id) {
                if direct.is_some_and(|(client, terms)| {
                    client == fill.client_order_id && Some(terms) == FillTerms::from_event(fill)
                }) {
                    return Some(false);
                }
                continue;
            }
            if record
                .corrections
                .iter()
                .any(|correction| fill.ts_event < *correction)
            {
                return Some(true);
            }
        }
        None
    }

    /// Record the order event that is actually on this order, and seed net only when proved.
    fn project_seeded_order(&mut self, order: &OrderAny, cash_account: Option<AccountId>) {
        use super::fill_registry::NetEffect;

        let client = order.client_order_id();
        let mut installs = Vec::new();
        for event in order.events() {
            let OrderEventAny::Filled(fill) = event else {
                continue;
            };
            let Some(terms) = FillTerms::from_event(fill) else {
                continue;
            };
            let covering = self.coverage_flag(order.account_id(), fill);
            let reserve_cash = cash_account == Some(fill.account_id)
                && fill.instrument_id == order.instrument_id();
            installs.push((fill.trade_id, terms, covering, reserve_cash));
        }
        let mut registry = self.registry.lock().expect("fill registry");
        for (trade, terms, covering, reserve_cash) in installs {
            if reserve_cash
                && registry
                    .evaluate(client, trade, Some(terms))
                    .source_eligible()
            {
                match self.ledger.prepare_fill(trade, terms) {
                    Ok(charge) => self.ledger.install_fill(trade, charge),
                    Err(e) => log::warn!("Kalshi cached fill reservation failed: {e:#}"),
                }
            }
            registry.install_order_effect(client, trade, terms);
            if let Some(covering) = covering {
                registry.install_net_effect(client, trade, NetEffect::Seeded { terms, covering });
            }
        }
    }

    /// Inserts or replaces one cached order when the incoming record is not older.
    ///
    /// A new cached order that already has fills rebases private cash when the ledger has a known
    /// total.
    pub fn restore(&mut self, order: OrderAny) {
        self.restore_order(order, None);
    }

    /// Seeds Cash only when the caller has verified the cached instrument's balance scope.
    pub(super) fn restore_order(&mut self, order: OrderAny, cash_account: Option<AccountId>) {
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
            self.registry
                .lock()
                .expect("fill registry")
                .attribute_order(&order);
            return;
        }

        let source_ts = prior.map_or(order.ts_last(), |prior| {
            prior.source_ts.max(order.ts_last())
        });
        let keep_start = prior.is_none() || !order.is_closed();
        // A restarted ledger has not projected these fills, but the cached order and the
        // seeded canonical position already contain them. Inclusion is that projection
        // fact. It is not application: hydrate records Accepted from the cached events.
        // Nautilus structure §§3 and 6: Cache order events and positions are the baseline.
        // KNOWLEDGE §4: the registry only remembers what the framework does not, which is
        // whether this baseline already counted the fill.
        {
            let mut registry = self.registry.lock().expect("fill registry");
            registry.hydrate_order(&order);
        }
        self.project_seeded_order(&order, cash_account);

        self.barrier
            .lock()
            .expect("settlement barrier lock")
            .track(order.instrument_id());
        if keep_start {
            self.start = self.start.min(order.ts_init());
        }

        self.invalidate();
        self.orders.remove(&id);
        let venue_id = order.venue_order_id();

        let context = PrivateOrder { order, source_ts };

        if let Some(venue_id) = venue_id {
            self.bindings.install(venue_id, &context.order, None);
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
            .publish_balance(emitter, false, false)
            .and_then(|()| emitter.try_send_order_event(event))
        {
            self.ledger.release(id);

            if let Err(e) = self.publish_balance(emitter, false, false) {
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
            },
        );

        *order = next;
        Ok(())
    }

    fn check_reduction(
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
            if !pending.is_closed() && pending.instrument_id() == id && pending.order_side() == side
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
                !pending.is_closed()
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
            },
        );

        emitter.try_send_order_event(event)
    }

    pub(super) fn acknowledge(
        &mut self,
        id: ClientOrderId,
        venue_id: VenueOrderId,
        ts_event: UnixNanos,
        filled: Decimal,
        emitter: &ExecutionEventEmitter,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.bindings.get(&venue_id).is_none_or(|owner| owner == id),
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
            self.bindings
                .install(venue_id, &context.order, Some(emitter.account_id()));
        }

        if uncovered_fill {
            self.retain_cumulative(venue_id, instrument_id, filled, started);
            self.invalidate();
        }

        Ok(())
    }

    fn retain_cumulative(
        &mut self,
        venue_id: VenueOrderId,
        instrument_id: InstrumentId,
        filled: Decimal,
        start: UnixNanos,
    ) -> &mut OrderNotice {
        let sequence = self.next_notice();
        self.rewind_recovery(start);
        let notice = self.notices_orders.entry(venue_id).or_default();
        notice.filled = notice.filled.max(filled);
        notice.instrument = Some(instrument_id);
        notice.sequence = sequence;
        notice
    }

    pub(super) fn retain_fill_gap(&mut self, gap: &MissingFillDetail) {
        let key = (
            gap.venue_order_id,
            gap.instrument_id,
            gap.earliest,
            gap.required,
        );
        self.retain_report_gap(key, gap.receipt.as_ref(), false);
    }

    pub(super) fn report_gap(&self, venue: VenueOrderId, scope: Option<InstrumentId>) -> Decimal {
        self.notices_orders
            .get(&venue)
            .filter(|n| n.rest_shortfall && scope.is_none_or(|id| n.instrument == Some(id)))
            .map_or(Decimal::ZERO, |n| n.filled)
    }

    pub(super) fn retain_report_gap(
        &mut self,
        (venue, instrument, start, required): (VenueOrderId, InstrumentId, UnixNanos, Decimal),
        receipt: Option<&OrderStatusReport>,
        owner: bool,
    ) -> bool {
        if owner && self.report_gap(venue, None) >= required && start >= self.start {
            return false;
        }
        self.retain_cumulative(venue, instrument, required, start)
            .rest_shortfall = true;
        let mut barrier = self.barrier.lock().expect("settlement barrier lock");
        if let Some(receipt) = receipt {
            barrier.admit_order(receipt);
        }
        if owner {
            self.session = UUID4::new().to_string();
            self.epoch = None;
            self.reports_admitted = true;
            barrier.invalidate(&self.session);
        }
        true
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
        // `ExecutionEventEmitter::try_send_order_event` runs before the rejected
        // order and the hold release are installed. A failure here leaves the
        // child Submitted and reserved. Finding 6. Design:72.
        emitter.try_send_order_event(event)?;
        context.order = next;
        self.ledger.release(id);
        // A balance publication failure after that install must not re-emit
        // `OrderRejected`. The caller may resolve this child.
        if let Err(error) = self.publish_balance(emitter, false, false) {
            log::error!(
                "Kalshi rejection for {id} is installed; balance publication failed: {error}"
            );
        }
        Ok(())
    }

    pub(super) fn publish_balance(
        &mut self,
        emitter: &ExecutionEventEmitter,
        reported: bool,
        arm_replacement: bool,
    ) -> anyhow::Result<()> {
        let Some(observation) = self.ledger.observation() else {
            return Ok(());
        };
        if !reported
            && self
                .startup_cash
                .as_ref()
                .is_some_and(|cash| observation.sampled_at < cash.started_at)
        {
            return Ok(());
        }
        self.send_balance(
            emitter,
            observation,
            self.ledger.amounts()?,
            reported,
            arm_replacement,
        )
    }

    pub(super) fn send_balance(
        &mut self,
        emitter: &ExecutionEventEmitter,
        observation: BalanceObservation,
        amounts: BalanceAmounts,
        reported: bool,
        arm_replacement: bool,
    ) -> anyhow::Result<()> {
        let ts_event = observation.source;
        let working = amounts.working.to_string();
        let unsettled = amounts.unsettled.to_string();
        let metadata = [
            (
                "kalshi_balance_observed_at".into(),
                serde_json::json!(observation.observed_at.as_u64()),
            ),
            (
                "kalshi_balance_sampled_at".into(),
                serde_json::json!(observation.sampled_at.as_u64()),
            ),
            (
                "kalshi_working_reservations".into(),
                serde_json::json!(working),
            ),
            (
                "kalshi_unsettled_reservations".into(),
                serde_json::json!(unsettled),
            ),
        ];
        let session = self
            .epoch
            .map(|_| ("kalshi_session".into(), serde_json::json!(self.session)));
        let info = Params::new(metadata.into_iter().chain(session).collect());

        let event_id = UUID4::new();
        let account = AccountState::new(
            emitter.account_id(),
            AccountType::Cash,
            vec![amounts.balance],
            Vec::new(),
            reported,
            event_id,
            ts_event,
            get_atomic_clock_realtime().get_time_ns(),
            Some(Currency::USD()),
        )
        .with_info(Some(info));
        // Arm before enqueue. `try_send_account_state` only queues `AccountState`.
        // The owner task can apply it before this function continues. Arming
        // afterwards lets that apply see no due id, consume the event, and leave
        // the replacement with nothing to latch. A released worker does not read
        // again while the mark is outstanding. A failed send restores the prior mark.
        // Design:99. Frozen clause 1.
        let armed = arm_replacement && self.epoch.is_some();
        let prior_due = self.due_account.clone();
        let prior_observed = self.observed_account.clone();
        if armed {
            self.due_account = Some(AccountMark {
                event_id,
                ts_event,
                session: self.session.clone(),
            });
            // An older observation in the same session does not satisfy the replacement.
            self.observed_account = None;
        }
        if let Err(error) = emitter.try_send_account_state(account) {
            if armed {
                self.due_account = prior_due;
                self.observed_account = prior_observed;
            }
            return Err(error);
        }
        Ok(())
    }

    pub(super) fn invalidate(&mut self) {
        self.session = UUID4::new().to_string();
        self.epoch = None;
        self.retained = None;
        self.due_account = None;
        self.observed_account = None;
        // Provisional `validated_fills` survive this call. `apply_collected`
        // invalidates when the pass has events, then a successful stage binds
        // them and copies that staged set onto the retained pass. `finish`
        // rechecks the binding under the final registry guard. Dropping the
        // provisional list here would leave a successful pass uncovered.
        // Staged authority is not preserved: the next `check_notices` clears it,
        // and a failed coverage result does not bind a new set. Design:101.
        self.barrier
            .lock()
            .expect("settlement barrier lock")
            .invalidate(&self.session);
        // Session change discards P. Coverage P recorded cannot hide a fill
        // floor from the next query or retire that fill for a later pass.
        self.registry
            .lock()
            .expect("fill registry")
            .expire_coverage_authority();
    }

    pub(super) fn consume_fill(
        &mut self,
        id: TradeId,
        version: u64,
        malformed: bool,
    ) -> anyhow::Result<bool> {
        let next = self.notices_sequence + 1;
        let (time, covered, missing_market) = {
            let mut registry = self.registry.lock().expect("fill registry");
            let Some(row) = registry
                .notices_mut()
                .get_mut(&id)
                .filter(|row| row.version == version && row.sequence == 0)
            else {
                return Ok(false);
            };
            row.sequence = next;
            (
                row.ts_event,
                row.rest_covered && row.covered_version == Some(version),
                row.instrument.is_none(),
            )
        };
        self.next_notice();
        if covered {
            // This pass already checked the producer version at sequence zero
            if let Some(pass) = &mut self.retained
                && pass.notices_sequence == next - 1
            {
                pass.notices_sequence = next;
            }
            return Ok(false);
        }
        self.invalidate();
        if !malformed {
            self.rewind_recovery(time);
            anyhow::ensure!(
                !missing_market,
                "private fill notification lacks market identity"
            );
        }
        Ok(true)
    }

    pub(super) fn record_startup_fills(
        &mut self,
        generation: u64,
        fills: &[Fill],
    ) -> anyhow::Result<()> {
        if !self.retry_collector_current(generation) {
            return Ok(());
        }
        let Some(cash) = &mut self.startup_cash else {
            return Ok(());
        };

        for fill in fills {
            let ts = timestamp(&fill.created_time)?;
            if ts >= cash.started_at {
                cash.latest_fill_ts = cash.latest_fill_ts.max(ts);
            }
        }

        if self.ledger.observation().is_some_and(|observation| {
            observation.sampled_at >= cash.started_at
                && !cash.covers(observation.source.as_seconds())
        }) {
            if let Some(completion) = cash.completion.take() {
                let _ = completion.send(Err(anyhow::anyhow!(
                    "Kalshi startup balance predates a recovered fill"
                )));
            }
        }

        Ok(())
    }

    pub(super) fn notice_order(
        &mut self,
        instrument_id: Option<InstrumentId>,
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
            .and_then(|id| self.orders.get(&id))
            .is_some_and(|context| notice.filled > context.order.filled_qty().as_decimal());

        if self.has_external_order(id) && !has_new_fills {
            return terms;
        }

        let start = self
            .bindings
            .get(&id)
            .and_then(|id| self.orders.get(&id))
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

    pub(super) fn notice_position(
        &mut self,
        id: InstrumentId,
        value: &serde_json::Value,
    ) -> anyhow::Result<()> {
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
    pub(super) fn rewind_recovery(&mut self, start: UnixNanos) {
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
            .chain(
                self.opening_observations
                    .iter()
                    .flatten()
                    .map(|(&id, _)| id),
            )
            .collect()
    }

    pub(super) fn observed_opening(&self, id: InstrumentId) -> bool {
        self.opening_observations
            .iter()
            .any(|rows| rows.contains_key(&id))
    }

    pub(super) fn external_order_requirements(
        &self,
    ) -> HashMap<VenueOrderId, Option<InstrumentId>> {
        self.ledger
            .external_reservations()
            .map(|(id, _)| id)
            .chain(
                self.notices_orders
                    .keys()
                    .copied()
                    .filter(|&id| self.has_external_order(id)),
            )
            .map(|id| {
                let instrument = self
                    .notices_orders
                    .get(&id)
                    .and_then(|notice| notice.instrument)
                    .or_else(|| {
                        self.bindings
                            .get(&id)
                            .and_then(|client| self.orders.get(&client))
                            .map(|context| context.order.instrument_id())
                    });
                (id, instrument)
            })
            .collect()
    }

    fn has_external_order(&self, id: VenueOrderId) -> bool {
        self.ledger.has_external(id)
            || self
                .bindings
                .get(&id)
                .and_then(|id| self.orders.get(&id))
                .is_some_and(|context| context.order.strategy_id().is_external())
    }

    // REST reads that follow the cutoff must cover every notice up to it
    pub(super) fn begin_recovery(&mut self) -> u64 {
        // reports_admitted is cleared at the start of the pass, before any await.
        // Clearing it here would drop a report admitted while the first recovery read was parked.
        // Design:66, Design:74, root 4.
        self.notices_start = None;
        let registry = self.registry.lock().expect("fill registry");
        // Attempts already eligible before the read. A decline discovered while
        // the read is in flight is absent, so this pass cannot offer its retry.
        self.retry_frozen = Some(registry.retry_predecessor_ids());
        self.notices_sequence
    }

    /// Remove declined fills' provisional order, net, and hold together.
    ///
    /// Scratch is computed from the untouched base. The registry is held through
    /// revalidation, installation, and the flag change. A positive that won the
    /// key is left in the base. A failed rebuild installs nothing. Design:108, root 2.
    pub(super) fn rollback_declined_projections(&mut self) -> anyhow::Result<()> {
        let mut selected = self
            .registry
            .lock()
            .expect("fill registry")
            .rollback_candidates();
        if selected.is_empty() {
            return Ok(());
        }

        let mut scratch = self.rebuild_without(&selected)?;

        // The previous pass's evidence is the projection this rollback is
        // reconsidering. A positive that wins before the swap must not let that
        // pass grant while this collection is still reading. The pass retained
        // after the read is the one that can open.
        if let Some(pass) = self.retained.as_mut() {
            pass.invalidated = true;
        }

        // The hook runs before the registry lock. The owner can record a positive
        // on the copied key. It must not lock private state: this call holds it.
        #[cfg(test)]
        if let Some(hook) = self.test_gaps.rollback.take() {
            let keys = selected
                .iter()
                .map(|candidate| (candidate.client, candidate.trade))
                .collect();
            hook(RollbackSelection { keys });
        }

        #[cfg(test)]
        let mut installed = false;
        loop {
            let registry = Arc::clone(&self.registry);
            let mut registry = registry.lock().expect("fill registry");
            let still: Vec<RollbackCandidate> = selected
                .iter()
                .copied()
                .filter(|candidate| registry.candidate_still_current(candidate))
                .collect();
            if still.len() == selected.len() {
                if !still.is_empty() {
                    let (orders, positions, ledger) = scratch;
                    self.orders = orders;
                    self.positions = positions;
                    self.ledger = ledger;
                    for candidate in &still {
                        registry.commit_rollback(candidate.client, candidate.trade);
                    }
                    #[cfg(test)]
                    {
                        installed = true;
                    }
                }
                break;
            }
            drop(registry);
            // The copy is stale. Rebuild only the original keys that are still
            // declined. Do not adopt a row that declined after the selection.
            selected = still;
            if selected.is_empty() {
                break;
            }
            scratch = self.rebuild_without(&selected)?;
        }

        #[cfg(test)]
        {
            self.last_rollback = Some(self.rollback_commit_snapshot(installed));
        }
        Ok(())
    }

    /// Project `selected` off a clone of the current base. Does not install.
    fn rebuild_without(
        &self,
        selected: &[RollbackCandidate],
    ) -> anyhow::Result<(
        HashMap<ClientOrderId, PrivateOrder>,
        HashMap<InstrumentId, Decimal>,
        AccountLedger,
    )> {
        let mut orders = self.orders.clone();
        let mut positions = self.positions.clone();
        let mut ledger = self.ledger.clone();

        for candidate in selected {
            if candidate.net_installed && candidate.terms.is_none() {
                anyhow::bail!("declined fill lacks economics for rollback");
            }

            if let Some(context) = orders.get_mut(&candidate.client) {
                if candidate.order_installed {
                    // Order::events returns references. Replay needs owned events. Design:108, root 2.
                    let events = context
                        .order
                        .events()
                        .into_iter()
                        .filter(|event| {
                            !matches!(
                                event,
                                OrderEventAny::Filled(fill) if fill.trade_id == candidate.trade
                            )
                        })
                        .cloned()
                        .collect();
                    context.order =
                        OrderAny::from_events(events).context("declined fill rebuild failed")?;
                }
                if !context.order.is_closed() {
                    let price = context
                        .order
                        .price()
                        .context("open order lacks a price for hold refresh")?;
                    let amount = super::account::hold(
                        context.order.order_side(),
                        context.order.leaves_qty().as_decimal(),
                        price.as_decimal(),
                    )?;
                    ledger.release(candidate.client);
                    ledger.reserve(candidate.client, amount)?;
                } else {
                    ledger.release(candidate.client);
                }
            }

            if candidate.net_installed {
                let terms = candidate.terms.expect("economics checked above");
                let net = positions
                    .get(&terms.instrument_id)
                    .copied()
                    .unwrap_or(Decimal::ZERO);
                let signed = if terms.side == OrderSide::Buy {
                    terms.quantity.as_decimal()
                } else {
                    -terms.quantity.as_decimal()
                };
                let next = net
                    .checked_sub(signed)
                    .context("declined fill net rollback overflow")?;
                positions.insert(terms.instrument_id, next);
            }
        }

        Ok((orders, positions, ledger))
    }

    /// Read the private projection at rollback commit, before a later refresh.
    #[cfg(test)]
    fn rollback_commit_snapshot(&self, installed: bool) -> RollbackCommit {
        let mut filled = Vec::new();
        let mut leaves = Vec::new();
        let mut holds = Vec::new();
        for (id, context) in &self.orders {
            filled.push((*id, context.order.filled_qty().as_decimal()));
            leaves.push((*id, context.order.leaves_qty().as_decimal()));
            if let Some(price) = context.order.price()
                && let Ok(amount) = super::account::hold(
                    context.order.order_side(),
                    context.order.leaves_qty().as_decimal(),
                    price.as_decimal(),
                )
            {
                holds.push((*id, amount));
            }
        }
        filled.sort_by(|left, right| left.0.to_string().cmp(&right.0.to_string()));
        leaves.sort_by(|left, right| left.0.to_string().cmp(&right.0.to_string()));
        holds.sort_by(|left, right| left.0.to_string().cmp(&right.0.to_string()));
        let mut nets: Vec<_> = self.positions.iter().map(|(id, net)| (*id, *net)).collect();
        nets.sort_by(|left, right| left.0.to_string().cmp(&right.0.to_string()));
        let inclusions = self
            .registry
            .lock()
            .expect("fill registry")
            .inclusion_flags();
        let locked = self
            .ledger
            .balance()
            .ok()
            .map(|balance| balance.locked.as_decimal());
        RollbackCommit {
            filled,
            leaves,
            nets,
            holds,
            locked,
            inclusions,
            installed,
        }
    }

    /// Bind snapshot fills that already name an owned order. Unbound rows stay in intake.
    ///
    /// Called before plan filtering so a stale plan cannot drop the first observation.
    /// Design:33, root 3.
    pub(super) fn intake_snapshot_fills(&mut self, snapshot: &KalshiExecutionSnapshot) {
        for fill in &snapshot.fills {
            let Ok(trade) = TradeId::new_checked(&fill.trade_id) else {
                self.registry.lock().expect("fill registry").retain_rest(
                    &fill.fill_id,
                    &fill.trade_id,
                    &fill.ticker,
                    &fill.order_id,
                    UnixNanos::default(),
                    None,
                );
                continue;
            };
            if !fill.fill_id.is_empty() && fill.fill_id != fill.trade_id {
                self.registry.lock().expect("fill registry").retain_rest(
                    &fill.fill_id,
                    &fill.trade_id,
                    &fill.ticker,
                    &fill.order_id,
                    UnixNanos::default(),
                    None,
                );
                continue;
            }
            let Ok(venue) = VenueOrderId::new_checked(&fill.order_id) else {
                continue;
            };
            let client = self.bindings.get(&venue).or_else(|| {
                self.orders.iter().find_map(|(id, context)| {
                    (context.order.venue_order_id() == Some(venue)).then_some(*id)
                })
            });
            let Some(client) = client else {
                continue;
            };
            let instrument = crate::common::parse::parse_instrument_id(&fill.ticker).ok();
            let owned = !fill.fill_id.is_empty()
                && self.orders.get(&client).is_some_and(|context| {
                    !context.order.strategy_id().is_external()
                        && Some(context.order.instrument_id()) == instrument
                        && context.order.venue_order_id().is_none_or(|id| id == venue)
                });
            let ts = timestamp(&fill.created_time).unwrap_or_default();
            let mut registry = self.registry.lock().expect("fill registry");
            registry.observe_bound(client, trade, ts, owned, Some(venue), instrument);
        }
    }

    pub(super) fn check_notices(
        &mut self,
        snapshot: &KalshiExecutionSnapshot,
        plans: &[OrderPlan],
        concurrent: &RecoveryNotices,
        cutoff: u64,
    ) -> anyhow::Result<()> {
        // A confirmed order version can be superseded while fill coverage catches up
        let order_coverage = self.check_order_notices(&snapshot.orders, cutoff);
        let fills: HashMap<_, _> = snapshot
            .fills
            .iter()
            .map(|fill| (fill.fill_id.as_str(), fill))
            .collect();

        self.validated_fills.clear();
        // A previous pass's staged versions must not excuse this attempt, and a
        // failed cutoff retry must not keep the MAX attempt's candidates.
        self.staged_fills.clear();
        {
            let mut registry = self.registry.lock().expect("fill registry");
            let mut validated = Vec::new();
            for (id, notice) in registry
                .notices_mut()
                .iter_mut()
                .filter(|(_, notice)| notice.sequence <= cutoff || notice.sequence == 0)
            {
                // A version of zero was never recorded. Sequence zero is not coverage.
                if notice.version == 0 {
                    anyhow::bail!("REST recovery does not yet cover received fill identities");
                }
                let fill = fills
                    .get(id.as_str())
                    .context("REST recovery does not yet cover received fill identities")?;
                anyhow::ensure!(
                    fill.trade_id == fill.fill_id,
                    "REST recovery does not yet cover received fill identities"
                );

                if notice.malformed_order {
                    anyhow::bail!("REST recovery does not yet cover received fill identities");
                }

                if !notice.ticker.is_empty() {
                    anyhow::ensure!(
                        fill.ticker == notice.ticker,
                        "REST recovery does not yet cover received fill identities"
                    );
                }
                if let Some(expected) = notice.instrument {
                    let actual = crate::common::parse::parse_instrument_id(&fill.ticker)?;
                    anyhow::ensure!(
                        actual == expected,
                        "REST recovery does not yet cover received fill identities"
                    );
                }

                // A retained named venue id must match. A legacy omit does not invent one.
                // Design:55, Design:68, root 3.
                if let Some(expected) = notice.order {
                    anyhow::ensure!(
                        fill.order_id == expected.as_str(),
                        "REST recovery does not yet cover received fill identities"
                    );
                }

                let rest_ts = timestamp(&fill.created_time)?;
                // The searchable floor stays at the earliest required time.
                // The REST time is stored beside the version for the position
                // coverage summary and is not written back onto the notice.
                if notice.ts_event == UnixNanos::default() {
                    notice.ts_event = rest_ts;
                } else {
                    notice.ts_event = notice.ts_event.min(rest_ts);
                }
                validated.push(ProvisionalFill {
                    trade: *id,
                    version: notice.version,
                    rest_ts,
                    venue_order: VenueOrderId::new_checked(&fill.order_id).ok(),
                    terms: snapshot_fill_terms(fill),
                });
            }
            drop(registry);
            self.validated_fills = validated;
        }

        order_coverage?;
        self.check_position_notices(snapshot, plans, &concurrent.positions, cutoff)
    }

    pub(super) fn check_order_notices<'a>(
        &mut self,
        orders: impl IntoIterator<Item = &'a VenueOrder>,
        cutoff: u64,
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

        for (id, notice) in self
            .notices_positions
            .iter()
            .filter(|(_, notice)| notice.sequence <= cutoff)
        {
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

            let registry = self.registry.lock().expect("fill registry");
            let fills_notified = registry.fill_notice_pending(*id, cutoff);
            let covered_at = registry.coverage_time(*id);
            // A later contributing order source is remembered even when the
            // summary was first seeded from an earlier REST fill time, and even
            // when that order plan is absent from this read. The searchable
            // fill floor is a different timestamp. Design:117.
            let source_at = registry.position_source_time(*id);
            drop(registry);

            // Only retained coverage is bounded by newer execution evidence.
            // A REST-covered notice no longer skips the volume check.
            if !concurrent.contains(id) && (fills_notified || covered_at.is_some()) {
                if fills_notified {
                    continue;
                }

                let Some(covered_at) = covered_at else {
                    continue;
                };

                let latest = Some(covered_at)
                    .into_iter()
                    .chain(source_at)
                    .chain(
                        plans
                            .iter()
                            .filter(|plan| plan.result.instrument_id() == *id)
                            .flat_map(|plan| &plan.fresh)
                            .map(|fill| fill.report.ts_event),
                    )
                    .chain(
                        plans
                            .iter()
                            .filter(|plan| {
                                plan.result.instrument_id() == *id && plan_contributes(plan)
                            })
                            .map(|plan| plan.source_ts),
                    )
                    .max();
                let updated = timestamp(&Field::Value(position.last_updated_ts))?;

                if latest.is_some_and(|latest| updated <= latest) {
                    continue;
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
        }

        Ok(())
    }

    #[cfg(test)]
    pub(super) fn record_execution(&mut self, plans: &[OrderPlan]) {
        let mut registry = self.registry.lock().expect("fill registry");
        for plan in plans {
            // A zero-fill cancel is not a contributing order. Its source time
            // must not become the instrument maximum that later skips the volume
            // check. A replay whose fills are already on the order still
            // contributes through `filled_qty`. Design:117.
            // An unproved Accepted page with no already-counted quantity must
            // not advance the source time. A fresh fill on a row that is not
            // Accepted still notes its time.
            if !plan_contributes(plan) {
                continue;
            }
            let client = plan.original.client_order_id();
            // A fill the established facts reject contributes no source time,
            // even when an earlier partial is already on the order.
            let rejected_source = plan.fresh.iter().any(|fill| {
                let terms = terms_of(&fill.report);
                let evidence = registry.evaluate(client, fill.report.trade_id, Some(terms));
                !evidence.source_eligible()
            });
            if rejected_source {
                continue;
            }
            let unproved = plan.fresh.iter().any(|fill| {
                let terms = terms_of(&fill.report);
                let evidence = registry.evaluate(client, fill.report.trade_id, Some(terms));
                registry.is_accepted(client, fill.report.trade_id)
                    && (!plan.mapped || !evidence.source_eligible())
            });
            if unproved && plan.original.filled_qty().as_decimal() <= Decimal::ZERO {
                continue;
            }
            registry.note_execution_time(plan.result.instrument_id(), plan.source_ts);
        }
    }

    /// Copy provisional matches into the staged set for this successful pass.
    ///
    /// Called only after `stage_notices`. The market check may use every exact
    /// version here. Retirement additionally requires the mapped post-dispatch
    /// binding, which is captured now and rechecked in `finish`. Design:101.
    pub(super) fn bind_staged_coverage(&mut self, mapped_children: &HashSet<ClientOrderId>) {
        self.staged_fills = self
            .validated_fills
            .iter()
            .filter(|fill| fill.version != 0)
            .map(|fill| {
                let resolved = fill.venue_order.as_ref().and_then(|venue| {
                    self.bindings.get(venue).or_else(|| {
                        self.orders.iter().find_map(|(id, context)| {
                            (context.order.venue_order_id() == Some(*venue)).then_some(*id)
                        })
                    })
                });
                let client = resolved.filter(|id| mapped_children.contains(id));
                let post_dispatch = client.and_then(|id| {
                    self.orders
                        .get(&id)
                        .map(|context| OrderEvidence::capture(&context.order))
                });
                StagedCoverage {
                    trade: fill.trade,
                    version: fill.version,
                    rest_ts: fill.rest_ts,
                    client,
                    post_dispatch,
                    terms: fill.terms,
                }
            })
            .collect();
    }

    /// A failed or unmapped coverage result staged nothing.
    pub(super) fn drop_staged_coverage(&mut self) {
        self.staged_fills.clear();
    }

    pub(super) fn has_fill_notice(&self, instrument_id: InstrumentId) -> bool {
        self.registry
            .lock()
            .expect("fill registry")
            .has_fill_notice(instrument_id)
    }

    /// Drop order and position notices at or below `cutoff` and consume the
    /// position summaries those notices owned.
    ///
    /// The summary goes in this same call, before the private-state borrow ends.
    /// A replay that discards the pass before `cover_validated` must not find the
    /// spent time. This does not cover or retire fill notices. `finish` does that
    /// while it still holds the registry, after the epoch exclusion, and may seed
    /// the next summary from an Accepted notice retired in that decision. A direct
    /// caller that is not a commit uses [`Self::clear_notices`]. Design:117.
    pub(super) fn stage_notices(&mut self, cutoff: u64, registry: &mut FillRegistry) {
        self.staged_positions = self
            .notices_positions
            .iter()
            .filter(|(_, notice)| notice.sequence <= cutoff)
            .map(|(instrument, _)| *instrument)
            .collect();
        self.notices_orders
            .retain(|_, notice| notice.sequence > cutoff);
        self.notices_positions
            .retain(|_, notice| notice.sequence > cutoff);
        registry.consume_position_summaries(&self.staged_positions);
    }

    /// Stage notice maps and apply coverage immediately.
    ///
    /// Unit tests that never reach `finish` use this. Ordinary recovery stages
    /// in `apply_collected` and applies under the final registry guard. The
    /// helper is test-only so a non-test build does not keep an unused path.
    #[cfg(test)]
    pub(super) fn clear_notices(&mut self, cutoff: u64) {
        let registry = Arc::clone(&self.registry);
        let mut registry = registry.lock().expect("fill registry");
        self.stage_notices(cutoff, &mut registry);
        let validated: Vec<(TradeId, u64, UnixNanos)> = std::mem::take(&mut self.validated_fills)
            .into_iter()
            .map(|fill| (fill.trade, fill.version, fill.rest_ts))
            .collect();
        let positions = std::mem::take(&mut self.staged_positions);
        // Unit tests apply the provisional list directly. They do not require a
        // mapped source order. Production retirement does. Drop any staged set
        // so this helper cannot excuse a market notice the test did not stage.
        self.staged_fills.clear();
        registry.cover_validated(&validated, &positions);
    }

    // A notice without market identity can describe execution on any market
    pub(super) fn has_market_notice(&self, instrument_id: InstrumentId) -> bool {
        let registry = self.registry.lock().expect("fill registry");
        self.has_market_notice_held(instrument_id, &registry)
    }

    fn has_market_notice_held(&self, instrument_id: InstrumentId, registry: &FillRegistry) -> bool {
        self.notices_positions.contains_key(&instrument_id)
            || self.uncovered_market_fill(instrument_id, registry)
            || self
                .notices_orders
                .values()
                .any(|notice| notice.instrument.is_none_or(|id| id == instrument_id))
    }

    /// A fill notice blocks settlement until it is covered or staged for this pass.
    ///
    /// Only an exact version successfully staged by this pass excuses it.
    /// Provisional matches filled in before a failed coverage result do not.
    /// Staging is not retirement. The final guard is what marks and retires.
    /// Design:101.
    fn uncovered_market_fill(&self, instrument_id: InstrumentId, registry: &FillRegistry) -> bool {
        registry.notices().iter().any(|(trade, notice)| {
            if notice.rest_covered {
                return false;
            }
            if notice.instrument.is_some_and(|id| id != instrument_id) {
                return false;
            }
            let staged = self.staged_fills.iter().any(|row| {
                row.trade == *trade
                    && row.version != 0
                    && notice.version == row.version
                    && row.client.zip(row.terms).is_none_or(|(client, terms)| {
                        registry
                            .evaluate(client, row.trade, Some(terms))
                            .installed()
                    })
            });
            !staged
        })
    }

    /// Commit's inner order is SettlementBarrier then FillRegistry. This test
    /// wrapper takes that same order and then calls the held-guard calculation.
    #[cfg(test)]
    pub(super) fn advance_recovery(&mut self, start: UnixNanos) {
        let barrier_handle = Arc::clone(&self.barrier);
        let registry_handle = Arc::clone(&self.registry);
        let barrier = barrier_handle.lock().expect("settlement barrier lock");
        let registry = registry_handle.lock().expect("fill registry");
        self.advance_recovery_held(start, &registry, &barrier);
    }

    /// Window calculation from guards the caller already holds.
    ///
    /// Commit must not lock the registry or the barrier again. Design:68, Design:57.
    fn advance_recovery_held(
        &mut self,
        start: UnixNanos,
        registry: &FillRegistry,
        barrier: &super::settlement::SettlementBarrier,
    ) {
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

        // Design:68. The lower bound is the earliest still-unresolved fill time.
        // Design:57. Only unaccepted application debt also refuses to move past the
        // previous window. A REST-covered notice must not freeze that older start
        // when a later notice is the remaining obligation.
        let start = if !registry.has_open_fill_debt() {
            start
        } else {
            let mut start = if let Some(floor) = registry.obligation_floor() {
                start.min(floor)
            } else {
                start
            };
            if registry.has_application_debt() {
                start = start.min(self.start);
            }
            start
        };
        self.start = barrier.recovery_start(start);
    }

    pub(super) fn source_order(&self, value: &VenueOrder) -> anyhow::Result<Option<OrderAny>> {
        let venue_id = VenueOrderId::new_checked(&value.order_id)?;
        let wire_id = (!value.client_order_id.is_empty())
            .then(|| ClientOrderId::new_checked(&value.client_order_id))
            .transpose()?;

        let by_venue = self
            .bindings
            .get(&venue_id)
            .and_then(|id| self.orders.get(&id));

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
        for fill in fills {
            anyhow::ensure!(
                fill.account_id == emitter.account_id(),
                "private fill account mismatch"
            );
            self.observe_recovery_fill(source, &order, fill)?;
        }
        self.plan_from_registry(source, fills, instrument, emitter, ts_init, order)
    }

    /// Build the private plan from registry inclusion.
    ///
    /// A private trade plus a missing application row is not an engine receipt.
    /// Design:588, Design:106, root 2.
    pub(super) fn plan_from_registry(
        &self,
        source: &VenueOrder,
        fills: &[FillReport],
        instrument: &BinaryOption,
        emitter: &ExecutionEventEmitter,
        ts_init: UnixNanos,
        mut order: OrderAny,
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

        let reported = source.fill_count_fp.0;
        let required = self.report_gap(venue_id, None).max(reported);
        if required == reported && self.order_is_stale(source, fills, &order, ts_last) {
            return Ok(None);
        }

        let held = source.status == VenueStatus::Canceled
            && self.order_awaits_fills(venue_id, source, fills);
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

        if let Some((quantity, price)) =
            self.recovery_terms(&order, source, instrument, ts_last, mapped)?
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
        let mut withheld = false;
        let mut sources = Vec::with_capacity(fills.len());

        for fill in fills {
            // Order inclusion and signed-net inclusion are separate. Design:106, root 2.
            // Capture the validated row before a skip, an opening failure, or the next fill.
            // An exact included fill still passes through the evaluator so a candidate
            // objection can clear. A rejected candidate is not applied to this plan.
            let terms = terms_of(fill);
            sources.push((fill.trade_id, terms));
            let (order_included, net_included, proved, retry) = {
                let registry = self.registry.lock().expect("fill registry");
                let evidence = registry.evaluate(id, fill.trade_id, Some(terms));
                let accepted = registry.is_accepted(id, fill.trade_id);
                // An exact source may repair a candidate objection without clearing it.
                // A contrary source cannot authorize a cancel. Dispatch installs only
                // a usable source. Clearance waits for the successful finish.
                let usable = evidence.source_eligible();
                if !usable {
                    withheld = true;
                }
                // Both effects are already on this base. Another plan would double count.
                if evidence.order_present() && evidence.net_present() {
                    continue;
                }
                // A row that is not Accepted still reaches the opening check or the
                // send fence. Leaving it out makes the cumulative check fail first.
                // An Accepted repair needs a mapped source the established facts accept.
                // A candidate objection does not block that repair.
                let may_project = !accepted || (usable && mapped);
                if !may_project {
                    withheld = true;
                    continue;
                }
                let retry =
                    registry
                        .declined_attempt(id, fill.trade_id)
                        .map(|attempt| RetryPredecessor {
                            attempt,
                            session: self.session.clone(),
                            admitted: false,
                        });
                (
                    evidence.order_present(),
                    evidence.net_present(),
                    accepted,
                    retry,
                )
            };

            let already_on_order = order.trade_ids().contains(&&fill.trade_id);
            let net = !net_included;
            if !order_included && !already_on_order {
                let filled = OrderFilled::new(
                    order.trader_id(),
                    order.strategy_id(),
                    instrument.id,
                    id,
                    venue_id,
                    emitter.account_id(),
                    fill.trade_id,
                    context.identity.order_side,
                    context.identity.order_type,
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
                );

                let event = OrderEventAny::Filled(filled);
                order.apply(event.clone())?;
                // A proof already on the key suppresses the copy. Design:42, root 1.
                let send = !proved;
                fresh.push(PlannedFill {
                    event: Some(event),
                    report: fill.clone(),
                    send,
                    net,
                    // Only a Declined resend carries retry authority. An initial
                    // Noticed send and a pure projection do not.
                    retry: send.then_some(retry).flatten(),
                });
            } else {
                fresh.push(PlannedFill {
                    event: None,
                    report: fill.clone(),
                    send: false,
                    net,
                    retry: None,
                });
            }
        }

        let available = order.filled_qty().as_decimal();
        if available != reported || required > reported {
            let registry = self.registry.lock().expect("fill registry");
            let has_omission = |trade| {
                registry.is_accepted(id, trade)
                    && !registry.evaluate(id, trade, None).credits()
                    && !fills.iter().any(|fill| fill.trade_id == trade)
            };
            anyhow::ensure!(
                mapped
                    && !withheld
                    && available <= reported
                    && !registry
                        .open_child_fills(id, venue_id, instrument.id)
                        .any(has_omission),
                "private order fill coverage is incomplete"
            );
            drop(registry);
            let receipt = reports::order(
                source,
                instrument,
                emitter.account_id(),
                Some(&original),
                ts_init,
            )?;
            anyhow::bail!(MissingFillDetail {
                venue_order_id: venue_id,
                instrument_id: instrument.id,
                earliest: original.ts_init().min(ts_accepted),
                available,
                required,
                receipt,
            });
        }

        if !withheld
            && mapped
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

        let external = if order.strategy_id().is_external() {
            // A held cancellation reports the order as still resting
            let open = (held && !order.is_closed()).then(|| VenueOrder {
                status: VenueStatus::Resting,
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
            sources,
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

            let increase_pending = order.has_pending_update_command()
                || self
                    .mutations
                    .get(&order.client_order_id())
                    .is_some_and(|pending| {
                        pending.dispatched
                            && pending.terms.is_some_and(|(qty, _)| qty > order.quantity())
                    });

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

        if (mapped && source.status == VenueStatus::Canceled)
            || !self.order_is_current(order, source, ts_last)
            || order.quantity().as_decimal() == qty && order.price() == Some(price)
        {
            return Ok(None);
        }

        let quantity = Quantity::from_decimal_dp(qty, instrument.size_precision)?;
        Ok(Some((quantity, price)))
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
                    .any(|fill| !self.order_effect_matches(id, fill)))
        {
            self.barrier
                .lock()
                .expect("settlement barrier lock")
                .block();
            anyhow::bail!("unapplied execution evidence after settlement");
        }

        Ok(())
    }

    fn report_order_covered(&self, id: ClientOrderId, filled: Decimal) -> bool {
        self.orders
            .get(&id)
            .is_some_and(|context| context.order.filled_qty().as_decimal() >= filled)
    }

    pub(super) fn admit_reports(
        &mut self,
        cache: &Cache,
        orders: &[OrderStatusReport],
        fills: &[FillReport],
        fill_owners: &HashMap<(VenueOrderId, TradeId), super::ReportFillOwner>,
        omissions: Option<ReportOmissions<'_>>,
    ) -> anyhow::Result<()> {
        let mut barrier = self.barrier.lock().expect("settlement barrier lock");
        let mut changed = false;

        let omitted = if let Some(omissions) = omissions {
            let validated = omissions.through.and_then(|through| {
                if let Some(through) = through {
                    self.check_report_omissions(
                        cache,
                        &mut barrier,
                        orders,
                        fills,
                        omissions.orders,
                        through,
                    )?;
                }
                Ok(())
            });
            // The socket producer can publish a notice before the worker consumes it. Hold the
            // registry through the omission decision, after checks that read it via `projected`.
            let mut registry = self.registry.lock().expect("fill registry");
            let ownership = (omissions.recheck)(self, &mut registry);
            validated?;
            ownership?;
            Some(omissions.orders)
        } else {
            None
        };

        for report in orders {
            let received = Self::order_report_received(cache, report);
            let covered = report
                .client_order_id
                .is_some_and(|id| self.report_order_covered(id, report.filled_qty.as_decimal()));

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
            if omitted.is_some_and(|omitted| omitted.contains(&report.venue_order_id)) {
                continue;
            }

            // Conversion already handed off complete owned observations. For an
            // unclassified report keep the searchable bound until it can be bound.
            let owner = fill_owners.get(&(report.venue_order_id, report.trade_id));
            if !matches!(owner, Some(super::ReportFillOwner::Owned)) {
                self.registry.lock().expect("fill registry").retain_rest(
                    report.trade_id.as_str(),
                    report.trade_id.as_str(),
                    report.instrument_id.symbol.as_str(),
                    report.venue_order_id.as_str(),
                    report.ts_event,
                    None,
                );
            }
            if !self.check_fill_report(cache, &mut barrier, report)? {
                barrier.admit_fill(report);
                self.start = self.start.min(report.ts_event);
                changed = true;
            }
            if let Some(owner) = owner {
                let terms = terms_of(report);
                let registry = self.registry.lock().expect("fill registry");
                let client =
                    match owner {
                        super::ReportFillOwner::Owned => report
                            .client_order_id
                            .or_else(|| cache.client_order_id(&report.venue_order_id).copied())
                            .or_else(|| registry.owned_report_client(None, report.trade_id, terms)),
                        super::ReportFillOwner::External(id) => {
                            let ticker = report.instrument_id.symbol.as_str();
                            let notice_matches = registry
                                .notices()
                                .get(&report.trade_id)
                                .is_none_or(|notice| {
                                    !notice.malformed_order
                                        && notice
                                            .order
                                            .is_none_or(|venue| venue == report.venue_order_id)
                                        && notice.instrument.is_none_or(|instrument| {
                                            instrument == report.instrument_id
                                        })
                                        && (notice.ticker.is_empty() || notice.ticker == ticker)
                                });
                            let intake_matches = registry
                                .rest_rows()
                                .get(&report.trade_id)
                                .is_none_or(|row| {
                                    row.venue_order_id == report.venue_order_id.as_str()
                                        && row.ticker == ticker
                                        && row.terms.is_none_or(|expected| expected == terms)
                                });
                            (notice_matches && intake_matches).then_some(*id)
                        }
                    };
                if client.is_some_and(|id| {
                    registry
                        .evaluate(id, report.trade_id, Some(terms))
                        .source_eligible()
                }) {
                    let charge = self.ledger.prepare_fill(report.trade_id, terms)?;
                    self.ledger.install_fill(report.trade_id, charge);
                }
            }
        }

        if changed {
            self.session = UUID4::new().to_string();
            self.epoch = None;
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
                && barrier.recovery_start(self.start) > through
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

    fn check_fill_report(
        &self,
        cache: &Cache,
        barrier: &mut SettlementBarrier,
        report: &FillReport,
    ) -> anyhow::Result<bool> {
        let id = report
            .client_order_id
            .or_else(|| cache.client_order_id(&report.venue_order_id).copied());
        let received = id
            .and_then(|id| cache.order_ref(&id))
            .is_some_and(|order| order.trade_ids().contains(&&report.trade_id));
        let covered = id.is_some_and(|id| self.order_effect_matches(id, report));

        if !received
            && (cache.instrument_close(&report.instrument_id).is_some()
                || barrier.sealed(report.instrument_id) && !covered)
        {
            barrier.block();
            anyhow::bail!("unapplied fill report after settlement");
        }

        Ok(received)
    }

    /// Captures a validated row before another row or a stale plan can discard it.
    pub(super) fn observe_recovery_fill(
        &self,
        source: &VenueOrder,
        order: &OrderAny,
        fill: &FillReport,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            fill.instrument_id == order.instrument_id()
                && fill.venue_order_id.as_str() == source.order_id
                && fill
                    .client_order_id
                    .is_none_or(|id| id == order.client_order_id())
                && fill.order_side == order.order_side()
                && fill.commission.currency == Currency::USD()
                && fill.commission.as_decimal() >= Decimal::ZERO
                && fill.ts_event >= timestamp(&source.created_time)?
                && fill.ts_event <= timestamp(&source.last_update_time)?,
            "private fill identity or fee mismatch"
        );
        let mut registry = self.registry.lock().expect("fill registry");
        let client = order.client_order_id();
        registry.observe_bound(
            client,
            fill.trade_id,
            fill.ts_event,
            !order.strategy_id().is_external(),
            Some(fill.venue_order_id),
            Some(fill.instrument_id),
        );
        registry.observe_candidate(client, fill.trade_id, terms_of(fill));
        Ok(())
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

        ts_last < source_ts && source.fill_count_fp.0 <= order.filled_qty().as_decimal() && {
            let registry = self.registry.lock().expect("fill registry");
            fills.iter().all(|fill| {
                registry
                    .evaluate(id, fill.trade_id, Some(terms_of(fill)))
                    .order_present()
            })
        }
    }

    // A canceled order stays open until REST shows the fills notified for it
    fn order_awaits_fills(
        &self,
        venue_id: VenueOrderId,
        source: &VenueOrder,
        fills: &[FillReport],
    ) -> bool {
        self.notices_orders
            .get(&venue_id)
            .is_some_and(|notice| notice.filled > source.fill_count_fp.0)
            || self
                .registry
                .lock()
                .expect("fill registry")
                .notices()
                .iter()
                .any(|(id, notice)| {
                    notice.order == Some(venue_id) && fills.iter().all(|fill| fill.trade_id != *id)
                })
    }

    fn cancel_awaits_fills(&self, plan: &OrderPlan, registry: &FillRegistry) -> bool {
        if !plan
            .after
            .iter()
            .any(|event| matches!(event, OrderEventAny::Canceled(_)))
        {
            return false;
        }

        let venue = plan.venue_id;
        let instrument = plan.original.instrument_id();
        let external = plan.external.is_some();
        // The producer can record a newer fill after the pass checked notices
        (external
            && (registry.has_identity_conflict()
                || registry
                    .rest_rows()
                    .values()
                    .any(|row| row.venue_order_id == venue.as_str())))
            || self
                .notices_orders
                .get(&venue)
                .is_some_and(|notice| notice.filled > plan.result.filled_qty().as_decimal())
            || registry.notices().iter().any(|(trade, notice)| {
                !notice.rest_covered
                    && notice.order.map_or_else(
                        || {
                            external
                                && (notice.ticker.is_empty()
                                    || notice.ticker == instrument.symbol.as_str())
                        },
                        |order| order == venue,
                    )
                    && !self.validated_fills.iter().any(|row| {
                        row.trade == *trade
                            && row.version == notice.version
                            && row.venue_order.is_some_and(|order| {
                                order != venue || plan.sources.iter().any(|(id, _)| id == trade)
                            })
                    })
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

    /// Checks a source against the event on the installed private order.
    fn order_effect_matches(&self, id: ClientOrderId, fill: &FillReport) -> bool {
        let registry = self.registry.lock().expect("fill registry");
        let evidence = registry.evaluate(id, fill.trade_id, Some(terms_of(fill)));
        evidence.source_eligible() && evidence.order_present()
    }

    /// Opening nets from contributions still missing on this base. Design:106, root 2.
    pub(super) fn missing_net_base(
        &mut self,
        plans: &[OrderPlan],
        positions: &[MarketPosition],
        settlements: &[Settlement],
    ) -> anyhow::Result<HashMap<InstrumentId, Decimal>> {
        let mut openings = self.positions.clone();
        let mut deltas = HashMap::new();

        // Only a contribution missing from this base. Design:106, root 2.
        for planned in plans.iter().flat_map(|plan| &plan.fresh) {
            if !planned.net {
                continue;
            }
            let fill = &planned.report;
            let signed = if fill.order_side == OrderSide::Buy {
                fill.last_qty.as_decimal()
            } else {
                -fill.last_qty.as_decimal()
            };

            let (delta, latest) = deltas
                .entry(fill.instrument_id)
                .or_insert((Decimal::ZERO, fill.ts_event));
            *delta = delta
                .checked_add(signed)
                .context("initial position delta overflow")?;
            *latest = (*latest).max(fill.ts_event);
        }

        let current = positions.iter().map(|row| {
            let id = crate::common::parse::parse_instrument_id(&row.ticker)?;
            let time = timestamp(&Field::Value(row.last_updated_ts));
            Ok::<_, anyhow::Error>((id, Some(row.position_fp.0), time, false))
        });
        let settled = settlements
            .iter()
            .map(|s| Ok((s.instrument_id, s.net, Ok(s.ts_event), true)));
        let mut resolved = 0;
        let mut opening_error = None;
        for row in current.chain(settled) {
            let (id, net, time, settled) = row?;
            let contribution = deltas.remove(&id);
            let Some(net) = net else {
                anyhow::ensure!(
                    openings.contains_key(&id),
                    "settlement lacks cached opening authority"
                );
                continue;
            };
            let delta = contribution.map_or(Decimal::ZERO, |(delta, _)| delta);
            match self.opening(id, net, delta) {
                Ok(opening) => {
                    openings.insert(id, opening);
                }
                Err(e) => {
                    let Some(observations) = &mut self.opening_observations else {
                        return Err(e);
                    };
                    if !matches!(e.downcast_ref(), Some(RecoveryContextError::Position)) {
                        opening_error.get_or_insert(e);
                        continue;
                    }
                    observations.entry(id).or_insert(OpeningObservation {
                        net,
                        ts: time?,
                        settled,
                    });
                    self.barrier
                        .lock()
                        .expect("settlement barrier lock")
                        .track(id);
                    continue;
                }
            }
            if let Some(first) = self
                .opening_observations
                .as_ref()
                .and_then(|rows| rows.get(&id))
            {
                let ts = time?;
                let continuous = net == first.net
                    && ts >= first.ts
                    && (!first.settled || settled && ts == first.ts);
                let supported = contribution.map_or_else(
                    || self.positions_ts.contains_key(&id) && self.positions.get(&id) == Some(&net),
                    |(_, latest)| latest < first.ts,
                );
                let pending_close = !settled
                    && self
                        .barrier
                        .lock()
                        .expect("settlement barrier lock")
                        .requested()
                        .iter()
                        .any(|(target, _, _)| *target == id);
                resolved += usize::from(continuous && supported && !pending_close);
            }
        }

        if let Some(e) = opening_error {
            return Err(e);
        }
        anyhow::ensure!(
            deltas.keys().all(|id| self.observed_opening(*id)),
            "fills lack explicit position coverage"
        );
        anyhow::ensure!(
            self.opening_observations.as_ref().map_or(0, HashMap::len) == resolved,
            RecoveryContextError::Position
        );
        Ok(openings)
    }

    fn opening(&self, id: InstrumentId, net: Decimal, delta: Decimal) -> anyhow::Result<Decimal> {
        let opening = net
            .checked_sub(delta)
            .context("initial position overflow")?;

        let prior = self.positions.get(&id);
        if !prior.map_or(opening.is_zero(), |prior| *prior == opening) {
            if prior.is_none() || !self.positions_ts.contains_key(&id) {
                return Err(RecoveryContextError::Position.into());
            }

            anyhow::bail!("position cycle lacks cached opening authority");
        }

        Ok(opening)
    }

    pub(super) fn check_amendments(&self, plans: &[OrderPlan]) -> anyhow::Result<()> {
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
    ) -> anyhow::Result<()> {
        for settlement in settlements {
            let id = settlement.instrument_id;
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
            self.barrier
                .lock()
                .expect("settlement barrier lock")
                .check_signature(id, settlement.value, settlement.ts_event)?;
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

        for (_, planned) in ordered_fills(plans) {
            if !planned.net {
                continue;
            }
            let fill = &planned.report;
            apply_fill(&mut positions, fill.instrument_id, fill)?;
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

    pub(super) fn has_dispatch_opening(&self, plan: &OrderPlan) -> bool {
        let id = plan.original.instrument_id();
        self.positions_ts.contains_key(&id) && self.positions.contains_key(&id)
            || plan.fresh.iter().all(|fill| !fill.net)
    }

    /// Hold of one order that is already installed. `None` releases a closed order.
    ///
    /// A proposed plan result is not a reservation. The amount is computed before
    /// the offer so the commit itself does not call back into pricing.
    fn commit_reservation(&mut self, id: ClientOrderId, amount: Option<Decimal>) {
        self.ledger.release(id);
        if let Some(amount) = amount {
            // `release` removed the key. `reserve` only fails when it is still present.
            self.ledger
                .reserve(id, amount)
                .expect("released client reservation can be replaced");
        }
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
        self.dispatch_plans(plans, emitter, None, u64::MAX)
            .map(|_| ())
    }

    /// Dispatch one pass. `transport` is the last active-epoch sample, taken on the
    /// producer guard the caller already holds.
    ///
    /// # Errors
    ///
    /// Returns [`RetryRefused`] when a running collector skips a required retry.
    /// A channel error is returned unchanged. A retired collector is not refused here.
    pub(super) fn dispatch_plans(
        &mut self,
        plans: Vec<OrderPlan>,
        emitter: &ExecutionEventEmitter,
        transport: Option<TransportSample<'_>>,
        objection_cutoff: u64,
    ) -> anyhow::Result<DispatchedPlans> {
        let fills = ordered_fills(&plans);
        let mut rejected: HashSet<ClientOrderId> = HashSet::new();

        // Prevalidate every fallible scratch change before any send. Design:42, root 1.
        let mut preview_positions = self.positions.clone();
        for (_, planned) in &fills {
            if !planned.net {
                continue;
            }
            apply_fill(
                &mut preview_positions,
                planned.report.instrument_id,
                &planned.report,
            )?;
        }

        for plan in &plans {
            self.begin_plan(plan, emitter)?;
        }

        for (index, planned) in fills {
            let plan = &plans[index];
            let id = plan.original.client_order_id();
            let report = &planned.report;
            let owned = !plan.original.strategy_id().is_external();
            // Price the scratch before the offer. The commit below only inserts this amount.
            let projected_hold = if let Some(event) = &planned.event {
                let mut scratch = self
                    .orders
                    .get(&id)
                    .expect("plan owns context")
                    .order
                    .clone();
                scratch
                    .apply(event.clone())
                    .map_err(|error| anyhow::anyhow!(error))?;
                Some(reservation_amount(&scratch)?)
            } else {
                None
            };

            // Reserve, send, and commit under one registry lock. Design:42, Design:56, root 1.
            // try_send_order_event only offers the channel. It does not borrow Cache or run the engine.
            // Owner-first: private state is already held. Wait so the owner can take the registry
            // lock, then block in `registry.lock` below. Design:42, Design:56, root 1.
            // Other peers send in parallel. Only the armed registry waits. Design:42, root 1.
            #[cfg(test)]
            let owner_first = OWNER_FIRST.load(std::sync::atomic::Ordering::SeqCst)
                && send_fence_targets(&self.registry);
            #[cfg(test)]
            if owner_first {
                wait_send_fence();
                REGISTRY_WAIT.store(true, std::sync::atomic::Ordering::SeqCst);
            }
            let mut registry = self.registry.lock().expect("fill registry");
            #[cfg(test)]
            if owner_first {
                REGISTRY_WAIT.store(false, std::sync::atomic::Ordering::SeqCst);
                OWNER_FIRST.store(false, std::sync::atomic::Ordering::SeqCst);
            }
            let terms = terms_of(report);
            let accepted_now = registry.is_accepted(id, report.trade_id);
            let retry_ready = planned.retry.as_ref().is_some_and(|retry| {
                retry.admitted
                    && registry.declined_retry_ready(id, report.trade_id, retry.attempt, terms)
            });
            // Authority is gone and no positive won. Do not enqueue or install.
            if planned.retry.is_some() && !accepted_now && !retry_ready {
                drop(registry);
                if self.retry_collector_current(self.spawned_generation) {
                    return Err(RetryRefused.into());
                }
                continue;
            }

            registry.observe_bound(
                id,
                report.trade_id,
                report.ts_event,
                owned,
                Some(report.venue_order_id),
                Some(report.instrument_id),
            );
            // Re-evaluate under this guard. A positive that wins before reservation
            // suppresses the offer. An Accepted effect still needs a mapped source
            // the established facts accept. An unmapped or contrary source installs
            // nothing. An exact mapped candidate clears only its own objection.
            let evidence = registry.evaluate(id, report.trade_id, Some(terms));
            // A candidate objection stays set. An exact eligible source may still
            // install the missing effect. A contrary source installs nothing and
            // does not authorize this plan's cancel, time, or mutation.
            let projects = retry_ready
                || evidence.supports_repair(objection_cutoff) && (!accepted_now || plan.mapped);
            if !projects {
                drop(registry);
                rejected.insert(id);
                if let Some(context) = self.orders.get(&id) {
                    self.barrier
                        .lock()
                        .expect("settlement barrier lock")
                        .receipt(&context.order);
                }
                continue;
            }
            let charge = self.ledger.prepare_fill(report.trade_id, terms)?;
            let order_included = evidence.order_present();
            let net_included = evidence.net_present();
            let event_id = planned.event.as_ref().map(|event| match event {
                OrderEventAny::Filled(filled) => filled.event_id,
                _ => UUID4::new(),
            });
            // A winning positive suppresses only the send. Missing projection stays.
            let sending = !accepted_now
                && planned.send
                && planned.event.is_some()
                && event_id
                    .is_some_and(|event_id| registry.begin_send(id, report.trade_id, event_id));
            if planned.retry.is_some() && !accepted_now && !sending {
                drop(registry);
                if self.retry_collector_current(self.spawned_generation) {
                    return Err(RetryRefused.into());
                }
                continue;
            }
            if sending {
                // Design:42, Design:56, root 1. The registry lock is held. A proof can close the
                // sender or observe the owner racing this reservation before try_send.
                // A fence armed for a different peer must not close this sender.
                #[cfg(test)]
                if send_fence_targets(&self.registry) {
                    wait_send_fence();
                }
                // The cutoff is this read: after the fence, immediately before the offer.
                // A loss observed earlier still refuses. A loss after this read does not.
                if planned.retry.is_some()
                    && let Some(check) = transport.as_ref()
                {
                    let fresh = (check.sample)();
                    if fresh != Some(check.epoch) {
                        registry.abort_send(id, report.trade_id);
                        drop(registry);
                        if self.retry_collector_current(self.spawned_generation) {
                            return Err(RetryRefused.into());
                        }
                        continue;
                    }
                }
                let sent = if plan.external.is_some() {
                    emitter
                        .try_send_execution_report(ExecutionReport::Fill(Box::new(report.clone())))
                } else {
                    emitter.try_send_order_event(
                        planned
                            .event
                            .clone()
                            .expect("sending requires the planned event"),
                    )
                };
                if let Err(error) = sent {
                    // Design:42, root 1. Channel failure restores the predecessor and installs nothing.
                    registry.abort_send(id, report.trade_id);
                    drop(registry);
                    return Err(error);
                }
            }

            self.ledger.install_fill(report.trade_id, charge);
            if !order_included {
                if let Some(event) = planned.event.clone() {
                    if let Err(error) = self
                        .orders
                        .get_mut(&id)
                        .expect("plan owns context")
                        .order
                        .apply(event)
                    {
                        if sending {
                            registry.abort_send(id, report.trade_id);
                        }
                        drop(registry);
                        return Err(error.into());
                    }
                    registry.install_order_effect(id, report.trade_id, terms);
                    // Field assignment keeps the registry guard. A method on `self`
                    // would borrow the registry lock's owner again.
                    if let Some(amount) = projected_hold {
                        self.ledger.release(id);
                        if let Some(amount) = amount {
                            self.ledger
                                .reserve(id, amount)
                                .expect("released client reservation can be replaced");
                        }
                    }
                } else if let Some(installed) = self.orders.get(&id).and_then(|context| {
                    context
                        .order
                        .events()
                        .into_iter()
                        .find_map(|event| match event {
                            OrderEventAny::Filled(fill) if fill.trade_id == report.trade_id => {
                                FillTerms::from_event(fill)
                            }
                            _ => None,
                        })
                }) {
                    registry.install_order_effect(id, report.trade_id, installed);
                }
            }

            if planned.net && !net_included {
                if let Err(error) = apply_fill(&mut self.positions, report.instrument_id, report) {
                    if sending {
                        registry.abort_send(id, report.trade_id);
                    }
                    drop(registry);
                    return Err(error);
                }
                registry.install_net_effect(
                    id,
                    report.trade_id,
                    super::fill_registry::NetEffect::Committed(terms),
                );
                self.positions_ts
                    .entry(report.instrument_id)
                    .and_modify(|ts| *ts = (*ts).max(report.ts_event))
                    .or_insert(report.ts_event);
            }

            if sending {
                registry.commit_send(id, report.trade_id);
            }
            // Order, net, inclusion, reservation, and Pending UUID share this guard.
            #[cfg(test)]
            let fill_commit = self.test_gaps.fill_commit.clone();
            #[cfg(test)]
            let fill_snapshot = FillCommit {
                client: id,
                trade: report.trade_id,
                filled: self
                    .orders
                    .get(&id)
                    .map(|context| context.order.filled_qty().as_decimal())
                    .unwrap_or_default(),
                leaves: self
                    .orders
                    .get(&id)
                    .map(|context| context.order.leaves_qty().as_decimal())
                    .unwrap_or_default(),
                net: self
                    .positions
                    .get(&report.instrument_id)
                    .copied()
                    .unwrap_or_default(),
                locked: self
                    .ledger
                    .balance()
                    .ok()
                    .map(|balance| balance.locked.as_decimal())
                    .unwrap_or_default(),
                order_included: registry.is_order_included(id, report.trade_id),
                net_included: registry.is_net_included(id, report.trade_id),
                attempt: registry.attempt_id(id, report.trade_id),
                reserved: self.ledger.client_reservation(id),
            };
            drop(registry);
            #[cfg(test)]
            if let Some(hook) = fill_commit {
                hook(fill_snapshot);
            }
        }

        let registry_handle = Arc::clone(&self.registry);
        let barrier_handle = Arc::clone(&self.barrier);
        let mut dispatched = DispatchedPlans {
            objection_cutoff,
            ..DispatchedPlans::default()
        };
        for plan in plans {
            let id = plan.original.client_order_id();
            let instrument = plan.original.instrument_id();
            let mut barrier = barrier_handle.lock().expect("settlement barrier lock");
            let mut registry = registry_handle.lock().expect("fill registry");
            for &(trade, terms) in &plan.sources {
                let evidence = registry.evaluate(id, trade, Some(terms));
                if (evidence.order_present() || registry.is_accepted(id, trade))
                    && evidence.supports_repair(objection_cutoff)
                {
                    let charge = self.ledger.prepare_fill(trade, terms)?;
                    self.ledger.install_fill(trade, charge);
                }
            }
            if rejected.contains(&id)
                || self.cancel_awaits_fills(&plan, &registry)
                || plan.sources.iter().any(|&(trade, terms)| {
                    !registry
                        .evaluate(id, trade, Some(terms))
                        .corroborates(objection_cutoff)
                })
            {
                dispatched.rejected_markets.insert(instrument);
                continue;
            }

            let records_execution = plan_contributes(&plan);
            let source_ts = plan.source_ts;
            let has_events = plan.has_events();
            if let Some(client) = plan.covered_client() {
                dispatched.mapped_children.insert(client);
                dispatched.fill_sources.extend(plan.fill_sources());
            }
            self.finish_plan(plan, emitter)?;
            if has_events {
                barrier.receipt(&self.orders.get(&id).expect("plan owns context").order);
            }
            if records_execution {
                registry.note_execution_time(instrument, source_ts);
            }
        }

        Ok(dispatched)
    }

    fn begin_plan(
        &mut self,
        plan: &OrderPlan,
        emitter: &ExecutionEventEmitter,
    ) -> anyhow::Result<()> {
        let id = plan.original.client_order_id();
        // Price the original and every preliminary event before insertion.
        // A failed scratch changes no client binding, order, or reservation.
        let original_hold = reservation_amount(&plan.original)?;
        let mut staged = plan.original.clone();
        let mut staged_holds = Vec::with_capacity(plan.before.len());
        for event in &plan.before {
            staged
                .apply(event.clone())
                .map_err(|error| anyhow::anyhow!(error))?;
            staged_holds.push(reservation_amount(&staged)?);
        }

        self.bindings.install(plan.venue_id, &plan.original, None);
        let source_ts = self
            .orders
            .get(&id)
            .map_or(plan.source_ts, |context| context.source_ts);
        self.orders.insert(
            id,
            PrivateOrder {
                order: plan.original.clone(),
                source_ts,
            },
        );
        // The installed original and its reservation are one fact before any
        // later send, including the preliminary execution report.
        self.commit_reservation(id, original_hold);
        if original_hold.is_some() {
            self.ledger.release_external(plan.venue_id);
        }
        #[cfg(test)]
        if let Some(hook) = self.test_gaps.original_reserved.clone() {
            let snapshot = OriginalReservation {
                client: id,
                venue: plan.venue_id,
                amount: self.ledger.client_reservation(id),
                status: self
                    .orders
                    .get(&id)
                    .map(|context| context.order.status())
                    .unwrap_or(plan.original.status()),
                locked: self
                    .ledger
                    .balance()
                    .ok()
                    .map(|balance| balance.locked.as_decimal())
                    .unwrap_or_default(),
            };
            hook(snapshot);
        }

        if let Some(report) = &plan.external_before {
            emitter.try_send_execution_report(ExecutionReport::OrderWithFills(
                Box::new(report.clone()),
                Vec::new(),
            ))?;
        }

        for (event, amount) in plan.before.iter().zip(staged_holds) {
            if plan.external.is_none() {
                emitter.try_send_order_event(event.clone())?;
            }

            self.orders
                .get_mut(&id)
                .expect("plan owns context")
                .order
                .apply(event.clone())?;
            self.commit_reservation(id, amount);
        }

        let installed = &self.orders[&id].order;
        let account = installed.account_id().filter(|account| {
            *account == emitter.account_id()
                && installed.venue_order_id() == Some(plan.venue_id)
                && plan.mapped
        });
        self.bindings.install(plan.venue_id, installed, account);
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

        let mut staged = self
            .orders
            .get(&id)
            .expect("plan owns context")
            .order
            .clone();
        let mut staged_holds = Vec::with_capacity(plan.after.len());
        for event in &plan.after {
            staged
                .apply(event.clone())
                .map_err(|error| anyhow::anyhow!(error))?;
            staged_holds.push(reservation_amount(&staged)?);
        }

        if let Some(report) = plan.external {
            emitter.try_send_execution_report(ExecutionReport::OrderWithFills(
                Box::new(report),
                Vec::new(),
            ))?;

            for (event, amount) in plan.after.into_iter().zip(staged_holds) {
                self.orders
                    .get_mut(&id)
                    .expect("plan owns context")
                    .order
                    .apply(event)?;
                self.commit_reservation(id, amount);
            }
            if plan.mapped {
                self.ledger.release_external(plan.venue_id);
            }
        } else {
            for (event, amount) in plan.after.into_iter().zip(staged_holds) {
                emitter.try_send_order_event(event.clone())?;
                self.orders
                    .get_mut(&id)
                    .expect("plan owns context")
                    .order
                    .apply(event)?;
                self.commit_reservation(id, amount);
            }
        }

        {
            let context = self.orders.get_mut(&id).expect("plan owns context");
            if plan.mapped {
                context.source_ts = context.source_ts.max(plan.source_ts);
            }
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
        if let Some(observations) = &mut self.opening_observations {
            observations.remove(&id);
        }
        Ok(())
    }

    pub(super) fn settle(
        &mut self,
        instrument: &BinaryOption,
        value: Decimal,
        ts_event: UnixNanos,
        ts_init: UnixNanos,
        collection: Option<&DispatchedPlans>,
        emitter: &ExecutionEventEmitter,
    ) -> anyhow::Result<()> {
        let barrier = Arc::clone(&self.barrier);
        let mut barrier = barrier.lock().expect("settlement barrier lock");
        let registry = Arc::clone(&self.registry);
        let registry = registry.lock().expect("fill registry");
        if let Some(collection) = collection
            && (!collection.sources_installed(&registry, Some(instrument.id))
                || self.has_market_notice_held(instrument.id, &registry))
        {
            return Ok(());
        }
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
        barrier.prepare(instrument.id, value, ts_event, exposure)?;
        let mut positions = self.positions.clone();
        if apply_settlement(&mut positions, instrument.id, value)? {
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
        }
        if let Some(observations) = &mut self.opening_observations {
            observations.remove(&instrument.id);
        }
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
    pub(super) positions: HashSet<InstrumentId>,
}

#[derive(Debug, PartialEq, Eq, Deserialize)]
struct RecoveryOrderTerms {
    ticker: String,
    #[serde(default)]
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

        if !self.client_order_id.is_empty() && self.client_order_id != order.client_order_id {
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

#[derive(Debug)]
pub(super) struct StartupCash {
    pub(super) completion: Option<tokio::sync::oneshot::Sender<anyhow::Result<()>>>,
    started_at: UnixNanos,
    latest_fill_ts: UnixNanos,
}

impl StartupCash {
    pub(super) fn new(started_at: UnixNanos) -> Self {
        Self {
            completion: None,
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
    /// Validated REST detail was insufficient for the cumulative quantity.
    rest_shortfall: bool,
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

#[derive(Debug)]
pub(super) struct OpeningObservation {
    net: Decimal,
    ts: UnixNanos,
    settled: bool,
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
}

/// A running collector skipped a required retry projection. Not a channel error.
#[derive(Debug)]
pub(super) struct RetryRefused;

impl std::fmt::Display for RetryRefused {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("retry refused")
    }
}

impl std::error::Error for RetryRefused {}

/// Last active-epoch read on the producer guard the caller already holds.
pub(super) struct TransportSample<'a> {
    pub epoch: (u64, u64),
    pub sample: &'a dyn Fn() -> Option<(u64, u64)>,
}

/// One planned fill. `send` enqueues the engine event. `net` applies the signed quantity.
///
/// Design:106, root 2. Order inclusion and signed-net inclusion stay separate.
///
/// Declined predecessor captured while the fill was planned.
///
/// `admitted` is stamped at dispatch from the collecting worker, the planning
/// session, the active epoch, and this plan's mapped source. It is not authority
/// by itself: reservation re-reads the live row.
#[derive(Clone, Debug)]
pub(super) struct RetryPredecessor {
    pub attempt: UUID4,
    pub session: String,
    pub admitted: bool,
}

#[derive(Clone, Debug)]
pub(super) struct PlannedFill {
    pub event: Option<OrderEventAny>,
    pub report: FillReport,
    pub send: bool,
    pub net: bool,
    pub retry: Option<RetryPredecessor>,
}

/// A plan contributes a position source time only with traded quantity or a fresh fill.
///
/// A zero-fill cancellation supplies neither. The same predicate feeds the current
/// maximum and `record_execution`.
fn plan_contributes(plan: &OrderPlan) -> bool {
    plan.result.filled_qty().as_decimal() > Decimal::ZERO || !plan.fresh.is_empty()
}

/// Planned order events for one venue order, before they are emitted.
#[derive(Default)]
pub(super) struct DispatchedPlans {
    pub mapped_children: HashSet<ClientOrderId>,
    pub fill_sources: HashMap<(ClientOrderId, TradeId), FillTerms>,
    pub rejected_markets: HashSet<InstrumentId>,
    objection_cutoff: u64,
}

impl DispatchedPlans {
    pub(super) fn sources_installed(
        &self,
        registry: &FillRegistry,
        instrument: Option<InstrumentId>,
    ) -> bool {
        let rejected = instrument.map_or(!self.rejected_markets.is_empty(), |id| {
            self.rejected_markets.contains(&id)
        });
        !rejected
            && self.fill_sources.iter().all(|(&(client, trade), &terms)| {
                instrument.is_some_and(|id| id != terms.instrument_id)
                    || registry
                        .evaluate(client, trade, Some(terms))
                        .corroborates(self.objection_cutoff)
            })
    }
}

#[derive(Debug, thiserror::Error)]
#[error(
    "MissingFillDetail {venue_order_id} ({instrument_id}) from {earliest}: {available} of {required}"
)]
pub(super) struct MissingFillDetail {
    pub venue_order_id: VenueOrderId,
    pub instrument_id: InstrumentId,
    pub earliest: UnixNanos,
    pub available: Decimal,
    pub required: Decimal,
    receipt: Option<OrderStatusReport>,
}

#[derive(Debug)]
pub struct OrderPlan {
    original: OrderAny,
    result: OrderAny,
    venue_id: VenueOrderId,
    before: Vec<OrderEventAny>,
    fresh: Vec<PlannedFill>,
    after: Vec<OrderEventAny>,
    external: Option<OrderStatusReport>,
    external_before: Option<OrderStatusReport>,
    sources: Vec<(TradeId, FillTerms)>,
    source_ts: UnixNanos,
    pub(super) mapped: bool,
}

impl OrderPlan {
    pub(super) fn fill_sources(
        &self,
    ) -> impl Iterator<Item = ((ClientOrderId, TradeId), FillTerms)> + '_ {
        let client = self.original.client_order_id();
        self.sources
            .iter()
            .map(move |&(trade, terms)| ((client, trade), terms))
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

    /// Admitted retry fills on this plan after `admit_retries`.
    #[cfg(test)]
    pub(super) fn admitted_retries(&self) -> usize {
        self.fresh
            .iter()
            .filter(|fill| fill.retry.as_ref().is_some_and(|retry| retry.admitted))
            .count()
    }

    /// Client id when this collection's planner marked the plan mapped.
    ///
    /// `None` is not coverage. Finding 2. The raw venue row is not reclassified here.
    pub(super) fn covered_client(&self) -> Option<ClientOrderId> {
        self.mapped.then(|| self.result.client_order_id())
    }

    /// Stamp retry admission for this mapped child when the pass is still current.
    ///
    /// `eligible` is the collecting installation and the active epoch. The planning
    /// session must still be the session from before this pass's own invalidation.
    /// An unmapped child is never admitted.
    pub(super) fn admit_retries(
        &mut self,
        session_before: &str,
        eligible: bool,
        frozen: Option<&HashSet<(ClientOrderId, TradeId, UUID4)>>,
    ) {
        if !eligible || !self.mapped {
            return;
        }
        let client = self.original.client_order_id();
        for fill in &mut self.fresh {
            if let Some(retry) = &mut fill.retry
                && retry.session == session_before
                && frozen
                    .is_none_or(|set| set.contains(&(client, fill.report.trade_id, retry.attempt)))
            {
                retry.admitted = true;
            }
        }
    }
}

/// Reservation of an order that is already installed. A closed order has none.
fn reservation_amount(order: &OrderAny) -> anyhow::Result<Option<Decimal>> {
    if order.is_closed() {
        return Ok(None);
    }
    let price = order
        .price()
        .context("open order lacks a price for its reservation")?;
    Ok(Some(super::account::hold(
        order.order_side(),
        order.leaves_qty().as_decimal(),
        price.as_decimal(),
    )?))
}

fn ordered_fills(plans: &[OrderPlan]) -> Vec<(usize, PlannedFill)> {
    let mut fills = Vec::new();

    for (index, plan) in plans.iter().enumerate() {
        for planned in &plan.fresh {
            fills.push((index, planned.clone()));
        }
    }

    // Venue reconciliation uses execution time, then trade id. Design:106, root 2.
    fills.sort_by(|left, right| {
        left.1
            .report
            .ts_event
            .cmp(&right.1.report.ts_event)
            .then_with(|| left.1.report.trade_id.cmp(&right.1.report.trade_id))
    });

    fills
}

pub(super) fn terms_of(fill: &FillReport) -> FillTerms {
    FillTerms {
        side: fill.order_side,
        quantity: fill.last_qty,
        price: fill.last_px,
        commission: fill.commission,
        venue_order_id: fill.venue_order_id,
        instrument_id: fill.instrument_id,
        ts_event: fill.ts_event,
    }
}

pub(super) fn wire_order_id(value: &serde_json::Value) -> (Option<VenueOrderId>, bool) {
    let wire = value.get("order_id");
    let order = wire
        .and_then(serde_json::Value::as_str)
        .filter(|id| !id.is_empty())
        .and_then(|id| VenueOrderId::new_checked(id).ok());
    (order, wire.is_some() && order.is_none())
}

/// Parse one fill notice. The bool is true when a supplied field is present but unusable.
///
/// A missing `order_id` is a legacy omit. A null, empty, or non-string `order_id` is malformed
/// and must not be treated as that omit. Design:55, Design:68, root 3.
pub(super) fn parse_fill_notice(
    value: &serde_json::Value,
    instrument: Option<InstrumentId>,
    (order, malformed_order): (Option<VenueOrderId>, bool),
) -> anyhow::Result<(TradeId, FillNotice, bool)> {
    let raw = value
        .get("trade_id")
        .and_then(serde_json::Value::as_str)
        .context("private fill notification lacks stable identity")?;
    let id = TradeId::new_checked(raw)?;

    let mut malformed = false;
    if let Some(alias) = value.get("fill_id") {
        match alias.as_str() {
            Some(alias) if alias == raw => {}
            Some(_) => anyhow::bail!("private fill notification identities disagree"),
            None => malformed = true,
        }
    }

    let ticker = value
        .get("market_ticker")
        .and_then(serde_json::Value::as_str)
        .unwrap_or("")
        .to_owned();
    let ts_event = value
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

    malformed |= malformed_order;

    Ok((
        id,
        FillNotice {
            instrument,
            order,
            conflicting_order: None,
            ticker,
            ts_event,
            sequence: 0,
            version: 0,
            covered_version: None,
            rest_covered: false,
            malformed_order,
            contributed: None,
        },
        malformed,
    ))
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
impl PrivateState {
    pub(super) fn test_notice(
        &mut self,
        message: &crate::websocket::messages::KalshiWsMessage,
        terms: bool,
    ) -> anyhow::Result<()> {
        use crate::websocket::messages::KalshiWsMessage;
        match message {
            KalshiWsMessage::Fill(data) => self.test_fill(&data.msg),
            KalshiWsMessage::UserOrder(data) => {
                self.invalidate();
                self.test_order(&data.msg, terms)
            }
            KalshiWsMessage::MarketPosition(data) => {
                self.invalidate();
                self.test_position(&data.msg)
            }
            _ => unreachable!("private fixture"),
        }
    }

    fn test_fill(&mut self, raw: &serde_json::Value) -> anyhow::Result<()> {
        let instrument = raw["market_ticker"]
            .as_str()
            .and_then(|ticker| crate::common::parse::parse_instrument_id(ticker).ok());
        let (trade, notice, malformed) = parse_fill_notice(raw, instrument, wire_order_id(raw))?;
        let version = self
            .registry
            .lock()
            .unwrap()
            .record_ws_notice(trade, notice)?;
        if let Some(version) = version {
            self.consume_fill(trade, version, malformed)?;
        }
        Ok(())
    }

    fn test_order(&mut self, raw: &serde_json::Value, terms: bool) -> anyhow::Result<()> {
        let instrument = raw["ticker"]
            .as_str()
            .and_then(|ticker| crate::common::parse::parse_instrument_id(ticker).ok());
        self.notice_order(instrument, raw, terms)
    }

    fn test_position(&mut self, raw: &serde_json::Value) -> anyhow::Result<()> {
        let id = crate::common::parse::parse_instrument_id(
            raw["market_ticker"]
                .as_str()
                .context("private position notification lacks market identity")?,
        )?;
        self.notice_position(id, raw)
    }
}

#[cfg(test)]
impl RecoveryNotices {
    fn test_record(
        &mut self,
        message: &crate::websocket::messages::KalshiWsMessage,
    ) -> anyhow::Result<()> {
        if let crate::websocket::messages::KalshiWsMessage::MarketPosition(data) = message {
            self.positions
                .insert(crate::common::parse::parse_instrument_id(
                    data.msg["market_ticker"].as_str().unwrap(),
                )?);
        }
        Ok(())
    }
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
        common::parse::parse_instrument_id,
        execution::account::ReservationId,
        http::{
            models::{BookSide, Event, Field, Fill, FixedPoint, Market, OutcomeSide},
            parse::parse_instrument,
        },
        websocket::messages::{KalshiDataMessage, KalshiWsMessage},
    };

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

    #[rstest]
    fn startup_cash_watermark_belongs_to_the_installed_worker() {
        let fixtures: Value =
            serde_json::from_str(include_str!("../../test_data/rest_responses.json")).unwrap();
        let fill: Fill = serde_json::from_value(fixtures["fills"]["fills"][0].clone()).unwrap();
        let fill_time = timestamp(&fill.created_time).unwrap();
        let balance_time = UnixNanos::from(1_000_000_000);
        let mut state = PrivateState::new();
        let old_worker = state.install_worker_generation();
        state.note_worker_spawned();
        state.retire_installed_worker();
        let current_worker = state.install_worker_generation();
        state.note_worker_spawned();
        let (completion, mut observed) = tokio::sync::oneshot::channel();
        let mut cash = StartupCash::new(balance_time);
        cash.completion = Some(completion);
        state.startup_cash = Some(cash);
        super::super::account::fixtures::seed_total(&mut state.ledger, Decimal::ONE, balance_time)
            .unwrap();

        state
            .record_startup_fills(old_worker, std::slice::from_ref(&fill))
            .unwrap();
        assert!(
            state
                .startup_cash
                .as_ref()
                .unwrap()
                .covers(balance_time.as_seconds())
        );
        assert!(matches!(
            observed.try_recv(),
            Err(tokio::sync::oneshot::error::TryRecvError::Empty)
        ));

        state.record_startup_fills(current_worker, &[fill]).unwrap();
        let cash = state.startup_cash.as_ref().unwrap();
        assert!(!cash.covers(balance_time.as_seconds()));
        assert!(cash.covers(fill_time.as_seconds()));
        assert!(observed.try_recv().unwrap().is_err());
    }

    #[rstest]
    fn first_cash_after_rebase_resumes_the_retained_pass() {
        let (emitter, mut output) = emitter();
        let mut state = PrivateState::new();
        let generation = state.install_worker_generation();
        state.note_worker_spawned();
        state.release_worker_generation();
        let epoch = (4, 4);
        let source = UnixNanos::from(1_000_000_000);
        super::super::account::fixtures::seed_total(&mut state.ledger, Decimal::ONE, source)
            .unwrap();
        state.epoch = Some(epoch);
        state.publish_balance(&emitter, false, true).unwrap();
        let ExecutionEvent::Account(previous) = output.try_recv().unwrap() else {
            panic!("expected the original Cash event");
        };
        let original_session = state.session.clone();
        state.note_owner_account(Some(&original_session), &previous);
        assert!(state.owner_account_ready());

        state.rebase();
        assert!(!state.account_observation_required(epoch));
        state.epoch = Some(epoch);
        state.retain_pass(
            epoch,
            source,
            true,
            false,
            Vec::new(),
            HashSet::new(),
            HashMap::new(),
            HashSet::new(),
            Vec::new(),
            state.mutation_revision(),
            generation,
            u64::MAX,
            HashMap::new(),
            HashMap::new(),
            HashMap::new(),
        );
        let ready = AtomicBool::new(false);
        assert_eq!(
            state.finish(Some(epoch), None, &ready).continuation,
            PassContinuation::Waiting
        );

        let next = UnixNanos::from(2_000_000_000);
        let observation = BalanceObservation {
            source: next,
            observed_at: next,
            sampled_at: next,
        };
        let eligible = HashSet::new();
        let amounts = state
            .ledger
            .validate_total(Decimal::ONE, next, &eligible)
            .unwrap();
        let replacement = state.account_observation_required(epoch);
        state
            .send_balance(&emitter, observation, amounts, true, replacement)
            .unwrap();
        state
            .ledger
            .commit_total(Decimal::ONE, observation, &eligible);
        let ExecutionEvent::Account(current) = output.try_recv().unwrap() else {
            panic!("expected the authoritative Cash event");
        };

        let current_session = state.session.clone();
        state.note_owner_account(Some(&current_session), &previous);
        assert_eq!(
            state.finish(Some(epoch), None, &ready).continuation,
            PassContinuation::Waiting
        );
        state.note_owner_account(Some(&current_session), &current);
        assert_eq!(
            state.finish(Some(epoch), None, &ready).continuation,
            PassContinuation::Settled
        );
        assert!(ready.load(std::sync::atomic::Ordering::Acquire));
        assert!(!state.account_observation_required(epoch));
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
        super::super::account::fixtures::seed_total(
            &mut state.ledger,
            Decimal::new(1_000_001, 4),
            UnixNanos::default(),
        )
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
            .install_reservations(HashMap::from([(
                ReservationId::Venue("external".into()),
                Decimal::new(25, 2),
            )]))
            .unwrap();
        super::super::account::fixtures::seed_total(
            &mut state.ledger,
            Decimal::ONE,
            UnixNanos::default(),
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
        // Accepted identities are kept for the client lifetime. They are not a bounded FIFO.
        for i in 0..64 {
            let other = TradeId::new(format!("other-{i}"));
            let mut registry = state.registry.lock().expect("fill registry");
            registry.observe_bound(
                ClientOrderId::from(format!("other-order-{i}")),
                other,
                UnixNanos::from(1),
                true,
                None,
                None,
            );
            registry.record_positive(
                ClientOrderId::from(format!("other-order-{i}")),
                other,
                super::super::fill_registry::ProofSource::Publication,
                UnixNanos::from(1),
                true,
            );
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
        assert!(
            state
                .registry
                .lock()
                .expect("fill registry")
                .is_accepted(ClientOrderId::from("client-a"), fill.trade_id)
        );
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
                    None,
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
                None,
                &emitter,
            )
            .unwrap();
        state
            .settle(
                &instrument,
                value,
                UnixNanos::from(124),
                UnixNanos::from(457),
                None,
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
        assert!(
            !state
                .registry
                .lock()
                .expect("fill registry")
                .evaluate(valid.client_order_id.unwrap(), valid.trade_id, None)
                .order_present()
        );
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
        assert!(
            !state
                .registry
                .lock()
                .expect("fill registry")
                .evaluate(valid.client_order_id.unwrap(), valid.trade_id, None)
                .order_present()
        );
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
        assert!(
            state
                .registry
                .lock()
                .expect("fill registry")
                .evaluate(valid.client_order_id.unwrap(), valid.trade_id, None)
                .order_present()
        );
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
                        }]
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
        {
            let mut registry = state.registry.lock().expect("fill registry");
            registry.observe_bound(id, retained, UnixNanos::from(1), true, None, None);
            registry.record_positive(
                id,
                retained,
                super::super::fill_registry::ProofSource::CacheReceipt,
                UnixNanos::from(1),
                true,
            );
            for i in 0..64 {
                let other = TradeId::new(format!("other-{i}"));
                registry.observe_bound(
                    ClientOrderId::from(format!("other-{i}")),
                    other,
                    UnixNanos::from(1),
                    true,
                    None,
                    None,
                );
                registry.record_positive(
                    ClientOrderId::from(format!("other-{i}")),
                    other,
                    super::super::fill_registry::ProofSource::CacheReceipt,
                    UnixNanos::from(1),
                    true,
                );
            }
            assert!(registry.is_accepted(id, retained));
        }

        state.invalidate();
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
    fn recovered_external_cancel_preserves_cash_until_late_fill_is_covered() {
        let instrument = instrument();
        let mut resting = source(&instrument, OrderSide::Sell);
        resting.yes_price_dollars = FixedPoint(Decimal::new(60, 2));
        resting.no_price_dollars = FixedPoint(Decimal::new(40, 2));
        resting.initial_count_fp = FixedPoint(Decimal::new(30, 2));
        resting.fill_count_fp = FixedPoint(Decimal::ZERO);
        resting.remaining_count_fp = resting.initial_count_fp;
        let client = ClientOrderId::from(resting.client_order_id.as_str());
        let venue = VenueOrderId::from(resting.order_id.as_str());
        let ts_init = UnixNanos::from(543);
        let mut state = PrivateState::new();
        state.positions.insert(instrument.id, Decimal::ZERO);
        super::super::account::fixtures::seed_total(
            &mut state.ledger,
            Decimal::new(10001, 4),
            ts_init,
        )
        .unwrap();
        let (emitter, mut output) = emitter();
        let opening = state
            .plan_order(&resting, &[], &instrument, &emitter, ts_init)
            .unwrap()
            .unwrap();
        state.apply_plans(vec![opening], &emitter).unwrap();
        assert!(state.orders[&client].order.strategy_id().is_external());
        assert_eq!(state.orders[&client].order.venue_order_id(), Some(venue));
        assert_eq!(
            state.ledger.client_reservation(client),
            Some(Decimal::new(12, 2))
        );
        while output.try_recv().is_ok() {}

        let mut canceled = resting.clone();
        canceled.status = VenueStatus::Canceled;
        canceled.remaining_count_fp = FixedPoint(Decimal::ZERO);
        let unchecked = state
            .plan_order(&canceled, &[], &instrument, &emitter, ts_init)
            .unwrap()
            .unwrap();
        assert!(unchecked.result.is_closed());

        let fixtures: Value =
            serde_json::from_str(include_str!("../../test_data/rest_responses.json")).unwrap();
        let mut fill: Fill = serde_json::from_value(fixtures["fills"]["fills"][0].clone()).unwrap();
        fill.ticker.clone_from(&resting.ticker);
        fill.market_ticker.clone_from(&resting.ticker);
        fill.book_side = resting.book_side;
        fill.outcome_side = resting.outcome_side;
        fill.yes_price_dollars = resting.yes_price_dollars;
        fill.no_price_dollars = resting.no_price_dollars;
        fill.count_fp = FixedPoint(Decimal::new(10, 2));
        fill.fee_cost = FixedPoint(Decimal::ZERO);
        let raw = serde_json::json!({
            "market_ticker": fill.ticker,
            "order_id": fill.order_id,
            "trade_id": fill.trade_id,
        });
        let (trade, notice, _) =
            parse_fill_notice(&raw, Some(instrument.id), wire_order_id(&raw)).unwrap();
        state
            .registry
            .lock()
            .unwrap()
            .record_ws_notice(trade, notice)
            .unwrap()
            .unwrap();
        state.apply_plans(vec![unchecked], &emitter).unwrap();

        assert!(
            output.try_recv().is_err(),
            "the stale cancel must stay private"
        );
        assert!(state.orders[&client].order.is_open());
        state.publish_balance(&emitter, false, false).unwrap();
        let ExecutionEvent::Account(account) = output.try_recv().unwrap() else {
            panic!("expected local Cash publication");
        };
        assert_eq!(account.balances[0].free.as_decimal(), Decimal::new(8801, 4));
        assert_eq!(state.ledger.unsettled_amount().unwrap(), Decimal::ZERO);

        canceled.fill_count_fp = fill.count_fp;
        let report =
            reports::fill(&fill, &instrument, emitter.account_id(), &canceled, ts_init).unwrap();
        let plan = state
            .plan_order(&canceled, &[report], &instrument, &emitter, ts_init)
            .unwrap()
            .unwrap();
        let snapshot = super::super::KalshiExecutionSnapshot {
            orders: vec![canceled],
            fills: vec![fill],
            positions: Vec::new(),
            positions_settled: Vec::new(),
            cutoff: serde_json::from_value(fixtures["cutoff"].clone()).unwrap(),
            lookback_start: None,
            ts_init,
        };
        let plans = vec![plan];
        state
            .check_notices(&snapshot, &plans, &RecoveryNotices::default(), u64::MAX)
            .unwrap();
        state.apply_plans(plans, &emitter).unwrap();
        let ExecutionEvent::Report(ExecutionReport::Fill(fill)) = output.try_recv().unwrap() else {
            panic!("expected validated external fill before cancellation");
        };
        assert_eq!(fill.trade_id, trade);
        let ExecutionEvent::Report(ExecutionReport::OrderWithFills(order, _)) =
            output.try_recv().unwrap()
        else {
            panic!("expected external cancellation");
        };
        assert_eq!(order.order_status, OrderStatus::Canceled);
        assert_eq!(state.ledger.client_reservation(client), None);
        assert_eq!(state.ledger.unsettled_amount().unwrap(), Decimal::new(4, 2));
        assert_eq!(
            state.ledger.balance().unwrap().free.as_decimal(),
            Decimal::new(9601, 4)
        );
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
            .plan_from_registry(&source, &[], &instrument, &emitter, collected_at, order)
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
        super::super::account::fixtures::seed_total(
            &mut state.ledger,
            "98.799899".parse().unwrap(),
            UnixNanos::default(),
        )
        .unwrap();
        state.orders.clear();
        state.bindings.0.write().unwrap().clear();
        state.restore(cached);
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

        let openings = state.missing_net_base(&[], &[], &settlements).unwrap();
        assert_eq!(
            state
                .preview(&[], &openings, &[settlement(122)])
                .unwrap_err()
                .to_string(),
            "settlement precedes collected execution evidence"
        );
        assert_eq!(state.positions, openings);
        assert_eq!(state.positions_ts[&instrument.id], UnixNanos::from(123));
        let projected = state.preview(&[], &openings, &settlements).unwrap();
        assert_eq!(projected[&instrument.id], Decimal::ZERO);
        assert!(state.ledger.total_is_unknown());
        assert_eq!(state.positions, openings);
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
            state.test_order(&notice, false).unwrap();
        } else {
            let mut notice = messages["fill_native"]["msg"].clone();
            notice["trade_id"] = serde_json::json!(second.trade_id.as_str());
            notice["fill_id"] = serde_json::json!(second.trade_id.as_str());
            notice["order_id"] = serde_json::json!(lagging.order_id);
            notice["market_ticker"] = serde_json::json!(lagging.ticker);
            state.test_fill(&notice).unwrap();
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
                .map(|fill| fill.report.trade_id)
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
                    None,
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
            .install_reservations(HashMap::from([(
                ReservationId::Client(id),
                Decimal::new(5, 1),
            )]))
            .unwrap();
        super::super::account::fixtures::seed_total(&mut state.ledger, total, UnixNanos::default())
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
        assert_eq!(state.ledger.working_amount().unwrap(), Decimal::ZERO);
        assert_eq!(
            state.ledger.unsettled_amount().unwrap(),
            Decimal::new(4501, 4)
        );
        assert_eq!(balance.locked.as_decimal(), Decimal::new(4501, 4));
        assert_eq!(balance.free.as_decimal(), total - Decimal::new(4501, 4));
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
                .unwrap_err()
                .to_string(),
            "REST recovery does not yet cover notified traded volume"
        );
        state
            .check_notices(&snapshot, &plans, &RecoveryNotices::default(), u64::MAX)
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
            .unwrap();
        state
            .notices_positions
            .get_mut(&instrument.id)
            .unwrap()
            .volume = Decimal::new(225, 2);
        assert_eq!(
            state
                .check_notices(&snapshot, &[], &RecoveryNotices::default(), u64::MAX)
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

        let error = state.test_notice(&notice, false).unwrap_err();

        assert_eq!(
            error.to_string(),
            "private fill notification lacks market identity"
        );
        assert_eq!(
            state
                .registry
                .lock()
                .expect("fill registry")
                .notices()
                .len(),
            1
        );
        assert!(
            state.registry.lock().expect("fill registry").notices()[&TradeId::from("current-fill")]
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
        state.test_notice(&notice, true).unwrap();
        let mut concurrent = RecoveryNotices::default();
        concurrent.test_record(&notice).unwrap();

        let result = state
            .check_notices(&snapshot, &[], &concurrent, u64::MAX)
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
        state.test_notice(&amended, !triggers_recovery).unwrap();

        assert_eq!(
            state
                .check_notices(&snapshot, &[], &RecoveryNotices::default(), u64::MAX)
                .unwrap_err()
                .to_string(),
            "REST order does not yet cover notified order terms",
        );

        state.invalidate();
        let mut retry = RecoveryNotices::default();
        let unrelated = notice(&unrelated);
        state.test_notice(&unrelated, true).unwrap();
        retry.test_record(&unrelated).unwrap();

        assert_eq!(
            state
                .check_notices(&snapshot, &[], &retry, u64::MAX)
                .unwrap_err()
                .to_string(),
            "REST order does not yet cover notified order terms",
        );

        snapshot.orders[0] = amend;
        if let Some(terminal) = terminal {
            let mut another = snapshot.orders[0].clone();
            another.yes_price_dollars = FixedPoint(Decimal::new(70, 2));
            let later = notice(&another);
            state.test_notice(&later, true).unwrap();
            retry.test_record(&later).unwrap();

            assert_eq!(
                state
                    .check_notices(&snapshot, &[], &retry, u64::MAX)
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
                    .unwrap_err()
                    .to_string(),
                "REST order does not yet cover notified update time",
            );

            snapshot.orders[0] = another;
            assert_eq!(
                state
                    .check_notices(&snapshot, &[], &retry, u64::MAX)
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
            .unwrap();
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
        state.test_order(&wire, false).unwrap();
        let notices = RecoveryNotices::default();

        if missing_fill {
            let fill: Fill = serde_json::from_value(fixtures["fills"]["fills"][0].clone()).unwrap();
            state
                .test_fill(&serde_json::json!({
                    "trade_id": fill.fill_id,
                    "market_ticker": fill.ticker,
                }))
                .unwrap();
            assert_eq!(
                state
                    .check_notices(&snapshot, &[], &notices, u64::MAX)
                    .unwrap_err()
                    .to_string(),
                "REST recovery does not yet cover received fill identities",
            );
            snapshot.fills.push(fill);
        } else {
            state
                .check_notices(&snapshot, &[], &notices, u64::MAX)
                .unwrap();
        }

        state.invalidate();

        snapshot.orders[0].yes_price_dollars = FixedPoint(Decimal::new(70, 2));
        assert_eq!(
            state
                .check_notices(&snapshot, &[], &notices, u64::MAX)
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
            .unwrap();
        state.invalidate();

        let newer = std::mem::replace(&mut snapshot.orders[0], order);
        assert_eq!(
            state
                .check_notices(&snapshot, &[], &notices, u64::MAX)
                .unwrap_err()
                .to_string(),
            "REST order does not yet cover notified update time",
        );

        state.test_order(&wire, false).unwrap();
        snapshot.orders[0] = newer;
        assert_eq!(
            state
                .check_notices(&snapshot, &[], &notices, u64::MAX)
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
                .test_order(&serde_json::to_value(&amended).unwrap(), true)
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

        state.test_order(&first, false).unwrap();
        let mut wire = serde_json::to_value(&amended).unwrap();
        if same_millisecond {
            wire["last_updated_ts_ms"] = serde_json::json!(version.as_millis());
        }

        state.test_order(&wire, true).unwrap();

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
            assert!(state.test_order(&earlier, true).is_err());
        }

        assert!(state.test_order(&sparse, true).is_err());
        state
            .test_order(&serde_json::to_value(&latest).unwrap(), true)
            .unwrap();

        // The failed pass can see an exact match from before either amendment
        let covered = state.check_order_notices([&latest], u64::MAX);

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
                .check_order_notices([&intermediate], u64::MAX)
                .unwrap_err()
                .to_string(),
            "REST order does not yet cover notified order terms",
        );

        latest.last_update_time =
            Field::Value(jiff::Timestamp::from_nanosecond(stale_version + 2_000_000).unwrap());
        state.check_order_notices([&latest], u64::MAX).unwrap();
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
            .test_order(&serde_json::to_value(&original).unwrap(), true)
            .unwrap();
        let mut wire = serde_json::to_value(&amended).unwrap();
        if versioned {
            let version = timestamp(&amended.last_update_time).unwrap().as_millis();
            wire["last_updated_ts_ms"] = serde_json::json!(version + 1);
        }

        state.test_order(&wire, true).unwrap();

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
        let rest_coverage = timestamp(&fill.created_time).unwrap();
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
        state.test_notice(&fill_notice, false).unwrap();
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
        state.test_notice(&position_notice, false).unwrap();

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
        concurrent.test_record(&position_notice).unwrap();
        assert_eq!(
            state
                .check_notices(&snapshot, &plans, &concurrent, u64::MAX)
                .unwrap_err()
                .to_string(),
            "REST recovery does not yet cover notified traded volume"
        );
        state
            .check_notices(&snapshot, &plans, &RecoveryNotices::default(), u64::MAX)
            .unwrap();

        let mut future =
            serde_json::from_str::<Value>(include_str!("../../test_data/websocket_messages.json"))
                .unwrap()["fill_future"]
                .clone();
        future["msg"]["market_ticker"] = serde_json::json!(instrument.id.symbol.as_str());
        let future = serde_json::from_value(future).unwrap();
        state.test_notice(&future, false).unwrap();
        state
            .check_notices(&snapshot, &plans, &RecoveryNotices::default(), u64::MAX)
            .unwrap();
        let searchable = state.registry.lock().expect("fill registry").notices()
            [&TradeId::from("current-fill")]
            .ts_event;
        state.record_execution(&plans);
        assert_eq!(
            state.registry.lock().expect("fill registry").notices()[&TradeId::from("current-fill")]
                .ts_event,
            searchable,
            "a later execution time must not raise the searchable notice"
        );

        snapshot.positions[0].position_fp = FixedPoint(Decimal::ZERO);
        assert_eq!(
            state
                .check_notices(&snapshot, &plans, &RecoveryNotices::default(), u64::MAX)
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
        let conflict = state.test_notice(&mismatched, false).unwrap_err();
        assert_eq!(
            conflict.to_string(),
            "private fill notification identities disagree"
        );
        let original = snapshot.fills[0].ticker.clone();
        snapshot.fills[0].ticker = other.symbol.to_string();
        assert_eq!(
            state
                .check_notices(&snapshot, &plans, &RecoveryNotices::default(), u64::MAX)
                .unwrap_err()
                .to_string(),
            "REST recovery does not yet cover received fill identities"
        );

        snapshot.fills[0].ticker = original;
        state.test_notice(&fill_notice, false).unwrap();
        state.notices_positions.clear();
        state.clear_notices(u64::MAX);
        state.test_notice(&fill_notice, false).unwrap();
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
            .unwrap();
        state.clear_notices(u64::MAX);
        state.test_notice(&fill_notice, false).unwrap();
        state.notices_positions.clear();
        // A fresh REST check can contribute coverage for the existing notice.
        state
            .check_notices(&snapshot, &plans, &RecoveryNotices::default(), u64::MAX)
            .unwrap();
        state.clear_notices(u64::MAX);
        assert!(state.has_fill_notice(instrument.id));
        assert_eq!(
            state
                .registry
                .lock()
                .expect("fill registry")
                .coverage_time(instrument.id),
            Some(rest_coverage)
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
                .unwrap_err()
                .to_string(),
            "REST recovery does not yet cover notified traded volume"
        );

        snapshot.positions[0].last_updated_ts = position_updated;
        state
            .check_notices(&snapshot, &plans, &RecoveryNotices::default(), u64::MAX)
            .unwrap();
        state.clear_notices(u64::MAX);
        // The notice stays until the engine accepts the fill. Coverage for the volume check
        // was dropped with the position notice.
        assert!(state.has_fill_notice(instrument.id));
        assert!(
            state
                .registry
                .lock()
                .expect("fill registry")
                .coverage_time(instrument.id)
                .is_none()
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
                .unwrap_err()
                .to_string(),
            "REST recovery does not yet cover notified traded volume"
        );
    }

    #[rstest]
    fn later_order_source_covers_a_position_when_the_plan_is_absent() {
        let instrument = instrument();
        let owned = submitted(&instrument, OrderSide::Buy, "flat");
        let mut state = state(owned, &instrument);
        let mut fill_notice =
            serde_json::from_str::<Value>(include_str!("../../test_data/websocket_messages.json"))
                .unwrap()["fill"]
                .clone();
        fill_notice["msg"]["trade_id"] = serde_json::json!("source-fill");
        fill_notice["msg"]["market_ticker"] = serde_json::json!(instrument.id.symbol.as_str());
        let fill_notice = serde_json::from_value(fill_notice).unwrap();
        state.test_notice(&fill_notice, false).unwrap();
        let trade = TradeId::from("source-fill");
        let version = state.registry.lock().expect("fill registry").notices()[&trade].version;
        let rest = UnixNanos::from(1_792_112_400_000_000_000);
        let source = UnixNanos::from(1_792_134_000_000_000_000);
        {
            let mut registry = state.registry.lock().expect("fill registry");
            registry.note_execution_time(instrument.id, source);
            let searchable = registry.notices()[&trade].ts_event;
            registry.cover_validated(&[(trade, version, rest)], &[]);
            assert_eq!(registry.coverage_time(instrument.id), Some(rest));
            assert_eq!(registry.notices()[&trade].ts_event, searchable);
            registry.notices_mut().remove(&trade);
        }

        let fixtures: Value =
            serde_json::from_str(include_str!("../../test_data/rest_responses.json")).unwrap();
        let mut position: crate::http::models::MarketPosition =
            serde_json::from_value(fixtures["positions"]["market_positions"][0].clone()).unwrap();
        position.ticker = instrument.id.symbol.to_string();
        position.position_fp = FixedPoint(Decimal::ONE);
        position.realized_pnl_dollars = FixedPoint(Decimal::ZERO);
        position.fees_paid_dollars = FixedPoint(Decimal::ZERO);
        position.last_updated_ts = "2026-10-16T04:00:00Z".parse().unwrap();
        let between = timestamp(&Field::Value(position.last_updated_ts)).unwrap();
        assert!(rest < between && between < source);

        state.notices_positions.insert(
            instrument.id,
            PositionNotice {
                volume: Decimal::new(500, 2),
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
        state
            .check_notices(&snapshot, &[], &RecoveryNotices::default(), u64::MAX)
            .expect("the remembered order source covers the position without the plan");
    }

    fn plan_at(order: OrderAny, source_ts: UnixNanos, fresh: Vec<PlannedFill>) -> OrderPlan {
        OrderPlan {
            sources: fresh
                .iter()
                .map(|fill| (fill.report.trade_id, terms_of(&fill.report)))
                .collect(),
            original: order.clone(),
            result: order,
            venue_id: VenueOrderId::from("order-b"),
            before: Vec::new(),
            fresh,
            after: Vec::new(),
            external: None,
            external_before: None,
            source_ts,
            mapped: true,
        }
    }

    /// Piece-4 control. A time recorded before any notice exists must not skip the
    /// volume check. A later time from a contributing order still can.
    /// Design:117.
    #[rstest]
    fn instrument_time_before_any_notice_does_not_skip_the_volume_check() {
        let instrument = instrument();
        let owned = submitted(&instrument, OrderSide::Buy, "flat");
        let mut state = state(owned.clone(), &instrument);
        let discarded = UnixNanos::from(1_792_134_000_000_000_000);
        let contributing = UnixNanos::from(1_792_112_400_000_000_000);
        {
            let mut registry = state.registry.lock().expect("fill registry");
            registry.note_execution_time(instrument.id, discarded);
            assert!(
                registry.position_source_time(instrument.id).is_none(),
                "B's 06:00 maximum has no notice or summary to attach to"
            );
        }
        let venue = source(&instrument, OrderSide::Buy);
        let fill_report = report(&venue, &instrument, AccountId::from("KALSHI-007"));
        state.record_execution(&[plan_at(
            owned.clone(),
            discarded,
            vec![PlannedFill {
                event: None,
                report: fill_report,
                send: false,
                net: false,
                retry: None,
            }],
        )]);
        assert!(
            state
                .registry
                .lock()
                .expect("fill registry")
                .position_source_time(instrument.id)
                .is_none(),
            "record_execution before any notice does not store an instrument maximum"
        );

        let mut fill_notice =
            serde_json::from_str::<Value>(include_str!("../../test_data/websocket_messages.json"))
                .unwrap()["fill"]
                .clone();
        fill_notice["msg"]["trade_id"] = serde_json::json!("source-fill");
        fill_notice["msg"]["market_ticker"] = serde_json::json!(instrument.id.symbol.as_str());
        let fill_notice = serde_json::from_value(fill_notice).unwrap();
        state.test_notice(&fill_notice, false).unwrap();
        let trade = TradeId::from("source-fill");
        state.record_execution(&[plan_at(owned.clone(), discarded, Vec::new())]);
        assert!(
            state
                .registry
                .lock()
                .expect("fill registry")
                .position_source_time(instrument.id)
                .is_none(),
            "a zero-fill cancel is not a contributing order"
        );
        let fill_report = report(&venue, &instrument, AccountId::from("KALSHI-007"));
        state.record_execution(&[plan_at(
            owned,
            contributing,
            vec![PlannedFill {
                event: None,
                report: fill_report,
                send: false,
                net: false,
                retry: None,
            }],
        )]);
        assert_eq!(
            state
                .registry
                .lock()
                .expect("fill registry")
                .position_source_time(instrument.id),
            Some(contributing),
            "first coverage keeps the later contributing order source time"
        );

        let version = state.registry.lock().expect("fill registry").notices()[&trade].version;
        {
            let mut registry = state.registry.lock().expect("fill registry");
            registry.cover_validated(&[(trade, version, contributing)], &[]);
            registry.notices_mut().remove(&trade);
            assert_eq!(registry.coverage_time(instrument.id), Some(contributing));
            assert_eq!(
                registry.position_source_time(instrument.id),
                Some(contributing)
            );
        }

        let fixtures: Value =
            serde_json::from_str(include_str!("../../test_data/rest_responses.json")).unwrap();
        let mut position: crate::http::models::MarketPosition =
            serde_json::from_value(fixtures["positions"]["market_positions"][0].clone()).unwrap();
        position.ticker = instrument.id.symbol.to_string();
        position.position_fp = FixedPoint(Decimal::ONE);
        position.realized_pnl_dollars = FixedPoint(Decimal::ZERO);
        position.fees_paid_dollars = FixedPoint(Decimal::ZERO);
        position.last_updated_ts = "2026-10-16T04:00:00Z".parse().unwrap();
        let between = timestamp(&Field::Value(position.last_updated_ts)).unwrap();
        assert!(contributing < between && between < discarded);
        state.notices_positions.insert(
            instrument.id,
            PositionNotice {
                volume: Decimal::new(500, 2),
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
                .check_notices(&snapshot, &[], &RecoveryNotices::default(), u64::MAX)
                .unwrap_err()
                .to_string(),
            "REST recovery does not yet cover notified traded volume"
        );
    }

    fn notice_trade(state: &mut PrivateState, instrument: &BinaryOption, trade: &str) {
        let mut fill_notice =
            serde_json::from_str::<Value>(include_str!("../../test_data/websocket_messages.json"))
                .unwrap()["fill"]
                .clone();
        fill_notice["msg"]["trade_id"] = serde_json::json!(trade);
        fill_notice["msg"]["market_ticker"] = serde_json::json!(instrument.id.symbol.as_str());
        let fill_notice = serde_json::from_value(fill_notice).unwrap();
        state.test_notice(&fill_notice, false).unwrap();
    }

    fn retain_and_finish(
        state: &mut PrivateState,
        mapped: std::collections::HashSet<ClientOrderId>,
    ) -> PassFinish {
        use std::sync::atomic::AtomicBool;
        let epoch = (4, 4);
        state.epoch = Some(epoch);
        let revision = state.mutation_revision();
        let collecting_generation = state.spawned_generation;
        state.retain_pass(
            epoch,
            UnixNanos::from(1),
            true,
            false,
            Vec::new(),
            mapped,
            HashMap::new(),
            std::collections::HashSet::new(),
            Vec::new(),
            revision,
            collecting_generation,
            u64::MAX,
            HashMap::new(),
            HashMap::new(),
            HashMap::new(),
        );
        let ready = AtomicBool::new(false);
        state.finish(Some(epoch), None, &ready)
    }

    /// Accepted T1 plus uncovered T2, with one provisional replay of T1.
    fn prepared_replay() -> (PrivateState, ClientOrderId, TradeId, TradeId) {
        let instrument = instrument();
        let client = ClientOrderId::from("client-a");
        let venue = VenueOrderId::from("order-a");
        let fee = Money::from_decimal_exact(Decimal::ZERO, Currency::USD()).unwrap();
        let order = closed_limit(
            &instrument,
            "client-a",
            "order-a",
            "3.00",
            Some(("t1", UnixNanos::from(200), fee)),
        );
        let terms = order
            .events()
            .into_iter()
            .find_map(|event| match event {
                OrderEventAny::Filled(fill) => FillTerms::from_event(fill),
                _ => None,
            })
            .unwrap();
        let mut state = state(order, &instrument);
        notice_trade(&mut state, &instrument, "t1");
        notice_trade(&mut state, &instrument, "t2");
        let t1 = TradeId::from("t1");
        let t2 = TradeId::from("t2");
        let version = {
            let mut registry = state.registry.lock().expect("fill registry");
            assert!(
                registry.is_accepted(client, t1),
                "the order's fill seeded the receipt"
            );
            assert!(registry.evaluate(client, t1, Some(terms)).order_present());
            registry.install_net_effect(
                client,
                t1,
                super::super::fill_registry::NetEffect::Committed(terms),
            );
            registry.notices()[&t1].version
        };
        state
            .bindings
            .install(venue, &state.orders[&client].order, None);
        state.validated_fills.push(super::ProvisionalFill {
            trade: t1,
            version,
            rest_ts: UnixNanos::from(200),
            venue_order: Some(venue),
            terms: Some(terms),
        });
        (state, client, t1, t2)
    }

    /// Finding 2a. Retirement needs the mapped post-dispatch source, not the fill row.
    /// Selective retirement of Accepted T1 still leaves uncovered T2 closed.
    #[rstest]
    fn finish_retires_only_a_mapped_current_source_order() {
        use std::collections::HashSet;

        let (mut stale, _client, t1, t2) = prepared_replay();
        stale.bind_staged_coverage(&HashSet::new());
        assert!(
            stale.staged_fills.iter().all(|row| row.client.is_none()),
            "a discarded plan is not a mapped source"
        );
        let stale_finish = retain_and_finish(&mut stale, HashSet::new());
        assert!(matches!(
            stale_finish.outcome,
            RecoveryOutcome::Incomplete(_)
        ));
        let stale_registry = stale.registry.lock().expect("fill registry");
        assert!(
            stale_registry.notices().contains_key(&t1),
            "a stale source must not retire the replay notice"
        );
        assert!(stale_registry.notices().contains_key(&t2));
        drop(stale_registry);

        let (mut moved, client, t1, _t2) = prepared_replay();
        moved.bind_staged_coverage(&HashSet::from([client]));
        // Changing the captured order version must invalidate the staged evidence.
        {
            let evidence = moved.staged_fills[0]
                .post_dispatch
                .as_mut()
                .expect("post-dispatch evidence");
            assert_ne!(evidence.ts_last, UnixNanos::from(99));
            evidence.ts_last = UnixNanos::from(99);
        }
        let moved_finish = retain_and_finish(&mut moved, HashSet::from([client]));
        assert!(matches!(
            moved_finish.outcome,
            RecoveryOutcome::Incomplete(_)
        ));
        assert!(
            moved
                .registry
                .lock()
                .expect("fill registry")
                .notices()
                .contains_key(&t1),
            "a changed post-dispatch order is not authority"
        );

        let (mut state, client, t1, t2) = prepared_replay();
        state.bind_staged_coverage(&HashSet::from([client]));
        assert_eq!(state.staged_fills[0].client, Some(client));
        let current = retain_and_finish(&mut state, HashSet::from([client]));
        assert!(matches!(current.outcome, RecoveryOutcome::Incomplete(_)));
        let registry = state.registry.lock().expect("fill registry");
        assert!(
            registry.notices().get(&t1).is_none(),
            "the mapped current version of Accepted T1 retires"
        );
        assert!(
            registry.notices().contains_key(&t2),
            "uncovered T2 keeps admission closed"
        );
        assert!(registry.is_accepted(client, t1));
    }

    #[rstest]
    fn provisional_matches_do_not_clear_the_market_check() {
        use std::collections::HashSet;

        let instrument = instrument();
        let ticker = instrument.id.symbol.as_str().to_string();
        let mut state = PrivateState::new();
        notice_trade(&mut state, &instrument, "covered-fill");
        let other = parse_instrument_id("OTHER-MARKET").unwrap();
        state.notices_positions.insert(
            other,
            PositionNotice {
                volume: Decimal::ONE,
                economics: Some(PositionEconomics {
                    position_fp: FixedPoint(Decimal::ONE),
                    realized_pnl_dollars: FixedPoint(Decimal::ZERO),
                    fees_paid_dollars: FixedPoint(Decimal::ZERO),
                }),
                sequence: 1,
            },
        );
        let fixtures: Value =
            serde_json::from_str(include_str!("../../test_data/rest_responses.json")).unwrap();
        let mut fill: Fill = serde_json::from_value(fixtures["fills"]["fills"][0].clone()).unwrap();
        fill.fill_id = "covered-fill".into();
        fill.trade_id = "covered-fill".into();
        fill.order_id = "order-a".into();
        fill.ticker = ticker.clone();
        let snapshot = super::super::KalshiExecutionSnapshot {
            orders: Vec::new(),
            fills: vec![fill.clone()],
            positions: Vec::new(),
            positions_settled: Vec::new(),
            cutoff: serde_json::from_value(fixtures["cutoff"].clone()).unwrap(),
            lookback_start: Some(state.start),
            ts_init: UnixNanos::from(543),
        };
        let failed = state
            .check_notices(&snapshot, &[], &RecoveryNotices::default(), u64::MAX)
            .unwrap_err()
            .to_string();
        assert!(
            failed.contains("notified position"),
            "the position check on Y fails after X matched: {failed}"
        );
        assert!(
            !state.validated_fills.is_empty(),
            "the failed pass still holds provisional candidates"
        );
        assert!(state.staged_fills.is_empty());
        assert!(
            state.has_market_notice(instrument.id),
            "provisional candidates do not excuse X"
        );

        state.notices_positions.clear();
        state
            .check_notices(&snapshot, &[], &RecoveryNotices::default(), u64::MAX)
            .unwrap();
        assert!(
            state.has_market_notice(instrument.id),
            "a successful check is provisional until this pass stages"
        );
        state.bind_staged_coverage(&HashSet::new());
        assert!(
            !state.has_market_notice(instrument.id),
            "the staged exact version excuses the uncovered notice"
        );

        notice_trade(&mut state, &instrument, "late-fill");
        let cutoff = state.notices_sequence.saturating_sub(1);
        let max_failed = state
            .check_notices(&snapshot, &[], &RecoveryNotices::default(), u64::MAX)
            .unwrap_err();
        assert!(state.staged_fills.is_empty());
        assert!(state.has_market_notice(instrument.id));
        state
            .check_notices(&snapshot, &[], &RecoveryNotices::default(), cutoff)
            .expect("the cutoff retry covers the earlier fill");
        assert!(
            state.staged_fills.is_empty(),
            "the cutoff retry does not stage until bind"
        );
        assert!(state.has_market_notice(instrument.id));
        state.bind_staged_coverage(&HashSet::new());
        assert!(
            state
                .staged_fills
                .iter()
                .any(|row| row.trade == TradeId::from("covered-fill"))
        );
        assert!(
            state
                .staged_fills
                .iter()
                .all(|row| row.trade != TradeId::from("late-fill"))
        );
        assert!(
            state.has_market_notice(instrument.id),
            "the notice above the cutoff stays blocking: {max_failed}"
        );
        let _ = ticker;
    }

    #[rstest]
    fn retire_installed_worker_drops_only_a_spawned_generation() {
        let mut state = PrivateState::new();
        assert!(!state.worker_installed());
        state.retire_installed_worker();
        assert_eq!(state.worker_generation, 0);
        state.install_worker_generation();
        let bumped = state.worker_generation;
        assert!(!state.worker_installed());
        state.retire_installed_worker();
        assert_eq!(state.worker_generation, bumped);
        state.note_worker_spawned();
        assert!(state.worker_installed());
        state.retire_installed_worker();
        assert!(!state.worker_installed());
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
        let _registration = Registration::new(sender.clone(), &state.barrier, &state.registry);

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
        state.test_notice(&notice, false).unwrap();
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
                .unwrap_err()
                .to_string(),
            "REST recovery does not yet cover notified traded volume"
        );
        state
            .check_notices(&snapshot, &plans, &RecoveryNotices::default(), u64::MAX)
            .unwrap();
        state.apply_plans(plans, &emitter).unwrap();
        state
            .check_notices(&snapshot, &[], &RecoveryNotices::default(), u64::MAX)
            .unwrap();
        state.clear_notices(u64::MAX);
        assert_eq!(state.positions[&instrument.id], Decimal::ZERO);
        assert!(
            state
                .orders
                .values()
                .all(|context| context.order.is_closed())
        );
        let ts_event = UnixNanos::from(u64::MAX - 1000);
        state
            .settle(
                &instrument,
                Decimal::ONE,
                ts_event,
                ts_event,
                None,
                &emitter,
            )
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

        state.observe_cached(&cache, emitter.account_id());
        assert!(!publish_close(&sender, close).unwrap());

        while let Ok(ExecutionEvent::Order(event)) = output.try_recv() {
            cache.update_order(&event).unwrap();
            state.observe_cached(&cache, emitter.account_id());

            if event.client_order_id().as_str() == "buy" {
                assert!(!publish_close(&sender, close).unwrap());
            }
        }

        state.observe_cached(&cache, emitter.account_id());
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
            .settle(
                &instrument,
                Decimal::ONE,
                timestamp,
                timestamp,
                None,
                &emitter,
            )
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
        assert!(
            !state
                .registry
                .lock()
                .unwrap()
                .is_order_included(ClientOrderId::from("client-a"), fill.trade_id)
        );
        assert!(
            state
                .registry
                .lock()
                .unwrap()
                .is_order_included(ClientOrderId::from("client-a"), prior_trade)
        );
        assert_eq!(state.positions[&instrument.id], Decimal::ZERO);
        assert!(
            state
                .admit_reports(&cache, &[], &[fill], &HashMap::new(), None)
                .is_err()
        );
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
            .opening(instrument.id, Decimal::ONE, Decimal::ZERO)
            .unwrap_err();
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
            .opening(instrument.id, Decimal::TWO, Decimal::ZERO)
            .unwrap_err();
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
                .check_settlements(&[], &[settlement])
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
            .admit_reports(
                &cache,
                &[],
                std::slice::from_ref(&fill),
                &HashMap::new(),
                None,
            )
            .unwrap();
        assert_ne!(state.session, session);
        assert_eq!(state.epoch, None);
        assert!(state.reports_admitted);
        assert!(
            !state
                .registry
                .lock()
                .unwrap()
                .is_order_included(ClientOrderId::from("client-a"), fill.trade_id)
        );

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
                    &HashMap::new(),
                    omitted.then_some(ReportOmissions {
                        orders: &omissions,
                        through: Ok(Some(fill.ts_event)),
                        recheck: &mut |_, _| Ok(()),
                    }),
                )
                .unwrap_err()
                .to_string(),
            "unapplied fill report after settlement"
        );
        assert!(
            !state
                .registry
                .lock()
                .unwrap()
                .is_order_included(ClientOrderId::from("client-a"), fill.trade_id)
        );
        assert!(state.barrier.lock().unwrap().is_blocked());
    }

    #[rstest]
    fn terminal_ownership_survives_more_than_ten_thousand_unobserved_completions() {
        let instrument = instrument();
        let mut state = PrivateState::new();
        state.positions.insert(instrument.id, Decimal::ZERO);
        super::super::account::fixtures::seed_total(
            &mut state.ledger,
            Decimal::from(100_000),
            UnixNanos::default(),
        )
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
        state.observe_cached(&cache, emitter.account_id());
        state.advance_recovery(next);
        assert_eq!(state.start, original.ts_init());

        while let Ok(event) = output.try_recv() {
            let ExecutionEvent::Order(event) = event else {
                panic!("expected order event");
            };

            cache.update_order(&event).unwrap();
        }

        state.observe_cached(&cache, emitter.account_id());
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
        state.test_order(&notice, false).unwrap();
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
            .unwrap();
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
        state.test_fill(&covered).unwrap();

        let cutoff = state.begin_recovery();
        let mut notice = messages[late].get("msg").unwrap_or(&messages[late]).clone();
        notice["market_ticker"] = ticker.into();
        notice["ticker"] = ticker.into();
        notice["trade_id"] = "late-fill".into();
        notice["fill_id"] = "late-fill".into();
        notice["ts_ms"] = 2_000.into();
        notice["created_ts_ms"] = 2_000.into();
        match late {
            "fill_native" => state.test_fill(&notice).unwrap(),
            "order_updated_payload" => state.test_order(&notice, false).unwrap(),
            _ => state.test_position(&notice).unwrap(),
        }

        let fixtures: Value =
            serde_json::from_str(include_str!("../../test_data/rest_responses.json")).unwrap();
        let mut fill: Fill = serde_json::from_value(fixtures["fills"]["fills"][0].clone()).unwrap();
        fill.fill_id = "covered-fill".into();
        fill.trade_id = "covered-fill".into();
        fill.ticker = ticker.into();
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
            .unwrap_err()
            .to_string();
        let covered = state.check_notices(&snapshot, &[], &concurrent, cutoff);
        state.clear_notices(cutoff);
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
            state
                .registry
                .lock()
                .expect("fill registry")
                .notices()
                .contains_key(&TradeId::from("covered-fill")),
            "an unaccepted notice stays after REST coverage"
        );
        assert_eq!(
            state
                .registry
                .lock()
                .expect("fill registry")
                .coverage_time(instrument.id),
            Some(covered_at)
        );
        assert!(state.has_market_notice(instrument.id));
        assert!(!state.has_market_notice(parse_instrument_id("OTHER-MARKET").unwrap()));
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
        state.test_order(&notice, false).unwrap();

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

        let result = state.check_notices(&snapshot, &[], &RecoveryNotices::default(), u64::MAX);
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
            .install_reservations(HashMap::from([(reservation, Decimal::new(1, 1))]))
            .unwrap();
        super::super::account::fixtures::seed_total(
            &mut state.ledger,
            Decimal::ONE,
            UnixNanos::default(),
        )
        .unwrap();
        let mut notice =
            serde_json::from_str::<Value>(include_str!("../../test_data/websocket_messages.json"))
                .unwrap()["order_created_payload"]
                .clone();
        notice["order_id"] = serde_json::json!(id.as_str());
        let ticker = "KXBTC15M-TEST";
        notice["ticker"] = ticker.into();
        state.test_order(&notice, false).unwrap();
        assert_eq!(
            state.start,
            UnixNanos::from(if external {
                20_000_000_000
            } else {
                1_000_000_000
            })
        );
        let instrument = crate::common::parse::parse_instrument_id(ticker).unwrap();
        let external = external.then_some((id, Some(instrument)));
        assert_eq!(
            state.external_order_requirements(),
            external.into_iter().collect()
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
                &HashMap::new(),
                None,
            )
            .unwrap();

        assert_eq!(state.start, accepted.min(fill.ts_event));
        assert!(
            !state
                .registry
                .lock()
                .unwrap()
                .is_order_included(original.client_order_id(), fill.trade_id)
        );
        assert_eq!(state.positions[&instrument.id], Decimal::ZERO);
        state.advance_recovery(next);
        assert_eq!(state.start, accepted.min(fill.ts_event));
        state.observe_cached(&cache, emitter.account_id());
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

        state.observe_cached(&cache, emitter.account_id());
        state.advance_recovery(next);
        assert_eq!(state.start, next);
        assert_eq!(state.positions[&instrument.id], Decimal::new(75, 2));
        assert!(
            state
                .registry
                .lock()
                .unwrap()
                .is_order_included(original.client_order_id(), fill.trade_id)
        );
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
        state.test_notice(&notice, false).unwrap();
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

        let result = state.check_notices(&snapshot, &[], &RecoveryNotices::default(), u64::MAX);
        if evidence == "covered" {
            result.unwrap();
        } else {
            assert!(
                result.is_err(),
                "stale {evidence} evidence covered a position notification"
            );
        }

        state.clear_notices(u64::MAX);
        state
            .check_notices(&snapshot, &[], &RecoveryNotices::default(), u64::MAX)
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
        state.observe_cached(&cache, emitter.account_id());
        let (sender, mut closes) = tokio::sync::mpsc::unbounded_channel();
        let sender: EventSender<_> = sender.into();
        let _registration = Registration::new(sender.clone(), &state.barrier, &state.registry);
        let next = UnixNanos::from(u64::MAX - 1000);
        state.advance_recovery(next);
        assert_eq!(state.start, next);

        let mut notice =
            serde_json::from_str::<Value>(include_str!("../../test_data/websocket_messages.json"))
                .unwrap()["position_economics"]
                .clone();
        notice["msg"]["market_ticker"] = serde_json::json!(instrument.id.symbol.as_str());
        let notice = serde_json::from_value(notice).unwrap();
        state.test_notice(&notice, false).unwrap();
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
        state.observe_cached(&cache, emitter.account_id());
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
                .test_notice(&serde_json::from_value(message.clone()).unwrap(), false)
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
                .unwrap_err()
                .to_string(),
            "private position notification remains malformed"
        );
        assert_eq!(state.recovery_targets(), vec![instrument.id]);
        message["msg"]["fees_paid_dollars"] =
            serde_json::to_value(position.fees_paid_dollars).unwrap();
        state
            .test_notice(&serde_json::from_value(message.clone()).unwrap(), false)
            .unwrap();
        state
            .check_notices(&snapshot, &[], &RecoveryNotices::default(), u64::MAX)
            .unwrap();
        message["msg"]["position_fp"] = "-0.37".into();
        state
            .test_notice(&serde_json::from_value(message).unwrap(), false)
            .unwrap();
        assert_eq!(
            state
                .check_notices(&snapshot, &[], &RecoveryNotices::default(), u64::MAX)
                .unwrap_err()
                .to_string(),
            "REST position does not yet cover notified economics"
        );
        snapshot.positions[0].position_fp = FixedPoint(Decimal::new(-37, 2));
        state
            .check_notices(&snapshot, &[], &RecoveryNotices::default(), u64::MAX)
            .unwrap();
        state.clear_notices(u64::MAX);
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

        let result = state.test_notice(&serde_json::from_value(message.clone()).unwrap(), false);
        assert_eq!(result.is_err(), malformed);
        state.invalidate();
        message["msg"]["volume_fp"] = "1.50".into();
        message["msg"]["fees_paid_dollars"] = "0.000000".into();
        state
            .test_notice(&serde_json::from_value(message).unwrap(), false)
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
        super::super::account::fixtures::seed_total(
            &mut state.ledger,
            Decimal::from(10),
            UnixNanos::default(),
        )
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
        super::super::account::fixtures::seed_total(
            &mut state.ledger,
            Decimal::from(10),
            UnixNanos::default(),
        )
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
            account
                .info
                .as_ref()
                .and_then(|info| info.get("kalshi_session"))
                .cloned(),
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
        super::super::account::fixtures::seed_total(
            &mut state.ledger,
            Decimal::from(10),
            UnixNanos::default(),
        )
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

        private
            .resolve_mutation(
                &Command::Cancel(old),
                &current,
                "Old failure",
                false,
                &emitter,
            )
            .unwrap();
        assert!(output.try_recv().is_err());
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

    fn closed_limit(
        instrument: &BinaryOption,
        client_id: &str,
        venue: &str,
        quantity: &str,
        filled: Option<(&str, UnixNanos, Money)>,
    ) -> OrderAny {
        let mut order = OrderTestBuilder::new(OrderType::Limit)
            .instrument_id(instrument.id)
            .client_order_id(ClientOrderId::from(client_id))
            .side(OrderSide::Buy)
            .quantity(Quantity::from(quantity))
            .price(Price::from("0.600000"))
            .time_in_force(TimeInForce::Gtc)
            .build();
        let account = AccountId::from("KALSHI-007");
        let venue_id = VenueOrderId::from(venue);
        order
            .apply(OrderEventAny::Submitted(OrderSubmitted::new(
                order.trader_id(),
                order.strategy_id(),
                instrument.id,
                order.client_order_id(),
                account,
                UUID4::new(),
                UnixNanos::from(1),
                UnixNanos::from(2),
            )))
            .unwrap();
        order
            .apply(OrderEventAny::Accepted(OrderAccepted::new(
                order.trader_id(),
                order.strategy_id(),
                instrument.id,
                order.client_order_id(),
                venue_id,
                account,
                UUID4::new(),
                UnixNanos::from(3),
                UnixNanos::from(4),
                false,
            )))
            .unwrap();
        if let Some((trade, ts_event, commission)) = filled {
            order
                .apply(OrderEventAny::Filled(OrderFilled::new(
                    order.trader_id(),
                    order.strategy_id(),
                    instrument.id,
                    order.client_order_id(),
                    venue_id,
                    account,
                    TradeId::from(trade),
                    OrderSide::Buy,
                    OrderType::Limit,
                    Quantity::from("2.00"),
                    Price::from("0.600000"),
                    Currency::USD(),
                    LiquiditySide::Taker,
                    UUID4::new(),
                    ts_event,
                    UnixNanos::from(ts_event.as_u64() + 1),
                    false,
                    None,
                    Some(commission),
                    None,
                )))
                .unwrap();
        }
        order
            .apply(OrderEventAny::Canceled(OrderCanceled::new(
                order.trader_id(),
                order.strategy_id(),
                instrument.id,
                order.client_order_id(),
                UUID4::new(),
                UnixNanos::from(5_000),
                UnixNanos::from(5_001),
                false,
                Some(venue_id),
                Some(account),
                None,
            )))
            .unwrap();
        order
    }

    fn terminal_row(instrument: &BinaryOption, order: &OrderAny, filled: Decimal) -> VenueOrder {
        let mut row = source(instrument, order.order_side());
        row.order_id = order.venue_order_id().unwrap().to_string();
        row.client_order_id = order.client_order_id().to_string();
        row.status = VenueStatus::Canceled;
        row.yes_price_dollars = FixedPoint(order.price().unwrap().as_decimal());
        row.no_price_dollars = FixedPoint(Decimal::ONE - order.price().unwrap().as_decimal());
        row.fill_count_fp = FixedPoint(filled);
        row.remaining_count_fp = FixedPoint(Decimal::ZERO);
        row.initial_count_fp = FixedPoint(order.quantity().as_decimal());
        row.expiration_time = Field::Null;
        row
    }

    fn collection_fill(
        row: &VenueOrder,
        trade: &str,
        count: Decimal,
        fee: Decimal,
        ts: UnixNanos,
    ) -> Fill {
        let fixtures: Value =
            serde_json::from_str(include_str!("../../test_data/rest_responses.json")).unwrap();
        let mut fill: Fill = serde_json::from_value(fixtures["fills"]["fills"][0].clone()).unwrap();
        fill.order_id = row.order_id.clone();
        fill.ticker = row.ticker.clone();
        fill.market_ticker = row.ticker.clone();
        fill.book_side = row.book_side;
        fill.outcome_side = row.outcome_side;
        fill.yes_price_dollars = row.yes_price_dollars;
        fill.no_price_dollars = row.no_price_dollars;
        fill.count_fp = FixedPoint(count);
        fill.fee_cost = FixedPoint(fee);
        fill.fill_id = trade.to_string();
        fill.trade_id = trade.to_string();
        fill.created_time =
            Field::Value(jiff::Timestamp::from_nanosecond(i128::from(ts.as_u64())).unwrap());
        fill
    }

    /// An exact replay with an omitted opening is not guard evidence.
    ///
    /// The two-child 429 guard stays until a collection maps every outstanding
    /// child and the fill's explicit net matches the installed net. Mapping only
    /// the filled child, or omitting the opening, does not drop the sibling.
    #[test]
    fn faultgate2_omitted_opening_keeps_the_two_child_guard() {
        use std::sync::atomic::{AtomicBool, Ordering};

        use super::super::fill_registry::{NetEffect, ProofSource};

        let instrument = instrument();
        let child_a = ClientOrderId::from("chunk-a");
        let child_b = ClientOrderId::from("chunk-b");
        let trade = TradeId::from("child-t");
        let ts_event = UnixNanos::from(1_000_000_000);
        let fee = Money::from_decimal_exact(Decimal::new(1, 4), Currency::USD()).unwrap();
        let order_a = closed_limit(
            &instrument,
            "chunk-a",
            "venue-a",
            "3.00",
            Some(("child-t", ts_event, fee)),
        );
        let order_b = closed_limit(&instrument, "chunk-b", "venue-b", "1.00", None);
        let terms = FillTerms {
            side: order_a.order_side(),
            quantity: Quantity::from("2.00"),
            price: order_a.price().unwrap(),
            commission: fee,
            venue_order_id: order_a.venue_order_id().unwrap(),
            instrument_id: instrument.id,
            ts_event,
        };
        let mut state = PrivateState::new();
        state.orders.insert(
            child_a,
            PrivateOrder {
                order: order_a.clone(),
                source_ts: order_a.ts_last(),
            },
        );
        state.orders.insert(
            child_b,
            PrivateOrder {
                order: order_b.clone(),
                source_ts: order_b.ts_last(),
            },
        );
        state.positions.insert(instrument.id, Decimal::ZERO);
        {
            let mut registry = state.registry.lock().expect("fill registry");
            let mut later = terms;
            later.ts_event = UnixNanos::from(ts_event.as_u64() + 1);
            registry.observe_bound(
                child_a,
                trade,
                terms.ts_event,
                true,
                Some(terms.venue_order_id),
                Some(terms.instrument_id),
            );
            registry.observe_candidate(child_a, trade, terms);
            registry.record_positive(
                child_a,
                trade,
                ProofSource::Publication,
                terms.ts_event,
                true,
            );
            registry.install_order_effect(child_a, trade, terms);
            registry.install_net_effect(child_a, trade, NetEffect::Committed(terms));
            registry.observe_candidate(child_a, trade, later);
            registry.observe_candidate(child_a, trade, terms);
            assert!(registry.verification_is_due(child_a, trade));
            assert!(!registry.credits_installed(child_a, trade));
        }
        let command = UUID4::new();
        state.insert_batch_guard(command, 0, vec![child_a, child_b]);
        let row_a = terminal_row(&instrument, &order_a, Decimal::from(2));
        let row_b = terminal_row(&instrument, &order_b, Decimal::ZERO);
        let fills = vec![collection_fill(
            &row_a,
            "child-t",
            Decimal::from(2),
            Decimal::new(1, 4),
            ts_event,
        )];
        let orders = vec![row_a, row_b];
        let holds = HashMap::new();
        let ready = AtomicBool::new(false);
        let epoch = (4, 4);
        state.epoch = Some(epoch);

        let finish_with = |state: &mut PrivateState,
                           mapped: HashSet<ClientOrderId>,
                           openings: HashMap<InstrumentId, Decimal>,
                           source: FillTerms|
         -> PassFinish {
            {
                let mut registry = state.registry.lock().expect("fill registry");
                registry.observe_candidate(child_a, trade, terms);
            }
            state.retain_pass(
                epoch,
                UnixNanos::from(1),
                true,
                false,
                state.capture_guards(),
                mapped,
                HashMap::from([((child_a, trade), source)]),
                HashSet::new(),
                state.order_evidence_snapshot(),
                state.mutation_revision(),
                state.spawned_generation,
                u64::MAX,
                openings,
                HashMap::new(),
                HashMap::new(),
            );
            let evidence = GuardEvidence {
                orders: &orders,
                fills: &fills,
                holds: &holds,
                objection_cutoff: u64::MAX,
            };
            state.finish(Some(epoch), Some(&evidence), &ready)
        };

        let mut both = HashSet::new();
        both.insert(child_a);
        both.insert(child_b);
        let omitted = finish_with(&mut state, both.clone(), HashMap::new(), terms);
        assert!(matches!(omitted.continuation, PassContinuation::NeedsVenue));
        assert!(!ready.load(Ordering::Acquire));
        assert_eq!(
            state.batches_blocking_admission[0].outstanding,
            vec![child_a, child_b],
            "an omitted opening does not release either child"
        );
        assert!(
            state
                .registry
                .lock()
                .unwrap()
                .verification_is_due(child_a, trade)
        );

        let mut only_a = HashSet::new();
        only_a.insert(child_a);
        let mut explicit = HashMap::new();
        explicit.insert(instrument.id, Decimal::ZERO);
        let partial = finish_with(&mut state, only_a, explicit.clone(), terms);
        assert!(matches!(partial.continuation, PassContinuation::NeedsVenue));
        assert!(!matches!(partial.continuation, PassContinuation::Settled));
        assert_eq!(
            state.batches_blocking_admission[0].outstanding,
            vec![child_a, child_b],
            "the omitted sibling stays on the guard"
        );
        assert!(!ready.load(Ordering::Acquire));

        state.observed_account = Some(AccountMark {
            event_id: UUID4::new(),
            ts_event: UnixNanos::from(1),
            session: state.session.clone(),
        });
        let mut contrary_source = terms;
        contrary_source.ts_event = UnixNanos::from(terms.ts_event.as_u64() + 1);
        let changed = finish_with(&mut state, both.clone(), explicit.clone(), contrary_source);
        assert_eq!(changed.continuation, PassContinuation::NeedsVenue);
        assert_eq!(
            state.batches_blocking_admission[0].outstanding,
            vec![child_a, child_b]
        );
        assert!(!ready.load(Ordering::Acquire));

        let covered = finish_with(&mut state, both, explicit, terms);
        assert!(
            matches!(covered.outcome, RecoveryOutcome::Complete),
            "both children and an explicit zero can settle: {covered:?}"
        );
        assert!(matches!(covered.continuation, PassContinuation::Settled));
        assert!(state.batches_blocking_admission.is_empty());
        assert!(ready.load(Ordering::Acquire));
        assert!(
            state
                .registry
                .lock()
                .unwrap()
                .credits_installed(child_a, trade)
        );
    }
}
