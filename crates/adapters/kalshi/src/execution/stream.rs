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
    collections::{HashMap, HashSet},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use anyhow::Context;
use futures_util::{
    future::BoxFuture,
    stream::{FuturesOrdered, StreamExt},
};
use nautilus_common::{
    live::{dst::time, sender::EventSender},
    messages::DataEvent,
};
use nautilus_core::{UUID4, UnixNanos, time::get_atomic_clock_realtime};
use nautilus_live::ExecutionEventEmitter;
use nautilus_model::{
    identifiers::{AccountId, ClientOrderId, InstrumentId, TradeId, VenueOrderId},
    instruments::{BinaryOption, InstrumentAny},
    orders::Order,
    reports::PositionStatusReport,
};
use rust_decimal::Decimal;
use tokio_util::sync::CancellationToken;

use super::{
    InstrumentDefinitions, KalshiExecutionSnapshot,
    account::ReservationId,
    collect_recovery_snapshot,
    context::{
        CapturedGuard, GuardEvidence, MissingFillDetail, OrderPlan, PrivateState,
        RecoveryContextError, RecoveryNotices, RecoveryOutcome, Settlement, TransportSample,
        VenueBindings, parse_fill_notice, wire_order_id,
    },
    fill_registry::FillRegistry,
    load_definition, reports,
    snapshot::{MissingParent, OrderFillIndices, collect_settlement, load_market_definition},
    timestamp,
};
use crate::{
    common::{enums::MarketStatus, parse::parse_instrument_id},
    config::KalshiExecutionClientConfig,
    http::{
        client::KalshiHttpClient,
        models::{Field, Market, OrderStatus as VenueStatus},
        query::AccountQuery,
    },
    websocket::{
        client::{ExecutionEvent, KalshiWebSocketClient},
        messages::KalshiWsMessage,
    },
};

const MAX_POSITION_READS: usize = 16;

enum PrivateInput {
    Ready(u64),
    Error(u64, String),
    Closed,
    Notice(ReceivedNotice),
    ScopeOverflow(PositionScopeOverflow),
}

#[derive(Debug, thiserror::Error)]
#[error("unverified Kalshi position scope overflow for {0} (limit {MAX_POSITION_READS})")]
struct PositionScopeOverflow(InstrumentId);

struct ReceivedNotice {
    notice: ExecutionNotice,
    verified_at: Option<Arc<PositionVerificationBasis>>,
}

struct PositionVerificationBasis {
    epoch: Option<(u64, u64)>,
    session: Mutex<String>,
}

struct PrivateInbox<'a> {
    receiver: &'a mut tokio::sync::mpsc::UnboundedReceiver<ExecutionEvent>,
    positions: FuturesOrdered<BoxFuture<'static, ReceivedNotice>>,
    position_basis: Option<Arc<PositionVerificationBasis>>,
    // Discarded overflow evidence may have no ticker in scoped recovery
    full_recovery_required: bool,
}

impl<'a> PrivateInbox<'a> {
    fn new(receiver: &'a mut tokio::sync::mpsc::UnboundedReceiver<ExecutionEvent>) -> Self {
        Self {
            receiver,
            positions: FuturesOrdered::new(),
            position_basis: None,
            full_recovery_required: false,
        }
    }

    fn is_empty(&self) -> bool {
        self.receiver.is_empty() && self.positions.is_empty()
    }

    async fn recv(&mut self, stream: &PrivateStream) -> PrivateInput {
        loop {
            tokio::select! {
                biased;
                // The bounded queue can only yield a finite run of completions ahead of reception
                Some(notice) = self.positions.next(), if !self.positions.is_empty() => {
                    if self.positions.is_empty() {
                        self.position_basis = None;
                    }
                    return PrivateInput::Notice(notice);
                }
                event = self.receiver.recv() => {
                    match event {
                        Some(ExecutionEvent::Notice(ExecutionNotice::VerifyPosition(id, value))) => {
                            if self.positions.len() == MAX_POSITION_READS {
                                self.full_recovery_required = true;
                                stream.invalidate();
                                let overflow = PositionScopeOverflow(id);
                                log::warn!("{overflow}");
                                return PrivateInput::ScopeOverflow(overflow);
                            }
                            self.positions.push_back(stream.verify_position(id, value, &mut self.position_basis));
                        }
                        Some(ExecutionEvent::Notice(notice)) => {
                            return PrivateInput::Notice(ReceivedNotice { notice, verified_at: None });
                        }
                        transport => {
                            self.positions.clear();
                            self.position_basis = None;
                            return match transport {
                                Some(ExecutionEvent::Ready { generation }) => PrivateInput::Ready(generation),
                                Some(ExecutionEvent::Error { generation, message }) => PrivateInput::Error(generation, message),
                                None => PrivateInput::Closed,
                                Some(ExecutionEvent::Notice(_)) => unreachable!("notices are handled separately"),
                            };
                        }
                    }
                }
            }
        }
    }
}

#[derive(Debug, thiserror::Error)]
#[error("{stage} also failed: {error:#}")]
struct RecoveryDiagnostic {
    stage: &'static str,
    error: anyhow::Error,
}

fn retain_diagnostic<T>(
    result: anyhow::Result<T>,
    additional: anyhow::Result<()>,
    stage: &'static str,
) -> anyhow::Result<T> {
    match (result, additional) {
        (Err(primary), Err(error)) => Err(primary.context(RecoveryDiagnostic { stage, error })),
        (result, additional) => result.and_then(|value| additional.map(|()| value)),
    }
}

fn record_notice_failure(failure: &mut anyhow::Result<()>, result: anyhow::Result<bool>) {
    if let Err(e) = result {
        if failure.is_ok() {
            *failure = Err(e);
        } else {
            log::warn!("Additional Kalshi private notice failure: {e:#}");
        }
    }
}

pub(super) enum PrivateStreamCommand {
    /// A venue change or an explicit refresh. Recollect.
    Refresh,
    /// An owner-thread fill outcome. Recheck locally.
    Application,
    /// The owner observed Cash or released bootstrap. Recheck local completion.
    AccountObserved,
}

impl PrivateStreamCommand {
    async fn next_refresh(
        requests: &mut tokio::sync::mpsc::UnboundedReceiver<Self>,
    ) -> Option<bool> {
        let mut refresh = matches!(requests.recv().await?, Self::Refresh);
        for _ in 0..requests.len() {
            refresh |= matches!(requests.try_recv(), Ok(Self::Refresh));
        }
        Some(refresh)
    }
}

/// The private command channel closed. The worker stops instead of recovering.
#[derive(Debug)]
struct CommandChannelClosed;

impl std::fmt::Display for CommandChannelClosed {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("private command channel closed")
    }
}

impl std::error::Error for CommandChannelClosed {}

#[derive(Debug, thiserror::Error)]
#[error("private connection changed during preparation")]
struct PreparationTransportChanged;

pub(super) struct PrivateStream {
    pub(super) config: KalshiExecutionClientConfig,
    pub(super) http: KalshiHttpClient,
    pub(super) emitter: ExecutionEventEmitter,
    pub(super) data_sender: Option<EventSender<DataEvent>>,
    pub(super) state: Arc<Mutex<PrivateState>>,
    pub(super) definitions: Arc<InstrumentDefinitions>,
    pub(super) instrument_ids: Arc<[InstrumentId]>,
    pub(super) instruments: HashSet<InstrumentId>,
    pub(super) ready: Arc<AtomicBool>,
    pub(super) ws_client: KalshiWebSocketClient,
}

/// One pass after preparation and before the stale-plan filter. Design:144, root 3.
struct PreparedRecovery {
    epoch: (u64, u64),
    snapshot: KalshiExecutionSnapshot,
    started_at: UnixNanos,
    notices_cutoff: u64,
    notices: RecoveryNotices,
    settlements: Vec<Settlement>,
    plans: Vec<OrderPlan>,
    missing_parents: Vec<MissingParent>,
    missing_details: DetailGaps,
    disputed_counterpart: bool,
    holds: std::collections::HashMap<ReservationId, Decimal>,
    /// Guard token and membership captured before the first read. Design:64, Design:70.
    captured_guards: Vec<CapturedGuard>,
    objection_cutoff: u64,
    retries: HashSet<(ClientOrderId, TradeId, UUID4)>,
    targets: Option<Vec<InstrumentId>>,
    cancellation: CancellationToken,
}

impl PrivateStream {
    pub(super) async fn run(
        self,
        mut receiver: tokio::sync::mpsc::UnboundedReceiver<ExecutionEvent>,
        mut requests: tokio::sync::mpsc::UnboundedReceiver<PrivateStreamCommand>,
        cancellation: CancellationToken,
        startup: tokio::sync::oneshot::Sender<anyhow::Result<()>>,
    ) {
        {
            let mut state = self.state.lock().expect("private state lock");
            state.startup_initialized = Some(startup);
            state.opening_observations.get_or_insert_with(HashMap::new);
        }
        let mut opening_retry_used = false;
        let mut full = false;
        let mut retry_at = self.reevaluate().then(time::Instant::now);
        let initial_delay = Duration::from_millis(250);
        let mut delay = initial_delay;
        let mut retry_full_epoch = None;
        let mut inbox = PrivateInbox::new(&mut receiver);
        loop {
            let mut retrying_full = None;
            let mut notice_wake = false;
            if !full || inbox.full_recovery_required && !inbox.positions.is_empty() {
                full |= tokio::select! {
                    biased;
                    () = cancellation.cancelled() => break,
                    event = inbox.recv(&self) => match event {
                        PrivateInput::Closed => break,
                        PrivateInput::Ready(generation) => {
                            log::debug!("Kalshi private transport ready at {generation}");
                            self.invalidate();
                            true
                        }
                        PrivateInput::Error(generation, message) => {
                            retry_full_epoch = None;
                            self.invalidate();
                            log::warn!("Kalshi private stream disconnected at {generation}: {message}");
                            continue;
                        }
                        PrivateInput::ScopeOverflow(_) => true,
                        PrivateInput::Notice(notice) => {
                            notice_wake = matches!(notice.notice, ExecutionNotice::Fill(..) | ExecutionNotice::MalformedOrder(_) | ExecutionNotice::Malformed(_));
                            match self.consume_received(notice, None) {
                                Ok(false) => continue,
                                Ok(true) => {}
                                Err(e) => log::warn!("Kalshi private notice requires recovery: {e:#}"),
                            }
                            false
                        }
                    },
                    refresh = PrivateStreamCommand::next_refresh(&mut requests) => {
                        let Some(refresh) = refresh else { break };
                        let due = self.reevaluate() || inbox.full_recovery_required;
                        if !refresh && (!due || retry_at.is_some()) {
                            continue;
                        }
                        refresh
                    },
                    () = time::sleep_until(retry_at.unwrap_or_else(time::Instant::now)), if retry_at.is_some() => {
                        retry_at = None;
                        retrying_full = retry_full_epoch.take();
                        let due = self.reevaluate() || inbox.full_recovery_required;
                        if retrying_full.is_none() && !due {
                            continue;
                        }
                        retrying_full.is_some()
                    }
                };
            }
            // Complete reads admitted before overflow outside the fresh full pass
            if full && inbox.full_recovery_required && !inbox.positions.is_empty() {
                continue;
            }
            let Some(epoch) = self.ws_client.with_producer_epoch(|epoch| epoch) else {
                retry_full_epoch = None;
                full = false;
                continue;
            };
            let independent = std::mem::take(&mut full) || inbox.full_recovery_required;
            let targets = if independent {
                retry_full_epoch = None;
                if retrying_full.is_some_and(|failed_epoch| failed_epoch != epoch) {
                    continue;
                }
                None
            } else if let Some(targets) = self.recovery_scope() {
                Some(targets)
            } else if notice_wake && self.reevaluate() {
                None
            } else {
                continue;
            };

            let refresh_again = AtomicBool::new(false);
            let result = tokio::select! {
                biased;
                () = cancellation.cancelled() => break,
                result = async {
                    let prepared = self.prepare_from_inbox(&mut inbox, &mut requests, &refresh_again, targets, cancellation.clone()).await?;
                    anyhow::ensure!(prepared.epoch == epoch, "private transport changed before recovery");
                    self.apply_from_inbox(&mut inbox, &mut requests, prepared, &refresh_again).await
                } => result,
            };
            full = refresh_again.load(Ordering::Acquire);
            if inbox.full_recovery_required && independent && result.is_ok() {
                // A complete snapshot can establish the epoch before its account state is observed
                let state = self.state.lock().expect("private state lock");
                inbox.full_recovery_required = state.epoch != Some(epoch);
            }
            if let Ok(RecoveryOutcome::Incomplete(e)) = &result {
                log::debug!("Kalshi private recovery remains incomplete: {e:#}");
            }
            let mut failed_full = false;
            if let Err(e) = result {
                if self.note_recovery_error(&e) {
                    break;
                }
                let mut state = self.state.lock().expect("private state lock");
                let opening = opening_cycle_conflict(&e);
                if state.startup_initialized.is_some() && e.is::<RecoveryContextError>() {
                    if opening && !opening_retry_used {
                        opening_retry_used = true;
                        full = true;
                        continue;
                    }
                    if let Some(startup) = state.startup_initialized.take() {
                        let _ = startup.send(Err(e));
                    }
                    break;
                }
                let current = self.ws_client.with_producer_epoch(|current| current);
                let registry = state.registry.lock().expect("fill registry");
                failed_full = independent
                    && !full
                    && current == Some(epoch)
                    && !registry.has_identity_conflict();
                log::warn!("Kalshi private recovery remains incomplete: {e:#}");
            }
            let due = self.reevaluate() || inbox.full_recovery_required;
            if failed_full && retrying_full.is_none() {
                retry_full_epoch = Some(epoch);
                retry_at = Some(time::Instant::now() + initial_delay);
            } else if failed_full
                && (inbox.full_recovery_required || !due || self.recovery_scope().is_none())
            {
                if !requests.is_empty()
                    && PrivateStreamCommand::next_refresh(&mut requests).await == Some(true)
                {
                    full = true;
                    continue;
                }
                let message = "Kalshi independent recovery retry exhausted";
                if let Some(startup) = self
                    .state
                    .lock()
                    .expect("private state lock")
                    .startup_initialized
                    .take()
                {
                    let _ = startup.send(Err(anyhow::anyhow!(message)));
                } else {
                    log::error!("{message}");
                }
                break;
            } else if retry_full_epoch.is_none() {
                retry_at = due.then(|| time::Instant::now() + delay);
                delay = if due {
                    (delay * 2).min(Duration::from_secs(2))
                } else {
                    initial_delay
                };
            }
        }

        drop(inbox);
        self.invalidate();
        self.state
            .lock()
            .expect("private state lock")
            .startup_initialized = None;
        if let Err(e) = self.ws_client.stop().await {
            log::warn!("Kalshi private shutdown failed: {e}");
        }
    }

    fn reevaluate(&self) -> bool {
        let mut state = self.state.lock().expect("private state lock");
        self.ws_client
            .with_producer_epoch(|epoch| state.reevaluate(epoch, &self.ready))
    }

    fn recovery_scope(&self) -> Option<Vec<InstrumentId>> {
        self.state
            .lock()
            .expect("private state lock")
            .evidence_scope(&self.instrument_ids)
    }

    #[cfg(test)]
    pub(super) async fn recover(
        &self,
        receiver: &mut tokio::sync::mpsc::UnboundedReceiver<ExecutionEvent>,
        requests: &mut tokio::sync::mpsc::UnboundedReceiver<PrivateStreamCommand>,
        refresh_again: &AtomicBool,
    ) -> anyhow::Result<RecoveryOutcome> {
        // Design:144, root 3. The production pass is prepare then apply, with no gap.
        let mut inbox = PrivateInbox::new(receiver);
        let prepared = self
            .prepare_from_inbox(
                &mut inbox,
                requests,
                refresh_again,
                None,
                CancellationToken::new(),
            )
            .await?;
        self.apply_from_inbox(&mut inbox, requests, prepared, refresh_again)
            .await
    }

    /// Collect and prepare evidence before filtering stale plans.
    ///
    /// A test may change the private order between preparation and application.
    /// Design:144, root 3.
    #[cfg(test)]
    async fn prepare_pass(
        &self,
        receiver: &mut tokio::sync::mpsc::UnboundedReceiver<ExecutionEvent>,
        requests: &mut tokio::sync::mpsc::UnboundedReceiver<PrivateStreamCommand>,
        refresh_again: &AtomicBool,
    ) -> anyhow::Result<PreparedRecovery> {
        self.prepare_collection(
            receiver,
            requests,
            refresh_again,
            None,
            CancellationToken::new(),
        )
        .await
    }

    async fn prepare_from_inbox(
        &self,
        inbox: &mut PrivateInbox<'_>,
        requests: &mut tokio::sync::mpsc::UnboundedReceiver<PrivateStreamCommand>,
        refresh_again: &AtomicBool,
        targets: Option<Vec<InstrumentId>>,
        cancellation: CancellationToken,
    ) -> anyhow::Result<PreparedRecovery> {
        // Clear admitted-report state before the first await. Pin the window to retained notices.
        // Design:33, Design:64, Design:66, Design:70, roots 3, 4 and 5.
        let (captured_guards, objection_cutoff, retries) = {
            let mut state = self
                .state
                .lock()
                .expect("private state lock is not poisoned");
            state.reports_admitted = false;
            let captured_guards = state.capture_guards();
            let registry = state.registry.lock().expect("fill registry");
            let objection_cutoff = registry.occurrence();
            let retries = registry.retry_predecessor_ids();
            drop(registry);
            state.reserve_declined(&retries)?;
            (captured_guards, objection_cutoff, retries)
        };
        self.rewind_position_notices();
        let epoch = self
            .ws_client
            .connection_epoch()
            .context("private transport is not active")?;

        let query = self.config.account_query();

        let mut notices = RecoveryNotices::default();
        let (
            CollectedRecovery {
                snapshot,
                started_at,
                notices_cutoff,
                by_order,
                missing_parents,
                settlements,
            },
            notice_status,
        ) = self
            .collect(
                inbox,
                requests,
                refresh_again,
                &query,
                &mut notices,
                targets.as_deref(),
                epoch,
            )
            .await?;

        let mut gaps = Vec::new();
        let prepared = async {
            // Plans hold cancellations against every notice received so far
            let settlements = match settlements {
                Ok(settlements) => {
                    let drain = self
                        .drain_preparation(inbox, requests, &mut notices, refresh_again)
                        .await;
                    match drain {
                        Err(e)
                            if e.is::<PreparationTransportChanged>()
                                || e.is::<CommandChannelClosed>() =>
                        {
                            return retain_diagnostic(Err(e), notice_status, "collection notice");
                        }
                        drain => retain_diagnostic(notice_status, drain, "preparation drain")?,
                    }
                    settlements
                }
                Err(e) => {
                    return retain_diagnostic(Err(e), notice_status, "collection notice");
                }
            };
            let orders = self
                .prepare_orders(&snapshot, &by_order, started_at)
                .map_err(|(e, missing)| {
                    gaps = missing;
                    e
                })?;
            Ok::<_, anyhow::Error>((settlements, orders))
        }
        .await;

        let (settlements, (plans, holds, missing_details, disputed_counterpart)) = match prepared {
            Ok(prepared) => prepared,
            Err(e) => {
                if e.is::<PreparationTransportChanged>() || e.is::<CommandChannelClosed>() {
                    return Err(e);
                }
                let drained = self
                    .drain_preparation(inbox, requests, &mut notices, refresh_again)
                    .await;
                let coverage = if drained
                    .as_ref()
                    .is_err_and(|e| e.is::<PreparationTransportChanged>())
                {
                    Ok(())
                } else {
                    self.confirm_orders_after_failed_preparation(
                        &snapshot,
                        epoch,
                        &missing_parents,
                        &gaps,
                    )
                };
                let failure = retain_diagnostic(Err(e), drained, "preparation drain");
                return retain_diagnostic(failure, coverage, "snapshot order coverage");
            }
        };

        Ok(PreparedRecovery {
            epoch,
            snapshot,
            started_at,
            notices_cutoff,
            notices,
            settlements,
            plans,
            missing_parents,
            missing_details,
            disputed_counterpart,
            holds,
            captured_guards,
            objection_cutoff,
            retries,
            targets,
            cancellation,
        })
    }

    async fn apply_from_inbox(
        &self,
        inbox: &mut PrivateInbox<'_>,
        requests: &mut tokio::sync::mpsc::UnboundedReceiver<PrivateStreamCommand>,
        mut prepared: PreparedRecovery,
        refresh_again: &AtomicBool,
    ) -> anyhow::Result<RecoveryOutcome> {
        #[cfg(test)]
        {
            let hooks = {
                let mut state = self.state.lock().expect("private state lock");
                [state.take_prepare_gap(), state.take_notice_gap()]
            };
            for hook in hooks.into_iter().flatten() {
                hook();
            }
        }
        if let Err(e) = self
            .drain_preparation(inbox, requests, &mut prepared.notices, refresh_again)
            .await
        {
            if e.is::<PreparationTransportChanged>() || e.is::<CommandChannelClosed>() {
                return Err(e);
            }
            let coverage = self.confirm_orders_after_failed_preparation(
                &prepared.snapshot,
                prepared.epoch,
                &prepared.missing_parents,
                &prepared.missing_details,
            );
            return retain_diagnostic(Err(e), coverage, "snapshot order coverage");
        }
        let mut state = self.state.lock().expect("private state lock");
        anyhow::ensure!(
            !state.reports_admitted,
            "execution reports were admitted during recovery"
        );
        self.ws_client.with_held_epoch(|sample| {
            if inbox.receiver.is_closed() || !inbox.is_empty() {
                self.ready.store(false, Ordering::Release);
                state.invalidate();
                return Ok(RecoveryOutcome::Incomplete(anyhow::anyhow!(
                    "private notices arrived during validation"
                )));
            }
            self.apply_snapshot(&mut state, prepared, sample)
        })
    }

    fn apply_snapshot(
        &self,
        state: &mut PrivateState,
        prepared: PreparedRecovery,
        active_epoch: &dyn Fn() -> Option<(u64, u64)>,
    ) -> anyhow::Result<RecoveryOutcome> {
        let PreparedRecovery {
            epoch,
            snapshot,
            started_at,
            notices_cutoff,
            notices,
            settlements,
            mut plans,
            missing_parents,
            missing_details,
            disputed_counterpart,
            holds,
            captured_guards,
            objection_cutoff,
            retries,
            targets,
            cancellation,
        } = prepared;
        let mut external_leaves = state.external_leaves.clone();
        external_leaves.retain(|(id, _), _| targets.as_ref().is_some_and(|ids| !ids.contains(id)));
        for source in &snapshot.orders {
            let venue_id = VenueOrderId::new_checked(&source.order_id)?;
            if holds.contains_key(&ReservationId::Venue(venue_id)) {
                let id = crate::common::parse::parse_instrument_id(&source.ticker)?;
                let side = reports::direction(source.book_side, source.outcome_side)?;
                let leaves: &mut Decimal =
                    external_leaves.entry((id, side)).or_insert(Decimal::ZERO);
                *leaves = leaves
                    .checked_add(source.remaining_count_fp.0)
                    .context("external Kalshi remaining quantity overflow")?;
            }
        }

        let sample = &|| (!cancellation.is_cancelled()).then(active_epoch).flatten();
        anyhow::ensure!(
            sample() == Some(epoch),
            "private connection changed during recovery"
        );
        for source in &snapshot.orders {
            state.source_order(source)?;
        }

        let original_count = plans.len();
        plans.retain(|plan| state.plan_is_current(plan));
        let late_dispute = {
            let mut registry = state.registry.lock().expect("fill registry");
            let mut disputed = false;
            for fill in &snapshot.fills {
                disputed |= !super::snapshot::observe_attribution(
                    &mut registry,
                    fill,
                    timestamp(&fill.created_time)?,
                );
            }
            plans.retain(|plan| {
                disputed |= !plan.matches_notices(&registry);
                plan.eligible_for_recovery_delivery(&registry)
            });
            disputed
        };
        let partial = !missing_parents.is_empty()
            || !missing_details.is_empty()
            || disputed_counterpart
            || late_dispute
            || plans.iter().any(|plan| plan.incomplete);
        for gap in &missing_details {
            state.retain_fill_gap(gap);
        }
        for parent in &missing_parents {
            state.note_missing_parent(parent);
        }
        let startup = state.startup_cash.is_some() || state.opening_observations.is_some();
        // REST can lack notices received after its reads began; those wait for the next pass
        let (coverage, pending) = match state.check_notices(&snapshot, &plans, &notices, u64::MAX) {
            Ok(matches) => (Ok((u64::MAX, matches)), None),
            Err(e) => (
                state
                    .check_notices(&snapshot, &plans, &notices, notices_cutoff)
                    .map(|matches| (notices_cutoff, matches)),
                Some(e.context("REST lacks notices received after its reads began")),
            ),
        };
        let (openings, positions, exposure_changed) = if partial {
            let mut barrier = state.barrier.lock().expect("settlement barrier lock");
            for settlement in &settlements {
                barrier.check_signature(
                    settlement.instrument_id,
                    settlement.value,
                    settlement.ts_event,
                )?;
            }
            plans.retain(|plan| !startup && state.has_dispatch_opening(plan));
            (None, Vec::new(), false)
        } else {
            let openings = state.missing_net_base(&plans, &snapshot.positions, &settlements)?;
            if startup && let Some(gap) = coverage.as_ref().err().or(pending.as_ref()) {
                anyhow::bail!("startup awaits venue proof: {gap:#}");
            }
            state.check_settlements(&plans, &settlements)?;
            let projected = state.preview(&plans, &openings, &settlements)?;
            let positions = self.prepare_positions(&snapshot, &projected, targets.as_deref())?;
            let changed = projected != state.positions || external_leaves != state.external_leaves;
            (Some(openings), positions, changed)
        };
        let amendments = state.check_amendments(&plans);

        // The pass's own invalidation below replaces the session. Compare the
        // planning session to this snapshot, not to the session that invalidation
        // is about to establish. An earlier stop already changed both.
        let session_before = state.session.clone();

        if partial
            || exposure_changed
            || plans.iter().any(OrderPlan::has_events)
            || coverage.is_err()
        {
            self.ready.store(false, Ordering::Release);
            state.invalidate();
        }

        let registry_handle = Arc::clone(&state.registry);
        if let Some(openings) = openings {
            let registry = registry_handle.lock().expect("fill registry");
            let installed = installed_reservations(
                state,
                &holds,
                &snapshot,
                &registry,
                coverage.is_ok() && pending.is_none(),
            )?;
            state.ledger.install_reservations(installed)?;
            state.positions = openings;
        }
        let matches = coverage
            .as_ref()
            .map_or(&[][..], |(_, matches)| matches.as_slice());
        for plan in &mut plans {
            plan.admit_retries(&session_before, &retries);
        }
        #[cfg(test)]
        {
            let clients = plans.iter().filter_map(OrderPlan::covered_client).collect();
            let offers = plans.iter().map(OrderPlan::admitted_retries).sum();
            state.note_dispatch(clients, offers);
        }
        let dispatched = match state.dispatch_plans(
            plans,
            &self.emitter,
            Some(TransportSample { epoch, sample }),
            objection_cutoff,
            matches,
        ) {
            Err(e) if e.is::<super::context::RetryRefused>() => {
                self.ready.store(false, Ordering::Release);
                state.invalidate();
                state.publish_balance(&self.emitter, false, false)?;
                return Ok(RecoveryOutcome::Incomplete(e));
            }
            result => result?,
        };
        if partial {
            if !startup {
                state.publish_balance(&self.emitter, false, false)?;
            }
            return Ok(RecoveryOutcome::Incomplete(anyhow::anyhow!(
                "incomplete execution evidence: {missing_parents:?} {missing_details:?}"
            )));
        }
        let installed = {
            let mut registry = registry_handle.lock().expect("fill registry");
            let installed = dispatched.mapped_children.len() == original_count
                && dispatched.sources_installed(&registry, None);
            if installed && amendments.is_ok() && coverage.is_ok() && pending.is_none() {
                for (&(client, trade), &terms) in &dispatched.fill_sources {
                    let id = terms.instrument_id;
                    let reported = settlements
                        .iter()
                        .find(|row| row.instrument_id == id && row.ts_event >= terms.ts_event)
                        .and_then(|row| row.net)
                        .or_else(|| {
                            positions.iter()
                                .find(|row| row.instrument_id == id && row.ts_last >= terms.ts_event)
                                .map(|row| row.signed_decimal_qty)
                        });
                    if dispatched.exposure.get(&id).is_some_and(|&exposure| {
                        registry.resolves_disagreement(
                            client, trade, terms, objection_cutoff, reported, exposure,
                        )
                    }) {
                        registry.resolve_disagreement(client, trade);
                    }
                }
            }

            let mut notices_delivered = true;
            if let Ok((cutoff, matches)) = &coverage
                && installed && amendments.is_ok()
            {
                for &(trade, version, rest_ts, venue) in matches {
                    if let Some(client) = state.bindings.get(&venue) {
                        let source = dispatched.fill_sources.get(&(client, trade)).copied();
                        let retained = || {
                            registry.applied_notice(trade).and_then(|(owner, terms)| {
                                (owner == client && terms.venue_order_id == venue).then_some(terms)
                            })
                        };
                        if let Some(terms) = source.or_else(retained) {
                            let ws = source.is_none()
                                && registry.retained_ws_terms(client, trade, terms);
                            registry.retire_notice(client, trade, version, rest_ts, terms, ws);
                        }
                    }
                    notices_delivered &= !registry.notices().contains_key(&trade);
                }
                if notices_delivered {
                    state.clear_position_and_order_notices(*cutoff, &mut registry);
                }
            }

            state.release_proved_guards(
                &captured_guards,
                &GuardEvidence {
                    orders: &snapshot.orders,
                    fills: &snapshot.fills,
                    holds: &holds,
                    objection_cutoff,
                },
                &dispatched.mapped_children,
                &registry,
            );
            installed && notices_delivered
        };

        anyhow::ensure!(
            sample() == Some(epoch),
            "private transport changed during dispatch"
        );
        for Settlement {
            instrument_id: id,
            value,
            ts_event: ts_settled,
            flat_only,
            ..
        } in settlements
        {
            if dispatched.rejected_markets.contains(&id)
                || state.has_market_notice(id)
                || flat_only && !dispatched.exposure.get(&id).is_some_and(Decimal::is_zero)
            {
                continue;
            }
            let definition = self
                .instrument_definition(&id)
                .context("settlement instrument definition missing")?;
            state.settle(
                &definition,
                value,
                ts_settled,
                snapshot.ts_init,
                Some(&dispatched),
                &self.emitter,
            )?;
        }

        {
            let registry = registry_handle.lock().expect("fill registry");
            dispatched.dispatch_positions(
                state,
                &registry,
                positions,
                external_leaves,
                &self.emitter,
            )?;
        }
        let arm_cash = coverage.is_ok() && !startup;
        let failure = coverage.err().or(amendments.err()).or_else(|| {
            (!installed
                || state.opening_observations.as_ref().is_some_and(|rows| !rows.is_empty()))
                .then(|| anyhow::anyhow!("execution evidence incomplete"))
        });
        self.ready.store(false, Ordering::Release);
        if let Some(e) = failure {
            state.invalidate();
            state.publish_balance(&self.emitter, false, arm_cash)?;
            return Ok(RecoveryOutcome::Incomplete(e));
        }
        state.epoch = Some(epoch);
        state.binding_epoch = Some(epoch);
        state.publish_balance(&self.emitter, false, true)?;
        if targets.is_none() {
            state.history_through = Some(started_at);
        }
        state.reevaluate(sample(), &self.ready);
        Ok(match pending {
            Some(e) => RecoveryOutcome::Incomplete(e),
            None if self.ready.load(Ordering::Acquire) => RecoveryOutcome::Complete,
            None => RecoveryOutcome::Incomplete(anyhow::anyhow!("execution admission pending")),
        })
    }

    fn prepare_positions(
        &self,
        snapshot: &KalshiExecutionSnapshot,
        projected: &HashMap<InstrumentId, Decimal>,
        targets: Option<&[InstrumentId]>,
    ) -> anyhow::Result<Vec<PositionStatusReport>> {
        let mut positions = Vec::new();

        for position in &snapshot.positions {
            let id = crate::common::parse::parse_instrument_id(&position.ticker)?;
            let definition = self
                .instrument_definition(&id)
                .context("private position definition missing")?;
            let report = reports::position(
                position,
                &definition,
                self.emitter.account_id(),
                snapshot.ts_init,
            )?;
            anyhow::ensure!(
                projected.get(&id) == Some(&report.signed_decimal_qty),
                "private position does not yet cover fills"
            );
            positions.push(report);
        }

        for (id, net) in projected {
            anyhow::ensure!(
                net.is_zero()
                    || targets.is_some_and(|targets| !targets.contains(id))
                    || positions.iter().any(|report| report.instrument_id == *id),
                "open position lacks current venue evidence"
            );
        }

        Ok(positions)
    }

    fn confirm_orders_after_failed_preparation(
        &self,
        snapshot: &KalshiExecutionSnapshot,
        epoch: (u64, u64),
        missing_parents: &[MissingParent],
        gaps: &[MissingFillDetail],
    ) -> anyhow::Result<()> {
        let mut state = self.state.lock().expect("private state lock");
        self.ws_client.with_held_epoch(|sample| {
            if sample() != Some(epoch) {
                return Ok(());
            }

            let orders: Vec<_> = snapshot
                .orders
                .iter()
                .filter_map(|source| {
                    let id = parse_instrument_id(&source.ticker).ok()?;
                    let definition = self.instrument_definition(&id)?;
                    let cached = state.source_order(source).ok()?;
                    reports::order(
                        source,
                        &definition,
                        self.emitter.account_id(),
                        cached,
                        snapshot.ts_init,
                    )
                    .ok()
                    .map(|_| source)
                })
                .collect();

            if sample() != Some(epoch) {
                return Ok(());
            }
            let coverage = state.check_order_notices(orders, u64::MAX);
            if !state.reports_admitted {
                for parent in missing_parents {
                    state.note_missing_parent(parent);
                }
                for gap in gaps {
                    if snapshot.orders.iter().any(|source| {
                        source.order_id == gap.venue_order_id.as_str()
                            && state.source_order(source).is_ok()
                    }) {
                        state.retain_fill_gap(gap);
                    }
                }
            }
            coverage
        })
    }

    fn rewind_position_notices(&self) {
        let mut state = self.state.lock().expect("private state lock");
        state.start = state
            .orders
            .values()
            .filter(|context| {
                let id = context.order.instrument_id();
                state.notices_positions.contains_key(&id) && !state.has_fill_notice(id)
            })
            .fold(state.start, |start, context| {
                start.min(context.order.ts_init())
            });
    }

    fn verify_position(
        &self,
        id: InstrumentId,
        value: serde_json::Value,
        pending_basis: &mut Option<Arc<PositionVerificationBasis>>,
    ) -> BoxFuture<'static, ReceivedNotice> {
        let verified_at = {
            let state = self.state.lock().expect("private state lock");
            self.ws_client.with_producer_epoch(|epoch| {
                if let Some(basis) = pending_basis.as_ref()
                    && basis.epoch == epoch
                    && *basis.session.lock().expect("position verification session")
                        == state.session
                {
                    return Arc::clone(basis);
                }
                let basis = Arc::new(PositionVerificationBasis {
                    epoch,
                    session: Mutex::new(state.session.clone()),
                });
                *pending_basis = Some(Arc::clone(&basis));
                basis
            })
        };
        let http = self.http.clone();
        let exchange_index = self.config.exchange_index;
        Box::pin(async move {
            let shard =
                crate::providers::KalshiInstrumentProvider::load_market(&http, id.symbol.as_str())
                    .await
                    .and_then(|market| {
                        anyhow::ensure!(
                            market.ticker == id.symbol.as_str(),
                            "private position market identity mismatch"
                        );
                        let Field::Value(shard) = market.exchange_index else {
                            anyhow::bail!("private position lacks confirmed exchange shard");
                        };
                        Ok(shard)
                    });
            let notice = match shard {
                Ok(shard) if i64::from(shard) == i64::from(exchange_index) => {
                    ExecutionNotice::Position(id, value)
                }
                Ok(_) => ExecutionNotice::Ignored,
                Err(e) => ExecutionNotice::Malformed(e),
            };
            ReceivedNotice {
                notice,
                verified_at: Some(verified_at),
            }
        })
    }

    #[cfg(test)]
    async fn notice(
        &self,
        notice: ExecutionNotice,
        recovery: Option<&mut RecoveryNotices>,
    ) -> anyhow::Result<bool> {
        let received = match notice {
            ExecutionNotice::VerifyPosition(id, value) => {
                self.verify_position(id, value, &mut None).await
            }
            notice => ReceivedNotice {
                notice,
                verified_at: None,
            },
        };
        self.consume_received(received, recovery)
    }

    fn consume_received(
        &self,
        received: ReceivedNotice,
        recovery: Option<&mut RecoveryNotices>,
    ) -> anyhow::Result<bool> {
        if received.verified_at.is_none() && matches!(received.notice, ExecutionNotice::Ignored) {
            return Ok(false);
        }
        let mut state = self.state.lock().expect("private state lock");
        if let Some(basis) = received.verified_at {
            return self.ws_client.with_producer_epoch(|current| {
                let mut session = basis.session.lock().expect("position verification session");
                anyhow::ensure!(
                    current == basis.epoch && state.session == *session,
                    "private transport changed during position verification"
                );
                let is_position = matches!(received.notice, ExecutionNotice::Position(..));
                let result = self.consume_notice(&mut state, received.notice, recovery);

                if is_position {
                    // A shard-verified position rotates the session even if its economics are invalid
                    session.clone_from(&state.session);
                }
                result
            });
        }
        self.consume_notice(&mut state, received.notice, recovery)
    }

    fn consume_notice(
        &self,
        state: &mut PrivateState,
        notice: ExecutionNotice,
        recovery: Option<&mut RecoveryNotices>,
    ) -> anyhow::Result<bool> {
        match notice {
            ExecutionNotice::Ignored => return Ok(false),
            ExecutionNotice::Fill(trade, version, malformed) => {
                return self.ws_client.with_held_epoch(|sample| {
                    let consumed = state.consume_fill(trade, version, malformed)?;
                    let proven = state.binding_epoch;
                    if consumed
                        && !malformed
                        && proven.is_some()
                        && state.startup_initialized.is_none()
                        && state.startup_cash.is_none()
                    {
                        state.deliver_ws_fill(trade, version, &self.emitter, || {
                            sample() == proven
                        })?;
                    }
                    Ok(consumed)
                });
            }
            _ => {}
        }
        self.ready.store(false, Ordering::Release);
        state.invalidate();
        match notice {
            ExecutionNotice::Order(id, value) => {
                state.notice_order(Some(id), &value, recovery.is_some())?
            }
            ExecutionNotice::MalformedOrder(value) => {
                state.notice_order(None, &value, recovery.is_some())?;
            }
            ExecutionNotice::Position(id, value) => {
                state.notice_position(id, &value)?;
                if let Some(notices) = recovery {
                    notices.positions.insert(id);
                }
            }
            ExecutionNotice::Malformed(error) => return Err(error),
            _ => unreachable!("only admitted evidence reaches mutation"),
        }
        Ok(true)
    }

    async fn drain_preparation(
        &self,
        inbox: &mut PrivateInbox<'_>,
        requests: &mut tokio::sync::mpsc::UnboundedReceiver<PrivateStreamCommand>,
        notices: &mut RecoveryNotices,
        refresh_again: &AtomicBool,
    ) -> anyhow::Result<()> {
        let mut coverage = Ok(());

        while !inbox.is_empty() {
            tokio::select! {
                biased;
                event = inbox.recv(self) => match event {
                    event @ (PrivateInput::Ready(_) | PrivateInput::Error(..) | PrivateInput::Closed) => {
                        refresh_again.fetch_or(
                            matches!(event, PrivateInput::Ready(_)),
                            Ordering::Release,
                        );
                        self.invalidate();
                        return retain_diagnostic(Err(PreparationTransportChanged.into()), coverage, "preparation notice");
                    }
                    PrivateInput::Notice(notice) => {
                        record_notice_failure(&mut coverage, self.consume_received(notice, Some(notices)));
                    }
                    PrivateInput::ScopeOverflow(e) => {
                        refresh_again.store(true, Ordering::Release);
                        record_notice_failure(&mut coverage, Err(e.into()));
                    }
                },
                command = requests.recv() => {
                    if let Err(e) = self.handle_parked_command(command, refresh_again) {
                        return retain_diagnostic(Err(e), coverage, "preparation notice");
                    }
                }
            }
        }

        coverage
    }

    fn handle_parked_command(
        &self,
        command: Option<PrivateStreamCommand>,
        refresh_again: &AtomicBool,
    ) -> anyhow::Result<()> {
        match command {
            Some(PrivateStreamCommand::Refresh) => refresh_again.store(true, Ordering::Release),
            Some(_) => {
                self.reevaluate();
            }
            None => return Err(CommandChannelClosed.into()),
        }
        Ok(())
    }

    fn invalidate(&self) {
        let mut state = self
            .state
            .lock()
            .expect("private state lock is not poisoned");
        self.ready.store(false, Ordering::Release);
        state.invalidate();
    }

    /// Apply the run loop's failure decision. A flat poll that contradicts a timestamped
    /// net revokes the grant. A closed command channel does not.
    ///
    /// Design:97-100, root 4. `recover` itself leaves the previous grant in place so this
    /// arm is the one the loop calls on failure.
    fn note_recovery_error(&self, error: &anyhow::Error) -> bool {
        let closed = error.downcast_ref::<CommandChannelClosed>().is_some();
        if !closed {
            self.invalidate();
        }
        closed
    }

    async fn collect(
        &self,
        inbox: &mut PrivateInbox<'_>,
        requests: &mut tokio::sync::mpsc::UnboundedReceiver<PrivateStreamCommand>,
        refresh_again: &AtomicBool,
        query: &AccountQuery,
        notices: &mut RecoveryNotices,
        targets: Option<&[InstrumentId]>,
        epoch: (u64, u64),
    ) -> anyhow::Result<(CollectedRecovery, anyhow::Result<()>)> {
        let http = self.http.clone();
        let collection = async {
            let started_at = get_atomic_clock_realtime().get_time_ns();

            let (notices_cutoff, start, tracked, owned, external, registry): (
                _,
                _,
                Vec<_>,
                Vec<_>,
                HashMap<_, _>,
                _,
            ) = {
                let mut state = self
                    .state
                    .lock()
                    .expect("private state lock is not poisoned");
                let cutoff = state.begin_recovery();
                // Lower only the effective start. Keep the original notice cutoff.
                let floor = state
                    .registry
                    .lock()
                    .expect("fill registry")
                    .obligation_floor();
                if let Some(floor) = floor {
                    state.start = state.start.min(floor);
                }

                let selected = |id: &InstrumentId| targets.is_none_or(|ids| ids.contains(id));
                (
                    cutoff,
                    state.start,
                    state
                        .recovery_targets()
                        .into_iter()
                        .filter(selected)
                        .collect(),
                    state
                        .orders
                        .values()
                        .filter(|context| {
                            !context.order.is_closed() && selected(&context.order.instrument_id())
                        })
                        .map(|context| context.order.clone())
                        .collect(),
                    state
                        .external_order_requirements()
                        .into_iter()
                        .filter(|(_, id)| id.as_ref().is_none_or(selected))
                        .collect(),
                    Arc::clone(&state.registry),
                )
            };

            let (snapshot, by_order, missing_parents) = collect_recovery_snapshot(
                &http,
                query,
                start,
                &tracked,
                &owned,
                &external,
                Some(&registry),
                &self.instrument_ids,
                targets,
            )
            .await?;

            {
                let mut state = self.state.lock().expect("private state lock");
                self.ws_client.with_producer_epoch(|current| {
                    anyhow::ensure!(
                        current == Some(epoch),
                        "private transport changed during collection"
                    );
                    state.record_startup_fills(&snapshot.fills)
                })?;
            }
            let settlements = async {
                let (settled, session) = self.prepare_settlements(&snapshot, targets).await?;
                self.load_definitions(&snapshot, &settled, &session, epoch)
                    .await?;
                Ok(settled.into_iter().map(|(row, _)| row).collect())
            }
            .await;
            Ok(CollectedRecovery {
                snapshot,
                started_at,
                notices_cutoff,
                by_order,
                missing_parents,
                settlements,
            })
        };

        tokio::pin!(collection);

        let mut notice_status = Ok(());
        loop {
            tokio::select! {
                biased;
                event = inbox.recv(self) => match event {
                    event @ (PrivateInput::Ready(_) | PrivateInput::Error(..) | PrivateInput::Closed) => {
                        refresh_again.fetch_or(
                            matches!(event, PrivateInput::Ready(_)),
                            Ordering::Release,
                        );
                        let transport = anyhow::anyhow!("private transport changed during recovery");
                        return retain_diagnostic(Err(transport), notice_status, "collection notice");
                    }
                    PrivateInput::Notice(notice) => {
                        record_notice_failure(&mut notice_status, self.consume_received(notice, Some(notices)));
                    }
                    PrivateInput::ScopeOverflow(e) => {
                        refresh_again.store(true, Ordering::Release);
                        record_notice_failure(&mut notice_status, Err(e.into()));
                    }
                },
                command = requests.recv() => {
                    if let Err(e) = self.handle_parked_command(command, refresh_again) {
                        return retain_diagnostic(Err(e), notice_status, "collection notice");
                    }
                },
                result = &mut collection => {
                    return match result {
                        Ok(collected) => Ok((collected, notice_status)),
                        Err(e) if inbox.full_recovery_required => {
                            let failure = retain_diagnostic(Err(e), notice_status, "collection notice");
                            let drained = self.drain_preparation(inbox, requests, notices, refresh_again).await;
                            retain_diagnostic(failure, drained, "preparation drain")
                        }
                        Err(e) => retain_diagnostic(Err(e), notice_status, "collection notice"),
                    };
                }
            }
        }
    }

    async fn prepare_settlements(
        &self,
        snapshot: &KalshiExecutionSnapshot,
        scope: Option<&[InstrumentId]>,
    ) -> anyhow::Result<(Vec<(Settlement, Market)>, String)> {
        let (targets, session, barrier) = {
            let state = self.state.lock().expect("private state lock");
            let targets: HashSet<_> = state
                .positions
                .keys()
                .copied()
                .chain(state.recovery_targets())
                .filter(|id| scope.is_none_or(|scope| scope.contains(id)))
                .map(|id| id.symbol.inner().as_str())
                .chain(snapshot.fills.iter().map(|fill| fill.ticker.as_str()))
                .collect();
            (targets, state.session.clone(), Arc::clone(&state.barrier))
        };
        let mut settlements = Vec::new();
        for position in snapshot
            .positions_settled
            .iter()
            .filter(|row| targets.contains(row.ticker.as_str()))
        {
            anyhow::ensure!(
                !snapshot
                    .positions
                    .iter()
                    .any(|current| current.ticker == position.ticker),
                "position appears both current and settled"
            );
            let market = crate::providers::KalshiInstrumentProvider::load_market(
                &self.http,
                &position.ticker,
            )
            .await?;
            anyhow::ensure!(
                market.ticker == position.ticker
                    && market.status == MarketStatus::Finalized
                    && matches!(market.exchange_index, Field::Value(shard) if i64::from(shard) == i64::from(self.config.exchange_index)),
                "settlement market identity or shard mismatch"
            );

            let Field::Value(value) = market.settlement_value_dollars else {
                anyhow::bail!("settled position lacks a settlement value");
            };

            let ts_settled = timestamp(&market.settlement_ts)?;
            anyhow::ensure!(
                ts_settled >= timestamp(&Field::Value(position.last_updated_ts))?,
                "settlement predates position evidence"
            );
            let id = crate::common::parse::parse_instrument_id(&position.ticker)?;
            let (needs_opening, observed) = {
                let state = self.state.lock().expect("private state lock");
                let observed = state.observed_opening(id);
                (!state.positions.contains_key(&id) || observed, observed)
            };

            let mut net = None;

            if needs_opening {
                let record =
                    collect_settlement(&self.http, &self.config.account_query(), &position.ticker)
                        .await?;
                if record.is_none() && observed {
                    continue;
                }
                let record = record.context("settlement lacks unique contract-count authority")?;
                anyhow::ensure!(
                    record.yes_count_fp.0 >= Decimal::ZERO
                        && record.no_count_fp.0 >= Decimal::ZERO
                        && timestamp(&Field::Value(record.settled_time))? == ts_settled,
                    "settlement counts or timestamp disagree"
                );
                let count = record
                    .yes_count_fp
                    .0
                    .checked_sub(record.no_count_fp.0)
                    .context("settled contract count overflow")?;
                net = Some(count);
            }

            let settlement = Settlement {
                instrument_id: id,
                value: value.0,
                ts_event: ts_settled,
                net,
                flat_only: false,
            };
            settlements.push((settlement, market));
        }

        let requests = barrier
            .lock()
            .expect("settlement barrier lock")
            .unprepared()
            .collect::<Vec<_>>();

        for (id, value, ts_event) in requests {
            if scope.is_some_and(|scope| !scope.contains(&id))
                || settlements.iter().any(|(row, _)| row.instrument_id == id)
                || self
                    .state
                    .lock()
                    .expect("private state lock")
                    .observed_opening(id)
            {
                continue;
            }

            let Ok(market) = crate::providers::KalshiInstrumentProvider::load_market(
                &self.http,
                id.symbol.as_str(),
            )
            .await
            else {
                continue;
            };
            if market.ticker != id.symbol.as_str()
                || market.status != MarketStatus::Finalized
                || !matches!(market.exchange_index, Field::Value(shard) if i64::from(shard) == i64::from(self.config.exchange_index))
                || !matches!(market.settlement_value_dollars, Field::Value(actual) if actual.0 == value)
                || timestamp(&market.settlement_ts).ok() != Some(ts_event)
            {
                continue;
            }
            let settlement = Settlement {
                instrument_id: id,
                value,
                ts_event,
                net: None,
                flat_only: true,
            };
            settlements.push((settlement, market));
        }

        Ok((settlements, session))
    }

    async fn load_definitions(
        &self,
        snapshot: &KalshiExecutionSnapshot,
        settled: &[(Settlement, Market)],
        session: &str,
        epoch: (u64, u64),
    ) -> anyhow::Result<()> {
        let mut needed = HashMap::new();
        for pair in settled {
            needed.insert(pair.0.instrument_id.symbol.as_str(), Some(pair));
        }

        for order in &snapshot.orders {
            needed.entry(order.ticker.as_str()).or_insert(None);
        }

        for position in &snapshot.positions {
            needed.entry(position.ticker.as_str()).or_insert(None);
        }

        {
            let state = self
                .state
                .lock()
                .expect("private state lock is not poisoned");

            for context in state
                .orders
                .values()
                .filter(|context| !context.order.is_closed())
            {
                let order = &context.order;
                needed
                    .entry(order.instrument_id().symbol.inner().as_str())
                    .or_insert(None);
            }
        }

        for (ticker, settlement) in needed {
            let id = parse_instrument_id(ticker)?;
            if self
                .definitions
                .read()
                .expect("instrument definitions lock is not poisoned")
                .contains_key(&id)
            {
                continue;
            }

            let definition = if let Some((_, market)) = settlement {
                load_market_definition(&self.http, market, snapshot.ts_init).await
            } else {
                load_definition(&self.http, ticker, snapshot.ts_init).await
            }
            .and_then(|definition| {
                super::validate_definition(&definition, self.config.exchange_index)?;
                Ok(definition)
            });

            // Keep the observation and settlement signature guarded through publication
            let state = self.state.lock().expect("private state lock");
            self.ws_client.with_held_epoch(|sample| {
                let mut barrier = state.barrier.lock().expect("settlement barrier lock");
                let mut definitions = self
                    .definitions
                    .write()
                    .expect("instrument definitions lock is not poisoned");
                anyhow::ensure!(
                    sample() == Some(epoch),
                    "private transport changed during definition loading"
                );
                if let Some((settlement, _)) = settlement {
                    anyhow::ensure!(state.session == session, "settlement observation changed");
                    barrier.check_signature(id, settlement.value, settlement.ts_event)?;
                }

                if definitions.get(&id).is_some_and(|current| {
                    definition
                        .as_ref()
                        .map_or(true, |loaded| current.ts_init >= loaded.ts_init)
                }) {
                    return Ok(());
                }

                let definition = definition?;
                if let Some(sender) = &self.data_sender {
                    let data = InstrumentAny::BinaryOption(definition.clone()).into();
                    sender
                        .send(DataEvent::Data(data))
                        .map_err(|_| anyhow::anyhow!("private instrument receiver closed"))?;
                }

                definitions.insert(id, definition);
                Ok::<_, anyhow::Error>(())
            })?;
        }

        self.definitions
            .read()
            .expect("instrument definitions lock is not poisoned")
            .values()
            .try_for_each(|definition| {
                super::validate_definition(definition, self.config.exchange_index)
            })
    }

    fn prepare_orders(
        &self,
        snapshot: &KalshiExecutionSnapshot,
        by_order: &OrderFillIndices,
        started_at: UnixNanos,
    ) -> Result<PreparedOrders, OrderPreparationFailure> {
        let mut holds = HashMap::new();
        let mut plans = Vec::new();
        let mut missing = Vec::new();
        let mut disputed_counterpart = false;
        let registry = self
            .state
            .lock()
            .expect("private state lock")
            .registry
            .clone();
        let eligible = {
            let mut registry = registry.lock().expect("fill registry");
            snapshot
                .fills
                .iter()
                .map(|fill| {
                    Ok(super::snapshot::observe_recovery_attribution(
                        &mut registry,
                        fill,
                        timestamp(&fill.created_time)?,
                    ))
                })
                .collect::<anyhow::Result<Vec<_>>>()
                .map_err(|e| (e, Vec::new()))?
        };

        let results = snapshot.orders.iter().map(|source| {
            let id = crate::common::parse::parse_instrument_id(&source.ticker)?;
            let definition = self
                .instrument_definition(&id)
                .context("private definition missing")?;

            let context = {
                let state = self
                    .state
                    .lock()
                    .expect("private state lock is not poisoned");

                let venue = VenueOrderId::new_checked(&source.order_id)?;
                let no_fills = by_order
                    .get(&source.order_id)
                    .into_iter()
                    .flatten()
                    .all(|&index| !eligible[index]);
                if source.status == VenueStatus::Canceled
                    && source.fill_count_fp.0 > Decimal::ZERO
                    && no_fills
                    && state.source_order(source)?.is_none()
                    && source.fill_count_fp.0
                        <= registry
                            .lock()
                            .expect("fill registry")
                            .disputed_quantity(id, venue)?
                {
                    reports::order(
                        source,
                        &definition,
                        self.emitter.account_id(),
                        None,
                        snapshot.ts_init,
                    )?;
                    disputed_counterpart = true;
                    return Ok(());
                }

                state.recovery_order(
                    source,
                    &definition,
                    &self.emitter,
                    started_at,
                    self.instruments.contains(&id),
                )?
            };

            let Some(context) = context else {
                reports::order(
                    source,
                    &definition,
                    self.emitter.account_id(),
                    None,
                    snapshot.ts_init,
                )?;

                anyhow::ensure!(
                    source.fill_count_fp.0.is_zero()
                        && by_order
                            .get(&source.order_id)
                            .into_iter()
                            .flatten()
                            .all(|&index| !eligible[index]),
                    RecoveryContextError::Order
                );

                if source.status != VenueStatus::Resting {
                    return Ok(());
                }

                let side = reports::direction(source.book_side, source.outcome_side)?;
                let venue_id = VenueOrderId::new_checked(&source.order_id)?;
                holds.insert(
                    ReservationId::Venue(venue_id),
                    super::account::hold(
                        side,
                        source.remaining_count_fp.0,
                        source.yes_price_dollars.0,
                    )?,
                );

                return Ok(());
            };

            let mut fills = Vec::new();

            for &index in by_order.get(&source.order_id).into_iter().flatten() {
                if !eligible[index] {
                    continue;
                }
                let fill = &snapshot.fills[index];
                if !super::snapshot::observe_recovery_attribution(
                    &mut registry.lock().expect("fill registry"),
                    fill,
                    timestamp(&fill.created_time)?,
                ) {
                    disputed_counterpart = true;
                    continue;
                }
                let mut report = reports::fill(
                    fill,
                    &definition,
                    self.emitter.account_id(),
                    source,
                    snapshot.ts_init,
                )?;
                report.client_order_id = Some(context.client_order_id());
                self.state
                    .lock()
                    .expect("private state lock is not poisoned")
                    .observe_recovery_fill(source, &context, &report)?;
                fills.push(report);
            }

            let (client, side) = (context.client_order_id(), context.order_side());
            let (open, leaves, price) = (!context.is_closed(), context.leaves_qty(), context.price());
            let result = self
                .state
                .lock()
                .expect("private state lock is not poisoned")
                .plan_from_registry(
                    source,
                    &fills,
                    &definition,
                    &self.emitter,
                    snapshot.ts_init,
                    context,
                );
            let plan = match result {
                Ok(plan) => {
                    if plan.is_none() {
                        self.state
                            .lock()
                            .expect("private state lock")
                            .refresh_order_receipts(client)?;
                    }
                    plan
                }
                Err(e) => {
                    missing.push(e.downcast::<MissingFillDetail>()?);
                    return Ok(());
                }
            };

            if plan.as_ref().map_or(open, OrderPlan::is_open) {
                let (qty, price) = if let Some(plan) = &plan {
                    plan.hold_terms()
                } else {
                    (
                        leaves.as_decimal(),
                        price.context("stale order lacks cached price")?.as_decimal(),
                    )
                };

                holds.insert(
                    ReservationId::Client(client),
                    super::account::hold(side, qty, price)?,
                );
            }

            if let Some(plan) = plan {
                plans.push(plan);
            }
            Ok(())
        });
        // Validate every sibling while preserving the first error.
        if let Err(e) = results.fold(Ok(()), Result::and) {
            return Err((e, missing));
        }
        Ok((plans, holds, missing, disputed_counterpart))
    }

    fn instrument_definition(&self, id: &InstrumentId) -> Option<BinaryOption> {
        self.definitions
            .read()
            .expect("instrument definitions lock is not poisoned")
            .get(id)
            .cloned()
    }
}

type DetailGaps = Vec<MissingFillDetail>;
type PreparedOrders = (
    Vec<OrderPlan>,
    HashMap<ReservationId, Decimal>,
    DetailGaps,
    bool,
);
type OrderPreparationFailure = (anyhow::Error, DetailGaps);

struct CollectedRecovery {
    by_order: OrderFillIndices,
    missing_parents: Vec<MissingParent>,
    snapshot: KalshiExecutionSnapshot,
    started_at: UnixNanos,
    notices_cutoff: u64,
    settlements: anyhow::Result<Vec<Settlement>>,
}

/// A later pass could not prove an opening against the cycle the previous pass kept.
fn opening_cycle_conflict(error: &anyhow::Error) -> bool {
    matches!(
        error.downcast_ref(),
        Some(RecoveryContextError::Position | RecoveryContextError::CachedPosition)
    )
}

/// Reservations of orders already installed, plus external venue holds.
///
/// Client keys follow the live order, not the plan result. A discarded plan
/// therefore has no cash effect. A closed order contributes nothing.
fn installed_reservations(
    state: &PrivateState,
    proposed: &HashMap<ReservationId, Decimal>,
    snapshot: &KalshiExecutionSnapshot,
    registry: &FillRegistry,
    notices_covered: bool,
) -> anyhow::Result<HashMap<ReservationId, Decimal>> {
    let mut installed: HashMap<_, _> = proposed
        .iter()
        .filter(|(id, _)| matches!(id, ReservationId::Venue(_)))
        .map(|(id, amount)| (*id, *amount))
        .collect();
    for (venue, amount) in state.ledger.external_reservations() {
        let source = snapshot
            .orders
            .iter()
            .find(|source| source.order_id == venue.as_str());
        // The producer can record a fill after the pass checked notices
        let can_reduce = notices_covered
            && !registry.has_identity_conflict()
            && source.is_some_and(|source| {
                !registry.notices().values().any(|notice| {
                    notice.order.map_or_else(
                        || notice.ticker.is_empty() || notice.ticker == source.ticker,
                        |order| order == venue,
                    )
                }) && !registry
                    .rest_rows()
                    .values()
                    .any(|row| row.venue_order_id == source.order_id)
            });
        let key = ReservationId::Venue(venue);
        if let Some(proposed) = installed.get_mut(&key) {
            if !can_reduce {
                *proposed = (*proposed).max(amount);
            }
            continue;
        }
        let confirmed_unfilled_cancel = can_reduce
            && source.is_some_and(|source| {
                source.status == VenueStatus::Canceled
                    && source.fill_count_fp.0.is_zero()
                    && source.remaining_count_fp.0.is_zero()
                    && !snapshot
                        .fills
                        .iter()
                        .any(|fill| fill.order_id == source.order_id)
            });
        if !confirmed_unfilled_cancel {
            installed.insert(key, amount);
        }
    }
    for (id, context) in &state.orders {
        if let Some(amount) = super::context::delivery_reservation(&context.order, registry)? {
            installed.insert(ReservationId::Client(*id), amount);
        }
    }
    Ok(installed)
}

/// Private delivery. A fill carries only a reference to evidence recorded at intake.
#[derive(Debug)]
pub(crate) enum ExecutionNotice {
    Ignored,
    Order(InstrumentId, serde_json::Value),
    MalformedOrder(serde_json::Value),
    Position(InstrumentId, serde_json::Value),
    VerifyPosition(InstrumentId, serde_json::Value),
    Fill(TradeId, u64, bool),
    Malformed(anyhow::Error),
}

pub(super) struct ScopedIntake {
    pub scope: AccountQuery,
    pub account: AccountId,
    pub instruments: Arc<[InstrumentId]>,
    pub opening: Option<InstrumentId>,
    pub definitions: Arc<InstrumentDefinitions>,
    pub bindings: VenueBindings,
    pub registry: Arc<Mutex<FillRegistry>>,
    pub ready: Arc<AtomicBool>,
}

impl ScopedIntake {
    pub(super) fn admit(&self, message: KalshiWsMessage) -> ExecutionNotice {
        use ExecutionNotice::{Fill, Ignored, Malformed, Order, Position, VerifyPosition};
        let (data, ticker, is_position, is_fill) = match message {
            KalshiWsMessage::UserOrder(data) => (data, "ticker", false, false),
            KalshiWsMessage::Fill(data) => (data, "market_ticker", false, true),
            KalshiWsMessage::MarketPosition(data) => (data, "market_ticker", true, false),
            _ => return Ignored,
        };
        let value = data.msg;
        let venue = wire_order_id(&value);
        let binding = || venue.0.and_then(|id| self.bindings.proven(id, self.account));
        let instrument = value[ticker]
            .as_str()
            .and_then(|ticker| parse_instrument_id(ticker).ok())
            .or_else(|| {
                value[ticker]
                    .is_null()
                    .then(binding)
                    .flatten()
                    .map(|row| row.instrument_id)
            });
        if instrument
            .is_some_and(|id| !self.instruments.is_empty() && !self.instruments.contains(&id))
        {
            return Ignored;
        }
        let shard = value.get("exchange_index");
        if (shard.is_some() || !is_position)
            && shard.and_then(serde_json::Value::as_u64)
                != Some(u64::from(self.scope.exchange_index))
        {
            return Ignored;
        }
        let verify_shard = is_position
            && shard.is_none()
            && instrument.is_some_and(|id| {
                self.opening != Some(id)
                    && !self
                        .definitions
                        .read()
                        .expect("instrument definitions")
                        .contains_key(&id)
            });
        let mut annotations = ["subaccount", "subaccount_number"]
            .iter()
            .filter_map(|key| value.get(key))
            .peekable();
        let owns = if annotations.peek().is_some() {
            annotations
                .all(|annotation| annotation.as_u64() == Some(u64::from(self.scope.subaccount)))
        } else {
            !is_position
                && binding().is_some_and(|binding| {
                    Some(binding.instrument_id) == instrument
                        && value.get("client_order_id").is_none_or(|wire| {
                            wire.as_str().is_some_and(|wire| {
                                wire.is_empty() || wire == binding.client_order_id.as_str()
                            })
                        })
                })
        };
        if !owns {
            return Ignored;
        }

        if is_fill {
            let (trade, notice, malformed) = match parse_fill_notice(&value, instrument, venue) {
                Ok(parsed) => parsed,
                Err(error) => return Malformed(error),
            };
            let mut registry = self.registry.lock().expect("fill registry");
            let evidence = instrument.zip(venue.0).and_then(|(instrument, venue)| {
                if malformed || notice.ticker != instrument.symbol.as_str() {
                    return None;
                }
                let fill = reports::ws_fill(&value, instrument, venue).ok()?;
                let owner = binding().filter(|owner| owner.instrument_id == instrument);
                let client = owner.map(|owner| owner.client_order_id);
                if fill.client.is_some() && fill.client != client {
                    registry.observe_owner_agreement(
                        fill.client,
                        trade,
                        Some(venue),
                        Some(instrument),
                    );
                    return None;
                }
                client.map(|client| (client, fill))
            });
            let notice = match registry.record_ws_fill(trade, notice, evidence) {
                Ok(Some(version)) => Fill(trade, version, malformed),
                Err(error) => Malformed(error),
                Ok(None) => return Ignored,
            };
            self.ready.store(false, Ordering::Release);
            return notice;
        }

        let Some(id) = instrument else {
            return if !is_position && venue.0.is_some() {
                ExecutionNotice::MalformedOrder(value)
            } else {
                Malformed(anyhow::anyhow!(
                    "private notification lacks market identity"
                ))
            };
        };
        if !is_position {
            return Order(id, value);
        }
        if verify_shard {
            return VerifyPosition(id, value);
        }
        Position(id, value)
    }
}

#[cfg(test)]
impl PrivateStream {
    async fn prepare_collection(
        &self,
        receiver: &mut tokio::sync::mpsc::UnboundedReceiver<ExecutionEvent>,
        requests: &mut tokio::sync::mpsc::UnboundedReceiver<PrivateStreamCommand>,
        refresh_again: &AtomicBool,
        targets: Option<Vec<InstrumentId>>,
        cancellation: CancellationToken,
    ) -> anyhow::Result<PreparedRecovery> {
        self.prepare_from_inbox(
            &mut PrivateInbox::new(receiver),
            requests,
            refresh_again,
            targets,
            cancellation,
        )
        .await
    }

    async fn apply_collected(
        &self,
        receiver: &mut tokio::sync::mpsc::UnboundedReceiver<ExecutionEvent>,
        prepared: PreparedRecovery,
        refresh_again: &AtomicBool,
    ) -> anyhow::Result<RecoveryOutcome> {
        let (_commands, mut requests) = tokio::sync::mpsc::unbounded_channel();
        self.apply_from_inbox(
            &mut PrivateInbox::new(receiver),
            &mut requests,
            prepared,
            refresh_again,
        )
        .await
    }

    async fn check_preparation(
        &self,
        receiver: &mut tokio::sync::mpsc::UnboundedReceiver<ExecutionEvent>,
        notices: &mut RecoveryNotices,
        refresh_again: &AtomicBool,
    ) -> anyhow::Result<()> {
        let (_commands, mut requests) = tokio::sync::mpsc::unbounded_channel();
        self.drain_preparation(
            &mut PrivateInbox::new(receiver),
            &mut requests,
            notices,
            refresh_again,
        )
        .await
    }

    fn observe_recovery(
        &self,
        receiver: &mut tokio::sync::mpsc::UnboundedReceiver<ExecutionEvent>,
    ) -> RecoveryOutcome {
        use futures_util::FutureExt;
        let checked = self
            .check_preparation(
                receiver,
                &mut RecoveryNotices::default(),
                &AtomicBool::new(false),
            )
            .now_or_never()
            .expect("fixture has no position metadata read");
        self.reevaluate();
        match checked {
            Ok(()) if self.ready.load(Ordering::Acquire) => RecoveryOutcome::Complete,
            Ok(()) => RecoveryOutcome::Incomplete(anyhow::anyhow!("admission closed")),
            Err(e) => RecoveryOutcome::Incomplete(e),
        }
    }

    fn test_intake(&self) -> crate::websocket::client::ExecutionIntake {
        let state = self.state.lock().unwrap();
        let intake = ScopedIntake {
            scope: self.config.account_query(),
            account: self.emitter.account_id(),
            instruments: Arc::clone(&self.instrument_ids),
            opening: None,
            definitions: Arc::clone(&self.definitions),
            bindings: state.bindings.clone(),
            registry: Arc::clone(&state.registry),
            ready: Arc::clone(&self.ready),
        };
        Arc::new(move |message| intake.admit(message))
    }

    fn test_admit(&self, message: KalshiWsMessage) -> ExecutionNotice {
        self.test_intake()(message)
    }

    fn test_notice(&self, message: KalshiWsMessage) -> anyhow::Result<bool> {
        let notice = self.test_admit(message);
        assert!(!matches!(notice, ExecutionNotice::VerifyPosition(..)));
        self.consume_notice(&mut self.state.lock().unwrap(), notice, None)
    }
}

#[cfg(test)]
mod tests {
    fn index_fills(snapshot: &KalshiExecutionSnapshot) -> OrderFillIndices {
        let mut index = OrderFillIndices::new();
        for (position, fill) in snapshot.fills.iter().enumerate() {
            index
                .entry(fill.order_id.clone())
                .or_default()
                .push(position);
        }
        index
    }

    #[cfg(not(all(feature = "simulation", madsim)))]
    use nautilus_core::UUID4;
    use nautilus_core::time::get_atomic_clock_realtime;
    #[cfg(not(all(feature = "simulation", madsim)))]
    use nautilus_model::identifiers::ClientOrderId;
    use nautilus_model::{enums::AccountType, types::Currency};
    use rstest::rstest;

    use super::*;
    use crate::config::KalshiDataClientConfig;

    #[rstest]
    #[case::numeric_shard_string("exchange_index", serde_json::json!("3"), false)]
    #[case::wrong_subaccount("subaccount_number", serde_json::json!(2), false)]
    #[case::numeric_trade_id("trade_id", serde_json::json!(123), true)]
    fn ws_fill_intake_rejects_invalid_scope_or_trade_identity(
        #[case] key: &str,
        #[case] value: serde_json::Value,
        #[case] malformed: bool,
    ) {
        let intake = ScopedIntake {
            scope: AccountQuery {
                exchange_index: 3,
                subaccount: 7,
            },
            account: "KALSHI-007".into(),
            instruments: Arc::from([]),
            opening: None,
            definitions: Arc::default(),
            bindings: VenueBindings::default(),
            registry: Arc::new(Mutex::new(FillRegistry::new())),
            ready: Arc::new(AtomicBool::new(true)),
        };
        let mut msg = serde_json::json!({
            "type": "fill", "sid": 1, "msg": {
                "trade_id": "trade-a", "order_id": "venue-a", "market_ticker": "MARKET",
                "exchange_index": 3, "subaccount_number": 7, "ts_ms": 11,
                "count_fp": "0.25", "yes_price_dollars": "0.59", "fee_cost": "0.0001",
                "book_side": "bid", "outcome_side": "yes", "is_taker": false,
            },
        });
        msg["msg"][key] = value;
        let admitted = intake.admit(serde_json::from_value(msg).unwrap());
        if malformed {
            assert!(matches!(admitted, ExecutionNotice::Malformed(_)));
        } else {
            assert!(matches!(admitted, ExecutionNotice::Ignored));
        }
        assert!(intake.registry.lock().unwrap().notices().is_empty());
    }

    #[rstest]
    fn external_cancel_keeps_hold_until_fill_evidence_is_resolved() {
        let fixtures: serde_json::Value =
            serde_json::from_str(include_str!("../../test_data/rest_responses.json")).unwrap();
        let mut order = fixtures["order"]["order"].clone();
        order["status"] = "canceled".into();
        order["fill_count_fp"] = "0.00".into();
        order["remaining_count_fp"] = "0.00".into();
        let snapshot = KalshiExecutionSnapshot {
            orders: vec![serde_json::from_value(order).unwrap()],
            fills: Vec::new(),
            positions: Vec::new(),
            positions_settled: Vec::new(),
            cutoff: serde_json::from_value(fixtures["cutoff"].clone()).unwrap(),
            lookback_start: None,
            ts_init: UnixNanos::default(),
        };
        let mut state = PrivateState::new();
        let hold = Decimal::new(12, 2);
        let total = Decimal::new(10001, 4);
        state
            .ledger
            .install_reservations(HashMap::from([(
                ReservationId::Venue("order-a".into()),
                hold,
            )]))
            .unwrap();
        super::super::account::fixtures::seed_total(&mut state.ledger, total, UnixNanos::default())
            .unwrap();
        let registry = Arc::clone(&state.registry);
        let install = |state: &mut PrivateState, notices_covered| {
            let actual = installed_reservations(
                state,
                &HashMap::new(),
                &snapshot,
                &registry.lock().unwrap(),
                notices_covered,
            )
            .unwrap();
            state.ledger.install_reservations(actual).unwrap();
            state.ledger.balance().unwrap()
        };

        assert_eq!(install(&mut state, false).free.as_decimal(), total - hold);

        let fill = &fixtures["fills"]["fills"][0];
        registry.lock().unwrap().retain_rest(
            fill["fill_id"].as_str().unwrap(),
            fill["trade_id"].as_str().unwrap(),
            fill["ticker"].as_str().unwrap(),
            fill["order_id"].as_str().unwrap(),
            UnixNanos::from(1),
            None,
        );
        assert_eq!(install(&mut state, true).free.as_decimal(), total - hold);

        *registry.lock().unwrap() = FillRegistry::new();
        assert_eq!(install(&mut state, true).free.as_decimal(), total);
    }

    #[tokio::test]
    async fn refresh_requests_coalesce_only_the_queued_burst() {
        let (sender, mut requests) = tokio::sync::mpsc::unbounded_channel();
        sender.send(PrivateStreamCommand::AccountObserved).unwrap();
        assert_eq!(PrivateStreamCommand::next_refresh(&mut requests).await, Some(false));
        for _ in 0..8 {
            sender.send(PrivateStreamCommand::Refresh).unwrap();
            sender.send(PrivateStreamCommand::Application).unwrap();
        }
        assert_eq!(PrivateStreamCommand::next_refresh(&mut requests).await, Some(true));
        assert!(requests.is_empty());
        sender.send(PrivateStreamCommand::Refresh).unwrap();
        drop(sender);
        assert_eq!(PrivateStreamCommand::next_refresh(&mut requests).await, Some(true));
        assert_eq!(PrivateStreamCommand::next_refresh(&mut requests).await, None);
    }

    #[rstest]
    #[case(Some(serde_json::json!(7)), false, true)]
    #[case(Some(serde_json::json!(0)), true, false)]
    #[case(Some(serde_json::json!(-1)), false, false)]
    #[case(Some(serde_json::Value::Null), false, false)]
    #[case(Some(serde_json::json!("7")), false, false)]
    #[case(None, false, false)]
    fn account_notices_require_matching_identity(
        #[case] identity: Option<serde_json::Value>,
        #[case] expected_primary: bool,
        #[case] expected_numbered: bool,
        #[values(0, 7)] subaccount: u32,
    ) {
        let fixtures: serde_json::Value =
            serde_json::from_str(include_str!("../../test_data/websocket_messages.json")).unwrap();

        let mut worker = stream(&KalshiDataClientConfig::default());
        worker.config.subaccount = subaccount;
        worker.config.exchange_index = 3;
        for key in ["fill", "position_notice", "order_native"] {
            for field in ["subaccount", "subaccount_number"] {
                let mut raw = fixtures[key].clone();
                let payload = raw["msg"].as_object_mut().unwrap();
                payload.remove("subaccount");
                payload.remove("subaccount_number");
                payload.insert("exchange_index".into(), 3.into());
                if key == "order_native" {
                    payload.insert("ticker".into(), "MARKET-A".into());
                } else if key == "fill" {
                    payload.insert("trade_id".into(), format!("identity-{field}").into());
                }
                if let Some(value) = &identity {
                    payload.insert(field.into(), value.clone());
                }

                let message: KalshiWsMessage = serde_json::from_value(raw).unwrap();
                assert_eq!(
                    !matches!(worker.test_admit(message.clone()), ExecutionNotice::Ignored),
                    if subaccount == 0 {
                        expected_primary
                    } else {
                        expected_numbered
                    },
                    "{key} {field}"
                );
                worker.config.exchange_index = 1;
                assert!(matches!(
                    worker.test_admit(message),
                    ExecutionNotice::Ignored
                ));
                worker.config.exchange_index = 3;
            }
        }
    }

    fn scoped_order(worker: &PrivateStream) -> nautilus_model::orders::OrderAny {
        use nautilus_model::{
            enums::OrderType,
            events::{OrderAccepted, OrderEventAny},
            orders::builder::OrderTestBuilder,
        };
        let mut order = OrderTestBuilder::new(OrderType::Limit)
            .instrument_id(parse_instrument_id("MARKET-A").unwrap())
            .client_order_id("local-order".into())
            .quantity(nautilus_model::types::Quantity::from("1.00"))
            .price(nautilus_model::types::Price::from("0.600000"))
            .build();
        order
            .apply(OrderEventAny::Accepted(OrderAccepted::new(
                order.trader_id(),
                order.strategy_id(),
                order.instrument_id(),
                order.client_order_id(),
                "current-order".into(),
                worker.emitter.account_id(),
                nautilus_core::UUID4::new(),
                UnixNanos::from(1),
                UnixNanos::from(1),
                false,
            )))
            .unwrap();
        order
    }

    #[rstest]
    fn ws_account_omission_requires_current_order_identity() {
        use nautilus_common::cache::Cache;
        use nautilus_model::identifiers::ClientId;
        use serde_json::json;

        use super::super::KalshiExecutionClient;

        for account in [0, 7] {
            let mut worker = stream(&KalshiDataClientConfig::default());
            worker.config.subaccount = account;
            worker.config.exchange_index = 3;
            let order = scoped_order(&worker);
            let client = ClientId::from("KALSHI");
            let local = worker.emitter.account_id();
            let id = order.client_order_id();
            let bindings = worker.state.lock().unwrap().bindings.clone();
            let mut cache = Cache::default();
            cache
                .add_order(order.clone(), None, Some(client), false)
                .unwrap();
            cache
                .index_venue_order_id(&id, &"old-order".into())
                .unwrap();

            for (kind, ticker) in [("user_order", "ticker"), ("fill", "market_ticker")] {
                let mut frame = json!({"type": kind, "sid": 1, "msg": {
                    (ticker): "MARKET-A", "exchange_index": 3, "order_id": "current-order",
                    "client_order_id": "local-order", "trade_id": format!("{kind}-one"),
                    "book_side": "bid", "outcome_side": "yes", "status": "resting",
                    "fill_count_fp": "0.00", "remaining_count_fp": "1.00", "yes_price_dollars": "0.600000",
                }});
                let classify = |raw| worker.test_admit(serde_json::from_value(raw).unwrap());
                bindings.revoke(id);
                assert!(matches!(classify(frame.clone()), ExecutionNotice::Ignored));
                for (route, owner) in [
                    (ClientId::from("OTHER"), local),
                    (client, "KALSHI-999".into()),
                ] {
                    KalshiExecutionClient::refresh_binding(
                        &bindings,
                        Some(&cache),
                        route,
                        owner,
                        id,
                    );
                    assert!(matches!(classify(frame.clone()), ExecutionNotice::Ignored));
                }
                KalshiExecutionClient::refresh_binding(&bindings, Some(&cache), client, local, id);
                for (field, foreign) in [
                    (ticker, "MARKET-B"),
                    ("client_order_id", "foreign-client"),
                    ("order_id", "old-order"),
                ] {
                    let mut other = frame.clone();
                    other["msg"][field] = foreign.into();
                    assert!(matches!(classify(other), ExecutionNotice::Ignored));
                }
                assert!(matches!(
                    classify(frame.clone()),
                    ExecutionNotice::Order(..) | ExecutionNotice::Fill(..)
                ));
                frame["msg"]
                    .as_object_mut()
                    .unwrap()
                    .remove("client_order_id");
                frame["msg"]["trade_id"] = format!("{kind}-two").into();
                let admitted = classify(frame);
                assert!(matches!(
                    admitted,
                    ExecutionNotice::Order(..) | ExecutionNotice::Fill(..)
                ));
                assert!(
                    worker
                        .consume_notice(
                            &mut worker.state.lock().unwrap(),
                            admitted,
                            Some(&mut RecoveryNotices::default()),
                        )
                        .unwrap()
                );
            }
            let position = json!({"type":"market_position", "sid":1, "msg":{
                "market_ticker":"MARKET-A", "exchange_index":3, "order_id":"current-order"
            }});
            assert!(matches!(
                worker.test_admit(serde_json::from_value(position).unwrap()),
                ExecutionNotice::Ignored
            ));
        }
    }

    #[cfg(not(all(feature = "simulation", madsim)))]
    #[tokio::test]
    async fn ws_explicit_scope_mismatch_overrides_local_identity() {
        use serde_json::json;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let transport = KalshiDataClientConfig {
            base_url_http: Some(format!("http://{}", listener.local_addr().unwrap()).into()),
            ..Default::default()
        };
        let mut market: serde_json::Value =
            serde_json::from_str(include_str!("../../test_data/instruments.json")).unwrap();
        market = market["definitions"]["live"]["market"].clone();
        market["exchange_index"] = 2.into();
        let call = Arc::new(Mutex::new(Vec::new()));
        let server = tokio::spawn(serve_recovery(listener, Arc::clone(&call), move |_| {
            (200, json!({"market": market}))
        }));
        let mut worker = stream(&transport);
        worker.config.exchange_index = 3;
        worker.config.subaccount = 7;
        let order = scoped_order(&worker);
        let id = order.instrument_id();
        worker.instrument_ids = Arc::from([id]);
        worker.state.lock().unwrap().bindings.install(
            "current-order".into(),
            &order,
            Some(worker.emitter.account_id()),
        );
        worker.ready.store(true, Ordering::Release);
        let session = worker.state.lock().unwrap().session.clone();
        let frame = json!({"type":"user_order", "sid":1, "msg":{
            "ticker":"MARKET-A", "exchange_index":3, "order_id":"current-order",
            "client_order_id":"local-order", "subaccount":7, "subaccount_number":7,
        }});
        for (field, value) in [
            ("subaccount", json!(0)),
            ("subaccount_number", json!(6)),
            ("subaccount", json!(null)),
            ("subaccount", json!(-1)),
            ("subaccount", json!("7")),
            ("subaccount", json!(64)),
            ("exchange_index", json!(2)),
            ("exchange_index", json!("3")),
            ("ticker", json!("PREVIOUS")),
        ] {
            let mut wrong = frame.clone();
            wrong["msg"][field] = value;
            let notice = worker.test_admit(serde_json::from_value(wrong).unwrap());
            assert!(matches!(notice, ExecutionNotice::Ignored));
            assert!(!worker.notice(notice, None).await.unwrap());
        }
        let unrelated = json!({"type":"subscribed", "id":1, "msg":{"channel":"fill", "sid":1}});
        assert!(matches!(
            worker.test_admit(serde_json::from_value(unrelated).unwrap()),
            ExecutionNotice::Ignored
        ));
        assert!(matches!(
            worker.test_admit(serde_json::from_value(frame).unwrap()),
            ExecutionNotice::Order(..)
        ));
        worker.instrument_ids = Arc::from([]);
        let fixture: serde_json::Value =
            serde_json::from_str(include_str!("../../test_data/instruments.json")).unwrap();
        let position = json!({"type":"market_position","sid":1,"msg":{
            "market_ticker":fixture["definitions"]["live"]["market"]["ticker"],"subaccount":7
        }});
        let notice = worker.test_admit(serde_json::from_value(position).unwrap());
        assert!(matches!(notice, ExecutionNotice::VerifyPosition(..)));
        assert!(!worker.notice(notice, None).await.unwrap());
        assert_eq!(call.lock().unwrap().len(), 1);
        assert!(worker.ready.load(Ordering::Acquire));
        let state = worker.state.lock().unwrap();
        assert_eq!(state.session, session);
        assert!(state.recovery_targets().is_empty());
        assert!(state.registry.lock().unwrap().notices().is_empty());
        server.abort();
    }

    #[rstest]
    #[case::ordinary(false, 1, false, 32290)]
    #[case::preparation(true, 1, false, 32292)]
    #[case::ordinary_at_capacity(false, 16, false, 32294)]
    #[case::preparation_at_capacity(true, 16, false, 32296)]
    #[case::preparation_overflow(true, 17, false, 32298)]
    #[case::preparation_burst(true, 40, false, 32300)]
    #[case::cancel_at_capacity(false, 16, true, 32302)]
    #[cfg_attr(all(feature = "simulation", madsim), madsim::test)]
    #[cfg_attr(not(all(feature = "simulation", madsim)), tokio::test)]
    async fn private_receiver_consumes_fill_during_position_shard_read(
        #[case] preparing: bool,
        #[case] count: usize,
        #[case] cancel_held: bool,
        #[case] port: u16,
    ) {
        use nautilus_network::dst::{net::TcpListener, task};
        use serde_json::json;
        use tokio::{
            io::{AsyncReadExt, AsyncWriteExt},
            sync::oneshot,
        };

        let port = if cfg!(all(feature = "simulation", madsim)) {
            port
        } else {
            0
        };
        let address = std::net::SocketAddr::from(([127, 0, 0, 1], port));
        let listener = TcpListener::bind(address).await.unwrap();
        #[cfg(not(all(feature = "simulation", madsim)))]
        let address = listener.local_addr().unwrap();
        let transport = KalshiDataClientConfig {
            base_url_http: Some(format!("http://{address}").into()),
            ..Default::default()
        };
        let mut stream = stream(&transport);
        stream.config.exchange_index = 3;

        let fixtures: serde_json::Value =
            serde_json::from_str(include_str!("../../test_data/instruments.json")).unwrap();
        let mut market = fixtures["definitions"]["live"]["market"].clone();
        market["exchange_index"] = 3.into();
        let instrument = parse_instrument_id(market["ticker"].as_str().unwrap()).unwrap();
        let ticker = instrument.symbol.as_str();
        let (arrived, outstanding) = oneshot::channel();
        let (release, blocked) = oneshot::channel();
        let (served, mut responses) = tokio::sync::mpsc::unbounded_channel();
        let held_ticker = ticker.to_owned();
        let server = task::spawn(async move {
            let mut first = Some((arrived, blocked));
            loop {
                let (mut socket, _) = listener.accept().await.unwrap();
                let gate = first.take();
                let mut market = market.clone();
                let served = served.clone();
                let held_ticker = held_ticker.clone();
                task::spawn(async move {
                    let mut request = Vec::new();
                    while !request.ends_with(b"\r\n\r\n") {
                        request.push(socket.read_u8().await.unwrap());
                    }
                    let request = String::from_utf8(request).unwrap();
                    let requested = request.split_whitespace().nth(1).unwrap();
                    let requested = requested.strip_prefix("/markets/").unwrap();
                    market["ticker"] = requested.into();
                    if let Some((arrived, blocked)) = gate {
                        assert_eq!(requested, held_ticker);
                        arrived.send(()).unwrap();
                        if blocked.await.is_err() {
                            return;
                        }
                    } else {
                        market["exchange_index"] = 2.into();
                    }
                    let body = json!({"market": market}).to_string();
                    let response = format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len(),
                    );
                    socket.write_all(response.as_bytes()).await.unwrap();
                    socket.flush().await.unwrap();
                    served.send(requested.to_owned()).unwrap();
                });
            }
        });

        let mut position: serde_json::Value =
            serde_json::from_str(include_str!("../../test_data/websocket_messages.json")).unwrap();
        position = position["position_refreshed"].take();
        position["msg"]["market_ticker"] = ticker.into();
        position["msg"]["subaccount"] = 0.into();
        position["msg"]
            .as_object_mut()
            .unwrap()
            .remove("exchange_index");
        let intake = stream.test_intake();
        let position_for = |ticker: &str| {
            let mut row = position.clone();
            row["msg"]["market_ticker"] = ticker.into();
            let notice = intake(serde_json::from_value(row).unwrap());
            assert!(matches!(notice, ExecutionNotice::VerifyPosition(..)));
            ExecutionEvent::Notice(notice)
        };

        let state = Arc::clone(&stream.state);
        let ready = Arc::clone(&stream.ready);
        let cancellation = CancellationToken::new();
        let (sender, mut receiver) = tokio::sync::mpsc::unbounded_channel();
        let (commands, requests) = tokio::sync::mpsc::unbounded_channel();
        let (startup, _initialized) = oneshot::channel();
        sender.send(position_for(ticker)).unwrap();
        let cancelled = cancellation.clone();
        let worker = task::spawn(async move {
            if preparing {
                stream
                    .check_preparation(
                        &mut receiver,
                        &mut RecoveryNotices::default(),
                        &AtomicBool::new(false),
                    )
                    .await
            } else {
                stream.run(receiver, requests, cancelled, startup).await;
                Ok(())
            }
        });

        time::timeout(Duration::from_secs(3), outstanding)
            .await
            .unwrap()
            .unwrap();
        ready.store(true, Ordering::Release);
        let session = state.lock().unwrap().session.clone();
        for index in 1..count {
            sender
                .send(position_for(&format!("SCOPE-{index}")))
                .unwrap();
        }
        let fill = |trade: serde_json::Value| {
            intake(
                serde_json::from_value(json!({
                    "type": "fill", "sid": 1, "msg": {
                        "market_ticker": ticker, "order_id": "held-market-order",
                        "exchange_index": 3, "subaccount": 0, "trade_id": trade,
                    },
                }))
                .unwrap(),
            )
        };
        let malformed = fill(serde_json::Value::Null);
        assert!(matches!(malformed, ExecutionNotice::Malformed(_)));
        let valid = fill(json!("held-market-fill"));
        let trade = TradeId::from("held-market-fill");
        assert!(matches!(valid, ExecutionNotice::Fill(..)));
        assert_eq!(
            state.lock().unwrap().registry.lock().unwrap().notices()[&trade].sequence,
            0
        );
        sender.send(ExecutionEvent::Notice(malformed)).unwrap();
        sender.send(ExecutionEvent::Notice(valid)).unwrap();

        time::timeout(Duration::from_secs(1), async {
            loop {
                let consumed =
                    state.lock().unwrap().registry.lock().unwrap().notices()[&trade].sequence;
                if consumed != 0 {
                    break;
                }
                time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("valid fill was not consumed before releasing market verification");
        assert_ne!(state.lock().unwrap().session, session);
        assert!(!ready.load(Ordering::Acquire));
        let mut expected: HashSet<_> = (1..count.min(MAX_POSITION_READS))
            .map(|index| format!("SCOPE-{index}"))
            .collect();
        time::timeout(Duration::from_secs(8), async {
            while !expected.is_empty() {
                let response = responses.recv().await.unwrap();
                assert!(
                    expected.remove(&response),
                    "unexpected position read {response}"
                );
            }
        })
        .await
        .unwrap_or_else(|_| panic!("admitted position reads did not finish: {expected:?}"));
        if cancel_held {
            cancellation.cancel();
            time::timeout(Duration::from_secs(1), worker)
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            assert!(state.lock().unwrap().notices_positions.is_empty());
            server.abort();
            return;
        }
        release.send(()).unwrap();
        assert_eq!(responses.recv().await.unwrap(), ticker);

        if preparing {
            let failure = worker.await.unwrap().unwrap_err();
            if count > MAX_POSITION_READS {
                let overflow = failure.downcast_ref::<PositionScopeOverflow>().unwrap();
                assert_eq!(overflow.0.symbol.as_str(), "SCOPE-16");
                assert!(failure.to_string().contains("limit 16"));
                assert!(responses.try_recv().is_err());
            } else {
                assert_eq!(
                    failure.to_string(),
                    "private fill notification lacks stable identity"
                );
            }
            assert!(state.lock().unwrap().notices_positions.is_empty());
            server.abort();
            return;
        }

        // The old position must not regain authority after the fill rotated the session.
        // A later notification with explicit shard authority can still be consumed.
        let later = fill(json!("after-market-read"));
        let later_trade = TradeId::from("after-market-read");
        sender.send(ExecutionEvent::Notice(later)).unwrap();
        time::timeout(Duration::from_secs(1), async {
            loop {
                let consumed =
                    state.lock().unwrap().registry.lock().unwrap().notices()[&later_trade].sequence;
                if consumed != 0 {
                    break;
                }
                time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("receiver stalled after market verification");
        cancellation.cancel();
        worker.await.unwrap().unwrap();
        drop(commands);
        server.abort();
        assert!(
            !state
                .lock()
                .unwrap()
                .notices_positions
                .contains_key(&instrument)
        );
    }

    #[cfg_attr(all(feature = "simulation", madsim), madsim::test)]
    #[cfg_attr(not(all(feature = "simulation", madsim)), tokio::test)]
    async fn malformed_notice_keeps_snapshot_read_and_both_diagnostics() {
        check_failed_snapshot_diagnostics(false, 32291).await;
    }

    #[cfg_attr(all(feature = "simulation", madsim), madsim::test)]
    #[cfg_attr(not(all(feature = "simulation", madsim)), tokio::test)]
    async fn scope_overflow_keeps_snapshot_read_and_requires_full_recovery() {
        check_failed_snapshot_diagnostics(true, 32301).await;
    }

    async fn check_failed_snapshot_diagnostics(overflow: bool, port: u16) {
        use nautilus_network::dst::{net::TcpListener, task};
        use serde_json::json;
        use tokio::{
            io::{AsyncReadExt, AsyncWriteExt},
            sync::oneshot,
        };

        let port = if cfg!(all(feature = "simulation", madsim)) {
            port
        } else {
            0
        };
        let address = std::net::SocketAddr::from(([127, 0, 0, 1], port));
        let listener = TcpListener::bind(address).await.unwrap();
        #[cfg(not(all(feature = "simulation", madsim)))]
        let address = listener.local_addr().unwrap();
        let transport = KalshiDataClientConfig {
            base_url_http: Some(format!("http://{address}").into()),
            ..Default::default()
        };
        let stream = stream(&transport);
        let (arrived, outstanding) = oneshot::channel();
        let (release, blocked) = oneshot::channel();
        let mut server = task::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            while !request.ends_with(b"\r\n\r\n") {
                request.push(socket.read_u8().await.unwrap());
            }
            assert!(
                String::from_utf8(request)
                    .unwrap()
                    .starts_with("GET /historical/cutoff ")
            );
            arrived.send(()).unwrap();
            blocked.await.unwrap();
            let body =
                json!({"code": "forbidden", "message": "snapshot authority refused"}).to_string();
            let response = format!(
                "HTTP/1.1 403 Forbidden\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len(),
            );
            socket.write_all(response.as_bytes()).await.unwrap();
            socket.flush().await.unwrap();
        });

        let (sender, mut receiver) = tokio::sync::mpsc::unbounded_channel();
        let (commands, mut requests) = tokio::sync::mpsc::unbounded_channel();
        let query = stream.config.account_query();
        let refresh = AtomicBool::new(false);
        let mut notices = RecoveryNotices::default();
        let mut inbox = PrivateInbox::new(&mut receiver);
        let (finish_read, held_read) = oneshot::channel();
        if overflow {
            inbox.positions.push_back(Box::pin(async move {
                held_read.await.unwrap();
                ReceivedNotice {
                    notice: ExecutionNotice::Ignored,
                    verified_at: None,
                }
            }));
            for _ in 1..MAX_POSITION_READS {
                inbox.positions.push_back(Box::pin(async {
                    ReceivedNotice {
                        notice: ExecutionNotice::Ignored,
                        verified_at: None,
                    }
                }));
            }
        }
        let read = stream.collect(
            &mut inbox,
            &mut requests,
            &refresh,
            &query,
            &mut notices,
            None,
            (0, 0),
        );
        tokio::pin!(read);
        time::timeout(Duration::from_secs(3), async {
            tokio::select! {
                result = &mut read => panic!("snapshot finished before the peer observed it: {:?}", result.err()),
                result = outstanding => result.unwrap(),
            }

            let trade = TradeId::from("held-snapshot-fill");
            let sequence = || stream.state.lock().unwrap().registry.lock().unwrap().notices()[&trade].sequence;
            if overflow {
                let id = parse_instrument_id("KX-OVERFLOW").unwrap();
                sender.send(ExecutionEvent::Notice(ExecutionNotice::VerifyPosition(id, json!({})))).unwrap();
            }
            for identity in [serde_json::Value::Null, json!(trade.as_str())] {
                let notice = stream.test_admit(serde_json::from_value(json!({
                    "type": "fill", "sid": 1, "msg": {
                        "market_ticker": "KXTEST", "trade_id": identity, "order_id": "snapshot-order",
                        "exchange_index": query.exchange_index, "subaccount": query.subaccount,
                    },
                })).unwrap());
                sender.send(ExecutionEvent::Notice(notice)).unwrap();
            }
            assert_eq!(sequence(), 0);
            if !overflow {
                commands.send(PrivateStreamCommand::Refresh).unwrap();
            }
            tokio::select! {
                result = &mut read => panic!("snapshot finished before release: {:?}", result.err()),
                () = async {
                    while sequence() == 0 || !refresh.load(Ordering::Acquire) {
                        time::sleep(Duration::from_millis(1)).await;
                    }
                } => {}
            }
            assert!(!stream.ready.load(Ordering::Acquire));
            release.send(()).unwrap();
            if overflow {
                tokio::select! {
                    result = &mut read => panic!("collection dropped admitted verifications: {:?}", result.err()),
                    result = &mut server => result.unwrap(),
                }
                finish_read.send(()).unwrap();
            }

            let failure = read.await.err().expect("the held HTTP operation returned 403");
            assert!(failure.is::<crate::http::error::KalshiHttpError>());
            let diagnostic = format!("{failure:#}");
            assert!(diagnostic.contains("403"), "{diagnostic}");
            if overflow {
                let context = failure.downcast_ref::<RecoveryDiagnostic>().unwrap();
                assert_eq!(context.stage, "collection notice");
                assert!(context.error.is::<PositionScopeOverflow>(), "{diagnostic}");
            } else {
                assert!(diagnostic.contains("private fill notification lacks stable identity"), "{diagnostic}");
            }
        }).await.unwrap();
        if !overflow {
            server.await.unwrap();
        }
    }

    #[rstest]
    #[case(ExecutionEvent::Ready {generation: 2})]
    #[case(ExecutionEvent::Error {generation: 2, message: "transport lost".into()})]
    #[tokio::test]
    async fn preparation_epoch_change_invalidates_account_coverage(#[case] event: ExecutionEvent) {
        let stream = stream(&KalshiDataClientConfig::default());
        let state = Arc::clone(&stream.state);
        let ready = Arc::clone(&stream.ready);
        state.lock().unwrap().epoch = Some((1, 2));
        let session = state.lock().unwrap().session.clone();

        let (sender, mut receiver) = tokio::sync::mpsc::unbounded_channel();
        sender.send(event).unwrap();
        let (_commands, mut requests) = tokio::sync::mpsc::unbounded_channel();
        let mut inbox = PrivateInbox::new(&mut receiver);
        let (release, pending) = tokio::sync::oneshot::channel::<ReceivedNotice>();
        inbox
            .positions
            .push_back(Box::pin(async move { pending.await.unwrap() }));
        assert_eq!(
            stream
                .drain_preparation(
                    &mut inbox,
                    &mut requests,
                    &mut RecoveryNotices::default(),
                    &AtomicBool::new(false)
                )
                .await
                .unwrap_err()
                .to_string(),
            "private connection changed during preparation"
        );
        assert!(!ready.load(Ordering::Acquire));
        assert_ne!(state.lock().unwrap().session, session);
        assert_eq!(state.lock().unwrap().epoch, None);
        assert!(release.is_closed());
        assert!(receiver.try_recv().is_err());
    }

    #[tokio::test]
    async fn position_scope_results_apply_in_receive_order_and_keep_newer_evidence() {
        use futures_util::FutureExt;
        use serde_json::json;

        let stream = stream(&KalshiDataClientConfig::default());
        let id = parse_instrument_id("KX-REPEATED").unwrap();
        let (sender, mut receiver) = tokio::sync::mpsc::unbounded_channel();
        let mut inbox = PrivateInbox::new(&mut receiver);
        let basis = Arc::new(PositionVerificationBasis {
            epoch: None,
            session: Mutex::new(stream.state.lock().unwrap().session.clone()),
        });
        let verified = |volume| ReceivedNotice {
            notice: ExecutionNotice::Position(
                id,
                json!({
                    "market_ticker": id.symbol.as_str(), "position_fp": volume, "volume_fp": volume,
                    "realized_pnl_dollars": "0", "fees_paid_dollars": "0",
                }),
            ),
            verified_at: Some(Arc::clone(&basis)),
        };
        let (release, pending) = tokio::sync::oneshot::channel();
        inbox
            .positions
            .push_back(Box::pin(async move { pending.await.unwrap() }));
        let later = verified("2.00");
        inbox.positions.push_back(Box::pin(async { later }));
        assert!(inbox.recv(&stream).now_or_never().is_none());

        let mut newest = verified("3.00");
        newest.verified_at = None;
        sender.send(ExecutionEvent::Notice(newest.notice)).unwrap();
        let PrivateInput::Notice(newest) = inbox.recv(&stream).await else {
            panic!("expected recent position")
        };
        assert!(stream.consume_received(newest, None).unwrap());
        let recent_session = stream.state.lock().unwrap().session.clone();
        let released = release.send(verified("1.00"));
        assert!(released.is_ok());
        for expected in ["1.00", "2.00"] {
            let PrivateInput::Notice(received) = inbox.recv(&stream).await else {
                panic!("expected admitted position")
            };
            assert!(
                matches!(&received.notice, ExecutionNotice::Position(_, value) if value["volume_fp"] == expected)
            );
            assert!(stream.consume_received(received, None).is_err());
        }
        let state = stream.state.lock().unwrap();
        assert_eq!(state.session, recent_session);
        assert_eq!(state.recovery_targets(), vec![id]);
    }

    #[rstest]
    #[case::distinct("KX-POSITION-B", "0.00", 32310)]
    #[case::repeated("KX-POSITION-A", "0.00", 32312)]
    #[case::malformed_then_corrected("KX-POSITION-A", "malformed", 32313)]
    #[cfg_attr(all(feature = "simulation", madsim), madsim::test)]
    #[cfg_attr(not(all(feature = "simulation", madsim)), tokio::test)]
    async fn verified_siblings_recover_in_receive_order(
        #[case] later_ticker: &str,
        #[case] first_fees: &str,
        #[case] port: u16,
    ) {
        use futures_util::FutureExt;
        use nautilus_common::{
            cache::Cache,
            messages::{ExecutionEvent as EngineEvent, execution::ExecutionReport},
        };
        use nautilus_model::accounts::AccountAny;
        use nautilus_network::dst::{net::TcpListener, task};
        use serde_json::{Value, json};
        use tokio::{
            io::{AsyncReadExt, AsyncWriteExt},
            sync::oneshot,
        };

        let first_ticker = "KX-POSITION-A";
        let ids = [first_ticker, later_ticker].map(|ticker| parse_instrument_id(ticker).unwrap());
        let expected_scope = HashSet::from(ids);
        let port = if cfg!(all(feature = "simulation", madsim)) {
            port
        } else {
            0
        };
        let address = std::net::SocketAddr::from(([127, 0, 0, 1], port));
        let http = TcpListener::bind(address).await.unwrap();
        #[cfg(not(all(feature = "simulation", madsim)))]
        let address = http.local_addr().unwrap();
        let transport = KalshiDataClientConfig {
            api_key_id: Some(format!("position-verification-test-{}", address.port()).into()),
            private_key: Some(keys::rsa_pkcs8().into()),
            base_url_http: Some(format!("http://{address}").into()),
            ..Default::default()
        };
        let mut stream = stream(&transport);
        stream.config.exchange_index = 3;
        stream.http = KalshiHttpClient::new_authenticated(&transport).unwrap();
        let (output, mut events) = tokio::sync::mpsc::unbounded_channel();
        stream.emitter.set_sender(output);
        super::super::account::fixtures::seed_total(
            &mut stream.state.lock().unwrap().ledger,
            Decimal::from(100),
            get_atomic_clock_realtime().get_time_ns(),
        )
        .unwrap();

        let fixtures: Value =
            serde_json::from_str(include_str!("../../test_data/rest_responses.json")).unwrap();
        let definitions: Value =
            serde_json::from_str(include_str!("../../test_data/instruments.json")).unwrap();
        let mut market = definitions["definitions"]["live"]["market"].clone();
        market["exchange_index"] = 3.into();
        let mut event = definitions["definitions"]["live"]["event"].clone();
        event["exchange_index"] = 3.into();
        let event = serde_json::from_value(event).unwrap();
        let (first_requested, outstanding) = oneshot::channel();
        let (release, hold) = oneshot::channel();
        let authoritative = Arc::new(AtomicBool::new(false));
        let current = Arc::clone(&authoritative);
        let later_ticker = ids[1].symbol.inner().as_str();
        let market_template = market.clone();
        let server = task::spawn(async move {
            let mut first = Some((first_requested, hold));
            loop {
                let (mut socket, _) = http.accept().await.unwrap();
                let mut request = Vec::new();
                while !request.ends_with(b"\r\n\r\n") {
                    request.push(socket.read_u8().await.unwrap());
                }
                let target = std::str::from_utf8(&request)
                    .unwrap()
                    .split_ascii_whitespace()
                    .nth(1)
                    .unwrap();
                let mut hold = None;
                let response = match target.split('?').next().unwrap() {
                    "/account/limits" => fixtures["limits"].clone(),
                    "/account/endpoint_costs" => fixtures["costs"].clone(),
                    "/historical/cutoff" => fixtures["cutoff"].clone(),
                    "/portfolio/orders" | "/historical/orders" => fixtures["empty_orders"].clone(),
                    "/portfolio/fills" | "/historical/fills" => fixtures["empty_fills"].clone(),
                    "/portfolio/positions" if !target.contains("settlement_status=settled") => {
                        let ticker = target
                            .split(['?', '&'])
                            .find_map(|part| part.strip_prefix("ticker="))
                            .unwrap();
                        assert!(ticker == first_ticker || ticker == later_ticker);
                        let current = current.load(Ordering::Acquire);
                        let mut response = fixtures["empty_positions"].clone();
                        if ticker == first_ticker || current {
                            let mut row = fixtures["positions"]["market_positions"][0].clone();
                            row["ticker"] = ticker.into();
                            for field in [
                                "position_fp",
                                "fees_paid_dollars",
                                "market_exposure_dollars",
                            ] {
                                row[field] = "0.00".into();
                            }
                            row["realized_pnl_dollars"] = if ticker == later_ticker && current {
                                "0.22"
                            } else {
                                "0.11"
                            }
                            .into();
                            response["market_positions"] = json!([row]);
                        }
                        response
                    }
                    "/portfolio/positions" | "/historical/positions" => {
                        fixtures["empty_positions"].clone()
                    }
                    path if path.starts_with("/markets/") => {
                        let ticker = path.strip_prefix("/markets/").unwrap();
                        assert!(ticker == first_ticker || ticker == later_ticker);
                        hold = first.take();
                        let mut market = market_template.clone();
                        market["ticker"] = ticker.into();
                        json!({"market": market})
                    }
                    _ => panic!("unexpected request {target}"),
                }
                .to_string();
                task::spawn(async move {
                    if let Some((arrived, hold)) = hold {
                        arrived.send(()).unwrap();
                        hold.await.unwrap();
                    }
                    let reply = format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{response}",
                        response.len()
                    );
                    socket.write_all(reply.as_bytes()).await.unwrap();
                    socket.flush().await.unwrap();
                });
            }
        });

        let (_sender, mut receiver) = tokio::sync::mpsc::unbounded_channel();
        let mut inbox = PrivateInbox::new(&mut receiver);
        let (_commands, mut requests) = tokio::sync::mpsc::unbounded_channel();
        let refresh = AtomicBool::new(false);
        let position = |id: InstrumentId, pnl: &str| {
            json!({
                "market_ticker": id.symbol.as_str(), "subaccount": 0, "position_fp": "0.00",
                "volume_fp": "0.00", "realized_pnl_dollars": pnl, "fees_paid_dollars": "0.00",
            })
        };
        time::timeout(Duration::from_secs(10), async {
            let mut first_position = position(ids[0], "0.11");
            first_position["fees_paid_dollars"] = first_fees.into();
            inbox.positions.push_back(stream.verify_position(
                ids[0],
                first_position,
                &mut inbox.position_basis,
            ));
            tokio::select! {
                biased;
                _ = inbox.recv(&stream) => panic!("the first verification was held"),
                result = outstanding => result.unwrap(),
            }
            let (finished, completed) = oneshot::channel();
            inbox.positions.push_back(Box::pin(
                stream
                    .verify_position(ids[1], position(ids[1], "0.22"), &mut inbox.position_basis)
                    .inspect(|_| finished.send(()).unwrap()),
            ));
            tokio::select! {
                biased;
                _ = inbox.recv(&stream) => panic!("the second verification overtook the first"),
                result = completed => result.unwrap(),
            }
            release.send(()).unwrap();
            let mut notices = RecoveryNotices::default();
            let result = stream
                .drain_preparation(&mut inbox, &mut requests, &mut notices, &refresh)
                .await;
            if first_fees == "malformed" {
                assert_eq!(
                    result.unwrap_err().to_string(),
                    "invalid fixed-point string"
                );
            } else {
                result.unwrap();
            }
            assert_eq!(notices.positions, expected_scope);
            assert!(!stream.ready.load(Ordering::Acquire));

            for id in &expected_scope {
                market["ticker"] = id.symbol.as_str().into();
                let definition = crate::http::parse::parse_instrument(
                    &serde_json::from_value(market.clone()).unwrap(),
                    &event,
                    UnixNanos::default(),
                )
                .unwrap();
                stream.definitions.write().unwrap().insert(*id, definition);
            }
            for current in [false, true] {
                authoritative.store(current, Ordering::Release);
                let scope = stream.recovery_scope().unwrap();
                assert_eq!(
                    scope.iter().copied().collect::<HashSet<_>>(),
                    expected_scope
                );
                let (cutoff, start, tracked) = {
                    let mut state = stream.state.lock().unwrap();
                    (
                        state.begin_recovery(),
                        state.start,
                        state.recovery_targets(),
                    )
                };
                let (snapshot, _, missing_parents) = collect_recovery_snapshot(
                    &stream.http,
                    &stream.config.account_query(),
                    start,
                    &tracked,
                    &[],
                    &HashMap::new(),
                    None,
                    &[],
                    Some(&scope),
                )
                .await
                .unwrap();
                assert!(missing_parents.is_empty());
                let epoch = (1, 1);
                let prepared = PreparedRecovery {
                    epoch,
                    started_at: snapshot.ts_init,
                    snapshot,
                    notices_cutoff: cutoff,
                    notices: RecoveryNotices::default(),
                    settlements: Vec::new(),
                    plans: Vec::new(),
                    missing_parents,
                    missing_details: Vec::new(),
                    disputed_counterpart: false,
                    holds: HashMap::new(),
                    captured_guards: Vec::new(),
                    objection_cutoff: 0,
                    retries: HashSet::new(),
                    targets: Some(scope),
                    cancellation: CancellationToken::new(),
                };
                let outcome = stream
                    .apply_snapshot(&mut stream.state.lock().unwrap(), prepared, &|| Some(epoch))
                    .unwrap();
                let RecoveryOutcome::Incomplete(reason) = outcome else {
                    panic!("recovery admitted before the account observation");
                };
                let expected_reason = if current {
                    "execution admission pending"
                } else if first_ticker == later_ticker {
                    "REST position does not yet cover notified economics"
                } else {
                    "REST recovery lacks a notified position"
                };
                assert_eq!(reason.to_string(), expected_reason);
                assert!(!stream.ready.load(Ordering::Acquire));

                let mut account = None;
                let mut recovered = HashSet::new();
                while let Ok(event) = events.try_recv() {
                    match event {
                        EngineEvent::Account(mark) => account = Some(mark),
                        EngineEvent::Report(ExecutionReport::Position(row)) => {
                            assert_eq!(row.signed_decimal_qty, Decimal::ZERO);
                            recovered.insert(row.instrument_id);
                        }
                        other => panic!("unexpected recovery event {other:?}"),
                    }
                }
                let account = account.unwrap();
                let mut cache = Cache::default();
                cache
                    .add_account(AccountAny::from(account.clone()))
                    .unwrap();
                let mut state = stream.state.lock().unwrap();
                observe_delivered_account(&mut state, &cache, &account);
                state.reevaluate(Some(epoch), &stream.ready);
                drop(state);
                assert_eq!(stream.ready.load(Ordering::Acquire), current);
                if current {
                    assert_eq!(recovered, expected_scope);
                    assert!(stream.recovery_scope().is_none());
                }
            }
        })
        .await
        .unwrap();
        server.abort();
    }

    #[rstest]
    #[tokio::test]
    async fn failed_preparation_drains_queued_order_notices() {
        let mut private = stream(&KalshiDataClientConfig::default());
        private.config.exchange_index = 3;
        let fixtures: serde_json::Value =
            serde_json::from_str(include_str!("../../test_data/rest_responses.json")).unwrap();
        let mut order = fixtures["order"]["order"].clone();
        order["subaccount"] = 0.into();
        order["exchange_index"] = 3.into();
        let message = serde_json::from_value(serde_json::json!({
            "type": "user_order",
            "sid": 1,
            "msg": order.clone(),
        }))
        .unwrap();
        let (sender, mut receiver) = tokio::sync::mpsc::unbounded_channel();
        let partial = serde_json::from_value(serde_json::json!({
            "type": "user_order",
            "sid": 1,
            "msg": {
                "order_id": "partial-order", "ticker": order["ticker"],
                "fill_count_fp": "0.00", "exchange_index": 3, "subaccount": 0,
            },
        }))
        .unwrap();
        sender
            .send(ExecutionEvent::Notice(private.test_admit(partial)))
            .unwrap();

        sender
            .send(ExecutionEvent::Notice(private.test_admit(message)))
            .unwrap();

        let snapshot = KalshiExecutionSnapshot {
            orders: Vec::new(),
            fills: Vec::new(),
            positions: Vec::new(),
            positions_settled: Vec::new(),
            cutoff: serde_json::from_value(fixtures["cutoff"].clone()).unwrap(),
            lookback_start: None,
            ts_init: UnixNanos::from(543),
        };

        let mut notices = RecoveryNotices::default();

        let drained = private
            .check_preparation(&mut receiver, &mut notices, &AtomicBool::new(false))
            .await;
        let drain_failure = drained.as_ref().unwrap_err().to_string();
        let failure = retain_diagnostic::<()>(
            Err(RecoveryContextError::Order.into()),
            drained,
            "preparation drain",
        )
        .unwrap_err();
        assert!(failure.is::<RecoveryContextError>());
        assert!(format!("{failure:#}").contains(&drain_failure));
        private
            .confirm_orders_after_failed_preparation(&snapshot, (0, 0), &[], &[])
            .unwrap();

        assert!(receiver.is_empty());
        assert!(!private.ready.load(Ordering::Acquire));
        assert_eq!(
            private
                .state
                .lock()
                .unwrap()
                .check_notices(&snapshot, &[], &notices, u64::MAX)
                .unwrap_err()
                .to_string(),
            "REST recovery lacks a notified order",
        );
    }

    fn observe_delivered_account(
        state: &mut PrivateState,
        cache: &nautilus_common::cache::Cache,
        account: &nautilus_model::events::AccountState,
    ) {
        let session = {
            let mut barrier = state.barrier.lock().unwrap();
            let registry = state.registry.lock().unwrap();
            barrier.observe(cache, account.account_id, &registry.open_fill_instruments(), state.due_cash_event())
        };
        state.note_owner_account(session.as_deref(), account);
    }

    fn stream(transport: &KalshiDataClientConfig) -> PrivateStream {
        let (ws_client, _) = KalshiWebSocketClient::new(transport.clone()).unwrap();
        let clock = get_atomic_clock_realtime();

        let emitter = ExecutionEventEmitter::new(
            clock,
            "TRADER-001".into(),
            "KALSHI-001".into(),
            AccountType::Cash,
            Some(Currency::USD()),
        );

        let state = Arc::new(Mutex::new(PrivateState::new()));
        let ready = Arc::new(AtomicBool::new(true));

        PrivateStream {
            config: KalshiExecutionClientConfig::default(),
            http: KalshiHttpClient::new(transport).unwrap(),
            emitter,
            data_sender: None,
            state: Arc::clone(&state),
            definitions: Arc::new(InstrumentDefinitions::default()),
            instrument_ids: Arc::default(),
            instruments: HashSet::new(),
            ready: Arc::clone(&ready),
            ws_client,
        }
    }

    #[derive(Clone, Copy)]
    enum OwnershipChallengeEntry {
        Standalone,
        Mass,
        PrivateRecovery,
    }

    #[rstest]
    #[case::standalone_venue(OwnershipChallengeEntry::Standalone, true)]
    #[case::standalone_instrument(OwnershipChallengeEntry::Standalone, false)]
    #[case::mass_venue(OwnershipChallengeEntry::Mass, true)]
    #[case::mass_instrument(OwnershipChallengeEntry::Mass, false)]
    #[case::private_venue(OwnershipChallengeEntry::PrivateRecovery, true)]
    #[case::private_instrument(OwnershipChallengeEntry::PrivateRecovery, false)]
    #[cfg_attr(all(feature = "simulation", madsim), madsim::test)]
    #[cfg_attr(not(all(feature = "simulation", madsim)), tokio::test)]
    async fn ownership_challenge_at_adapter_entry(
        #[case] entry: OwnershipChallengeEntry,
        #[case] change_venue: bool,
    ) {
        use std::{net::SocketAddr, rc::Rc};

        use nautilus_common::{clients::ExecutionClient, messages::execution::GenerateFillReports};
        use nautilus_core::UUID4;
        use nautilus_live::{ExecutionClientCore, testing::ExecutionHarness};
        use nautilus_model::{
            accounts::AccountAny,
            enums::{LiquiditySide, OmsType, OrderSide, OrderType},
            events::{
                OrderAccepted, OrderEventAny, OrderFilled, OrderSubmitted,
                account::stubs::cash_account_state,
            },
            orders::builder::OrderTestBuilder,
            types::{Money, Price, Quantity},
        };
        use nautilus_network::dst::{net::TcpListener, task};
        use serde_json::json;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        use crate::http::{models::Event, parse::parse_instrument};

        let fixtures: serde_json::Value =
            serde_json::from_str(include_str!("../../test_data/rest_responses.json")).unwrap();
        let definitions: serde_json::Value =
            serde_json::from_str(include_str!("../../test_data/instruments.json")).unwrap();
        let mut market: Market =
            serde_json::from_value(definitions["definitions"]["live"]["market"].clone()).unwrap();
        let mut event: Event =
            serde_json::from_value(definitions["definitions"]["live"]["event"].clone()).unwrap();
        market.exchange_index = Field::Value(3);
        event.exchange_index = Field::Value(3);
        let instrument = parse_instrument(&market, &event, UnixNanos::from(1)).unwrap();
        let mut alternate = instrument.clone();
        alternate.id = parse_instrument_id("KX-OTHER").unwrap();
        alternate.raw_symbol = alternate.id.symbol;
        let (venue, challenged_instrument) = if change_venue {
            (VenueOrderId::from("order-b"), instrument.id)
        } else {
            (VenueOrderId::from("order-a"), alternate.id)
        };
        let original_venue = VenueOrderId::from("order-a");
        let trade = TradeId::from("fill-a");
        let id = nautilus_model::identifiers::ClientOrderId::from("client-a");
        let start = UnixNanos::from(get_atomic_clock_realtime().get_time_ns().as_u64() - 2_000_000);
        let received = UnixNanos::from(start.as_u64() + 1_000_000);
        let iso = |ns: UnixNanos| {
            jiff::Timestamp::from_nanosecond(i128::from(ns.as_u64()))
                .unwrap()
                .to_string()
        };
        let mut source = fixtures["order"]["order"].clone();
        source["ticker"] = challenged_instrument.symbol.as_str().into();
        source["order_id"] = venue.as_str().into();
        source["outcome_side"] = "yes".into();
        source["book_side"] = "bid".into();
        source["status"] = "executed".into();
        source["yes_price_dollars"] = "0.60".into();
        source["no_price_dollars"] = "0.40".into();
        source["initial_count_fp"] = "1.00".into();
        source["fill_count_fp"] = "1.00".into();
        source["remaining_count_fp"] = "0.00".into();
        source["created_time"] = iso(start).into();
        source["last_update_time"] = iso(received).into();
        let mut fill = fixtures["fills"]["fills"][0].clone();
        fill["ticker"] = source["ticker"].clone();
        fill["market_ticker"] = source["ticker"].clone();
        fill["order_id"] = source["order_id"].clone();
        fill["outcome_side"] = source["outcome_side"].clone();
        fill["book_side"] = source["book_side"].clone();
        fill["yes_price_dollars"] = source["yes_price_dollars"].clone();
        fill["no_price_dollars"] = source["no_price_dollars"].clone();
        fill["count_fp"] = source["fill_count_fp"].clone();
        fill["fee_cost"] = "0.0001".into();
        fill["created_time"] = iso(received).into();
        let cutoff = json!({
            "market_settled_ts": iso(start),
            "trades_created_ts": iso(start),
            "orders_updated_ts": iso(start),
            "market_positions_last_updated_ts": iso(start),
        });
        let responses = HashMap::from([
            ("/account/limits", fixtures["limits"].clone()),
            ("/account/endpoint_costs", fixtures["costs"].clone()),
            ("/portfolio/balance", fixtures["balance"].clone()),
            ("/historical/cutoff", cutoff),
            (
                "/portfolio/orders",
                json!({"orders": [source], "cursor": ""}),
            ),
            ("/portfolio/fills", json!({"fills": [fill], "cursor": ""})),
            ("/portfolio/positions", fixtures["empty_positions"].clone()),
            ("/historical/orders", fixtures["empty_orders"].clone()),
            ("/historical/fills", fixtures["empty_fills"].clone()),
            ("/historical/positions", fixtures["empty_positions"].clone()),
        ]);
        #[cfg(all(feature = "simulation", madsim))]
        let address = {
            use std::sync::atomic::AtomicU16;

            static NEXT_PORT: AtomicU16 = AtomicU16::new(32_230);
            SocketAddr::from(([127, 0, 0, 1], NEXT_PORT.fetch_add(1, Ordering::Relaxed)))
        };
        #[cfg(not(all(feature = "simulation", madsim)))]
        let address = SocketAddr::from(([127, 0, 0, 1], 0));
        let listener = TcpListener::bind(address).await.unwrap();
        #[cfg(not(all(feature = "simulation", madsim)))]
        let address = listener.local_addr().unwrap();
        let server = task::spawn(async move {
            loop {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut request = Vec::new();
                while !request.ends_with(b"\r\n\r\n") {
                    request.push(socket.read_u8().await.unwrap());
                }
                let request = std::str::from_utf8(&request).unwrap();
                let target = request.split_ascii_whitespace().nth(1).unwrap();
                let path = target.split('?').next().unwrap();
                let body = responses
                    .get(path)
                    .unwrap_or_else(|| panic!("unexpected {path}"));
                let body = body.to_string();
                let reply = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len(),
                );
                socket.write_all(reply.as_bytes()).await.unwrap();
                socket.flush().await.unwrap();
            }
        });

        let config = KalshiExecutionClientConfig {
            exchange_index: 3,
            api_key_id: Some("ownership-test".into()),
            private_key: Some(keys::rsa_pkcs8().into()),
            base_url_http: Some(format!("http://{address}").into()),
            ..Default::default()
        };
        let harness = ExecutionHarness::new(
            "TRADER-001".into(),
            "KALSHI".into(),
            config.account_id,
            instrument.clone().into(),
        );
        let account = harness.account_id();
        let cache = harness.cache();
        let mut cash = cash_account_state();
        cash.account_id = account;
        cache
            .borrow_mut()
            .add_account(AccountAny::from(cash))
            .unwrap();
        cache
            .borrow_mut()
            .add_instrument(alternate.clone().into())
            .unwrap();
        let core = ExecutionClientCore::new(
            harness.trader_id(),
            harness.client_id(),
            *crate::common::consts::KALSHI_VENUE,
            OmsType::Netting,
            account,
            AccountType::Cash,
            Some(Currency::USD()),
            Rc::clone(cache),
        );
        let mut client =
            super::super::KalshiExecutionClient::new(core, config, Rc::clone(cache).into())
                .unwrap();
        let quantity = Quantity::from("1.00");
        let price = Price::from("0.60");
        let order = OrderTestBuilder::new(OrderType::Limit)
            .trader_id(harness.trader_id())
            .instrument_id(instrument.id)
            .client_order_id(id)
            .side(OrderSide::Buy)
            .quantity(quantity)
            .price(price)
            .build();
        cache
            .borrow_mut()
            .add_order(order.clone(), None, Some(harness.client_id()), false)
            .unwrap();
        let trader = order.trader_id();
        let strategy = order.strategy_id();
        let receipt = OrderFilled::new(
            trader,
            strategy,
            instrument.id,
            id,
            original_venue,
            account,
            trade,
            OrderSide::Buy,
            OrderType::Limit,
            quantity,
            price,
            Currency::USD(),
            LiquiditySide::Taker,
            UUID4::new(),
            received,
            received,
            false,
            None,
            Some(Money::from("0.0001 USD")),
            None,
        );
        {
            let mut engine = harness.exec_engine().borrow_mut();
            engine.process(&OrderEventAny::Submitted(OrderSubmitted::new(
                trader,
                strategy,
                instrument.id,
                id,
                account,
                UUID4::new(),
                start,
                start,
            )));
            engine.process(&OrderEventAny::Accepted(OrderAccepted::new(
                trader,
                strategy,
                instrument.id,
                id,
                original_venue,
                account,
                UUID4::new(),
                start,
                start,
                false,
            )));
            engine.process(&OrderEventAny::Filled(receipt));
        }
        client.restore_cache().unwrap();
        client
            .definitions
            .write()
            .unwrap()
            .insert(alternate.id, alternate);
        let original = cache.borrow().order(&id).unwrap().clone();
        assert_eq!(original.trade_ids(), vec![&trade]);
        let registry = Arc::clone(&client.private.lock().unwrap().registry);
        let canonical = registry.lock().unwrap().expectation(id, trade).unwrap();
        assert_eq!(registry.lock().unwrap().obligation_floor(), None);
        client.ready.store(true, Ordering::Release);
        let (sender, mut output) = tokio::sync::mpsc::unbounded_channel();
        client.emitter.set_sender(sender);

        match entry {
            OwnershipChallengeEntry::Standalone => {
                let command = GenerateFillReports::new(
                    UUID4::new(),
                    received,
                    Some(challenged_instrument),
                    Some(venue),
                    None,
                    None,
                    None,
                    None,
                );
                let error = client.generate_fill_reports(command).await.unwrap_err();
                assert!(
                    error.to_string().contains("retained execution ownership"),
                    "{error:#}"
                );
            }
            OwnershipChallengeEntry::Mass => {
                let error = client.generate_mass_status(None).await.unwrap_err();
                assert!(
                    error.to_string().contains("retained execution ownership"),
                    "{error:#}"
                );
            }
            OwnershipChallengeEntry::PrivateRecovery => {
                let mut private = stream(&client.transport);
                private.config = client.config.clone();
                private.emitter = client.emitter.clone();
                private.definitions = Arc::clone(&client.definitions);
                private.state = Arc::clone(&client.private);
                private.instruments = HashSet::from([instrument.id, challenged_instrument]);
                let rows = collect_recovery_snapshot(
                    &client.http,
                    &client.config.account_query(),
                    start,
                    &[],
                    &[],
                    &HashMap::new(),
                    Some(&registry),
                    &[],
                    None,
                )
                .await
                .unwrap();
                assert!(rows.2.is_empty());
                assert_eq!(rows.0.fills.len(), 1);
                assert_eq!(rows.0.fills[0].trade_id, trade.as_str());
                assert!(
                    private
                        .prepare_orders(&rows.0, &rows.1, rows.0.ts_init)
                        .is_err(),
                    "contrary owner must fail recovery preparation"
                );
            }
        }

        assert!(output.try_recv().is_err());
        assert!(!client.ready.load(Ordering::Acquire));
        let registry = registry.lock().unwrap();
        assert_eq!(registry.expectation(id, trade), Some(canonical));
        assert_eq!(registry.obligation_floor(), Some(received));
        assert_eq!(registry.recovery_debt(), (true, false));
        let cache = cache.borrow();
        let order = cache.order(&id).unwrap();
        assert_eq!(order.events(), original.events());
        assert_eq!(order.filled_qty(), quantity);
        assert_eq!(order.leaves_qty(), Quantity::from("0.00"));
        assert_eq!(cache.orders(None, None, None, None, None).len(), 1);
        let positions = cache.positions_open(None, None, None, None, None);
        assert_eq!(positions.len(), 1);
        assert_eq!(positions[0].instrument_id, instrument.id);
        assert_eq!(positions[0].signed_decimal_qty(), Decimal::ONE);
        server.abort();
    }

    #[rstest]
    #[case::collected(false)]
    #[case::delayed(true)]
    #[tokio::test]
    async fn external_recovery_requires_complete_fills(#[case] delayed: bool) {
        use crate::http::{
            models::{BookSide, Event, Fill, FixedPoint, Market, Order as VenueOrder, OutcomeSide},
            parse::parse_instrument,
        };

        let fixtures: serde_json::Value =
            serde_json::from_str(include_str!("../../test_data/rest_responses.json")).unwrap();
        let definitions: serde_json::Value =
            serde_json::from_str(include_str!("../../test_data/instruments.json")).unwrap();
        let market: Market =
            serde_json::from_value(definitions["definitions"]["live"]["market"].clone()).unwrap();
        let event: Event =
            serde_json::from_value(definitions["definitions"]["live"]["event"].clone()).unwrap();
        let instrument = parse_instrument(&market, &event, UnixNanos::from(1)).unwrap();
        let mut orders = Vec::new();
        let mut fills = Vec::new();

        for (index, side, outcome) in [
            (0, BookSide::Bid, OutcomeSide::Yes),
            (1, BookSide::Ask, OutcomeSide::No),
        ] {
            let mut order: VenueOrder =
                serde_json::from_value(fixtures["order"]["order"].clone()).unwrap();
            order.order_id = format!("external-{index}");
            order.client_order_id.clear();
            order.ticker = instrument.id.symbol.to_string();
            order.book_side = side;
            order.outcome_side = outcome;
            order.status = VenueStatus::Executed;
            order.fill_count_fp = FixedPoint(Decimal::ONE);
            order.remaining_count_fp = FixedPoint(Decimal::ZERO);
            let mut fill: Fill =
                serde_json::from_value(fixtures["fills"]["fills"][0].clone()).unwrap();
            fill.fill_id = format!("external-fill-{index}");
            fill.trade_id = fill.fill_id.clone();
            fill.order_id = order.order_id.clone();
            fill.book_side = side;
            fill.outcome_side = outcome;
            fill.ticker = order.ticker.clone();
            fill.market_ticker = order.ticker.clone();
            fill.count_fp = FixedPoint(Decimal::ONE);
            orders.push(order);
            fills.push(fill);
        }

        if delayed {
            fills.clear();
        }

        let mut private = stream(&KalshiDataClientConfig::default());
        private.instruments.insert(instrument.id);
        private
            .definitions
            .write()
            .unwrap()
            .insert(instrument.id, instrument);

        let snapshot = KalshiExecutionSnapshot {
            orders,
            fills,
            positions: Vec::new(),
            positions_settled: Vec::new(),
            cutoff: serde_json::from_value(fixtures["cutoff"].clone()).unwrap(),
            lookback_start: None,
            ts_init: UnixNanos::from(123),
        };

        let (sender, mut output) = tokio::sync::mpsc::unbounded_channel();
        private.emitter.set_sender(sender);
        let result = private.prepare_orders(&snapshot, &index_fills(&snapshot), snapshot.ts_init);

        let (plans, holds, missing, disputed) = result.unwrap();
        assert!(!disputed);
        if delayed {
            assert!(plans.is_empty());
            assert!(holds.is_empty());
            assert_eq!(missing.len(), 2);
            for (index, gap) in missing.iter().enumerate() {
                assert_eq!(gap.venue_order_id.as_str(), format!("external-{index}"));
                assert_eq!(gap.available, Decimal::ZERO);
                assert_eq!(gap.required, Decimal::ONE);
            }
        } else {
            assert!(missing.is_empty());
            assert_eq!(plans.len(), 2);
            assert!(holds.is_empty());
            assert!(
                plans
                    .iter()
                    .all(|plan| !plan.is_open() && plan.has_events())
            );
        }

        private.instruments.clear();
        assert_eq!(
            private
                .prepare_orders(&snapshot, &index_fills(&snapshot), snapshot.ts_init)
                .err()
                .unwrap()
                .0
                .to_string(),
            "external fill instrument must be loaded before execution connects"
        );
        assert!(output.try_recv().is_err());
        assert!(private.state.lock().unwrap().ledger.total_is_unknown());
    }

    #[cfg(not(all(feature = "simulation", madsim)))]
    #[tokio::test]
    async fn successive_stale_mapped_orders_reserve_preserved_plan_terms() {
        use nautilus_model::{
            enums::OrderType,
            events::{OrderAccepted, OrderEventAny, OrderSubmitted},
            orders::builder::OrderTestBuilder,
            types::{Price, Quantity},
        };

        use crate::http::{
            models::{BookSide, Event, Fill, FixedPoint, Market, Order as VenueOrder, OutcomeSide},
            parse::parse_instrument,
        };

        let definitions: serde_json::Value =
            serde_json::from_str(include_str!("../../test_data/instruments.json")).unwrap();
        let market: Market =
            serde_json::from_value(definitions["definitions"]["live"]["market"].clone()).unwrap();
        let event: Event =
            serde_json::from_value(definitions["definitions"]["live"]["event"].clone()).unwrap();
        let instrument = parse_instrument(&market, &event, UnixNanos::from(1)).unwrap();
        let id = instrument.id;
        let mut private = stream(&KalshiDataClientConfig::default());
        private.definitions.write().unwrap().insert(id, instrument);
        let (sender, _output) = tokio::sync::mpsc::unbounded_channel();
        private.emitter.set_sender(sender);
        private
            .state
            .lock()
            .unwrap()
            .positions
            .insert(id, Decimal::ZERO);
        let fixtures: serde_json::Value =
            serde_json::from_str(include_str!("../../test_data/rest_responses.json")).unwrap();
        let mut source: VenueOrder =
            serde_json::from_value(fixtures["order"]["order"].clone()).unwrap();
        source.ticker = id.symbol.to_string();
        source.book_side = BookSide::Bid;
        source.outcome_side = OutcomeSide::Yes;
        source.fill_count_fp = FixedPoint(Decimal::new(75, 2));
        source.remaining_count_fp = FixedPoint(Decimal::new(25, 2));
        source.initial_count_fp = FixedPoint(Decimal::ONE);
        source.yes_price_dollars = FixedPoint(Decimal::new(6, 1));
        source.no_price_dollars = FixedPoint(Decimal::new(4, 1));
        let mut order = OrderTestBuilder::new(OrderType::Limit)
            .instrument_id(id)
            .client_order_id(source.client_order_id.as_str().into())
            .quantity(Quantity::from("2.00"))
            .price(Price::from("0.700000"))
            .build();
        let client_id = order.client_order_id();
        order
            .apply(OrderEventAny::Submitted(OrderSubmitted::new(
                order.trader_id(),
                order.strategy_id(),
                id,
                client_id,
                private.emitter.account_id(),
                UUID4::new(),
                UnixNanos::from(1),
                UnixNanos::from(1),
            )))
            .unwrap();
        order
            .apply(OrderEventAny::Accepted(OrderAccepted::new(
                order.trader_id(),
                order.strategy_id(),
                id,
                client_id,
                source.order_id.as_str().into(),
                private.emitter.account_id(),
                UUID4::new(),
                UnixNanos::from(timestamp(&source.last_update_time).unwrap().as_u64() + 1),
                UnixNanos::from(2),
                false,
            )))
            .unwrap();
        private.state.lock().unwrap().restore(order);
        let mut fill: Fill = serde_json::from_value(fixtures["fills"]["fills"][0].clone()).unwrap();
        fill.ticker = source.ticker.clone();
        fill.market_ticker = source.ticker.clone();
        fill.book_side = source.book_side;
        fill.outcome_side = source.outcome_side;
        fill.count_fp = source.fill_count_fp;
        fill.yes_price_dollars = source.yes_price_dollars;
        fill.no_price_dollars = source.no_price_dollars;

        let mut snapshot = KalshiExecutionSnapshot {
            orders: vec![source],
            fills: vec![fill],
            positions: Vec::new(),
            positions_settled: Vec::new(),
            cutoff: serde_json::from_value(fixtures["cutoff"].clone()).unwrap(),
            lookback_start: None,
            ts_init: UnixNanos::from(3),
        };

        let (plans, holds, _, _) = private
            .prepare_orders(&snapshot, &index_fills(&snapshot), snapshot.ts_init)
            .unwrap();

        assert_eq!(plans.len(), 1);
        assert!(plans[0].mapped);
        assert_eq!(
            plans[0].hold_terms(),
            (Decimal::new(125, 2), Decimal::new(7, 1))
        );
        assert_eq!(
            holds,
            HashMap::from([(ReservationId::Client(client_id), Decimal::new(875, 3))])
        );
        assert!(private.state.lock().unwrap().mutations.is_empty());
        private
            .state
            .lock()
            .unwrap()
            .apply_plans(plans, &private.emitter)
            .unwrap();

        snapshot.orders[0].fill_count_fp = FixedPoint(Decimal::new(80, 2));
        snapshot.orders[0].remaining_count_fp = FixedPoint(Decimal::new(20, 2));
        let mut next = snapshot.fills[0].clone();
        next.fill_id = "fill-b".into();
        next.trade_id = "fill-b".into();
        next.count_fp = FixedPoint(Decimal::new(5, 2));
        next.created_time = Field::Value("2026-10-16T02:02:02.200000002Z".parse().unwrap());
        snapshot.fills.push(next);

        let (plans, holds, _, _) = private
            .prepare_orders(&snapshot, &index_fills(&snapshot), snapshot.ts_init)
            .unwrap();

        assert_eq!(plans.len(), 1);
        assert!(plans[0].mapped);
        assert_eq!(
            plans[0].hold_terms(),
            (Decimal::new(120, 2), Decimal::new(7, 1))
        );
        assert_eq!(
            holds,
            HashMap::from([(ReservationId::Client(client_id), Decimal::new(84, 2))])
        );
    }

    #[cfg(not(all(feature = "simulation", madsim)))]
    #[rstest]
    #[case("determined", false)]
    #[case("finalized", true)]
    #[tokio::test]
    async fn settled_position_requires_final_market_evidence(
        #[case] status: &str,
        #[case] final_market: bool,
    ) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let definitions: serde_json::Value =
            serde_json::from_str(include_str!("../../test_data/instruments.json")).unwrap();
        let mut market = definitions["definitions"]["settled"]["market"].clone();
        market["status"] = status.into();
        let ticker = market["ticker"].as_str().unwrap().to_string();
        let timestamp = market["settlement_ts"]
            .as_str()
            .unwrap()
            .parse::<jiff::Timestamp>()
            .unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();

        let transport = KalshiDataClientConfig {
            base_url_http: Some(format!("http://{}", listener.local_addr().unwrap()).into()),
            ..Default::default()
        };

        let body = serde_json::json!({"market": market}).to_string();

        let server = async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            while !request.ends_with(b"\r\n\r\n") {
                request.push(socket.read_u8().await.unwrap());
            }

            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            socket.write_all(response.as_bytes()).await.unwrap();
        };

        let server = tokio::spawn(server); // tokio-import-ok

        let mut stream = stream(&transport);
        stream.config.exchange_index = 2;
        let id = crate::common::parse::parse_instrument_id(&ticker).unwrap();
        stream
            .state
            .lock()
            .unwrap()
            .positions
            .insert(id, Decimal::ZERO);
        let fixtures: serde_json::Value =
            serde_json::from_str(include_str!("../../test_data/rest_responses.json")).unwrap();
        let mut position: crate::http::models::MarketPosition =
            serde_json::from_value(fixtures["positions"]["market_positions"][0].clone()).unwrap();
        position.ticker = ticker;
        position.exchange_index = 2;
        position.position_fp = crate::http::models::FixedPoint(Decimal::ZERO);
        position.last_updated_ts = timestamp;

        let snapshot = KalshiExecutionSnapshot {
            orders: Vec::new(),
            fills: Vec::new(),
            positions: Vec::new(),
            positions_settled: vec![position],
            cutoff: serde_json::from_value(fixtures["cutoff"].clone()).unwrap(),
            lookback_start: None,
            ts_init: UnixNanos::from(u64::MAX - 1000),
        };

        let result = stream.prepare_settlements(&snapshot, None).await;
        server.await.unwrap();

        if final_market {
            let (settlements, _) = result.unwrap();
            assert_eq!(settlements.len(), 1);
            assert_eq!(settlements[0].0.instrument_id, id);
            assert_eq!(settlements[0].0.value, Decimal::ONE);
            assert_eq!(
                settlements[0].0.ts_event,
                nautilus_core::datetime::try_datetime_to_unix_nanos(timestamp).unwrap()
            );
            assert_eq!(settlements[0].0.net, None);
        } else {
            assert_eq!(
                result.err().unwrap().to_string(),
                "settlement market identity or shard mismatch"
            );
        }

        assert_eq!(stream.state.lock().unwrap().positions[&id], Decimal::ZERO);
        assert!(stream.state.lock().unwrap().ledger.total_is_unknown());
    }

    #[allow(
        dead_code,
        clippy::duplicate_mod,
        reason = "reuse the authentication fixtures in the library tests"
    )]
    mod keys {
        include!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/integration/keys.rs"
        ));
    }

    #[cfg(not(all(feature = "simulation", madsim)))]
    #[rstest]
    #[case(false, false, "2026-10-15T00:00:00Z", false)]
    #[case(true, false, "2026-10-15T00:00:00Z", false)]
    #[case(false, true, "2026-10-24T00:00:00Z", false)]
    #[case(false, true, "2026-10-24T00:00:00Z", true)]
    #[tokio::test]
    async fn bounded_recovery_resolves_old_orders_and_scopes_settlement_history(
        #[case] archived: bool,
        #[case] resting: bool,
        #[case] lookback: &str,
        #[case] canceled_empty: bool,
    ) {
        use nautilus_model::{
            enums::OrderType,
            events::{OrderAccepted, OrderEventAny},
            orders::builder::OrderTestBuilder,
            types::{Price, Quantity},
        };
        tokio::time::timeout(Duration::from_secs(10), async {
            let fixtures: serde_json::Value =
                serde_json::from_str(include_str!("../../test_data/rest_responses.json")).unwrap();
            let start = timestamp(&Field::Value(lookback.parse().unwrap())).unwrap();
            let mut source = fixtures["order"]["order"].clone();
            let mut fill = fixtures["fills"]["fills"][0].clone();
            let ticker = source["ticker"].as_str().unwrap().to_owned();
            fill["ticker"] = ticker.clone().into();
            fill["market_ticker"] = ticker.clone().into();
            fill["order_id"] = source["order_id"].clone();
            source["created_time"] = "2026-01-01T00:00:00Z".into();
            source["last_update_time"] = fill["created_time"].clone();
            source["status"] = if resting && !canceled_empty {
                "resting"
            } else {
                "canceled"
            }
            .into();

            if canceled_empty {
                source["fill_count_fp"] = "0.00".into();
                source["remaining_count_fp"] = "0.00".into();
            }

            let id = crate::common::parse::parse_instrument_id(&ticker).unwrap();
            let mut position = fixtures["positions"]["market_positions"][0].clone();
            position["ticker"] = ticker.clone().into();
            let mut owned = Vec::new();

            if resting {
                let mut order = OrderTestBuilder::new(OrderType::Limit)
                    .instrument_id(id)
                    .quantity(Quantity::from("2.00"))
                    .price(Price::from("0.600000"))
                    .build();

                let accepted = OrderAccepted::new(
                    order.trader_id(),
                    order.strategy_id(),
                    id,
                    order.client_order_id(),
                    source["order_id"].as_str().unwrap().into(),
                    "KALSHI-001".into(),
                    UUID4::new(),
                    UnixNanos::from(2),
                    UnixNanos::from(3),
                    false,
                );

                order.apply(OrderEventAny::Accepted(accepted)).unwrap();
                owned.push(order);
            }

            let expected_order: crate::http::models::Order =
                serde_json::from_value(source.clone()).unwrap();
            let expected_fill: crate::http::models::Fill =
                serde_json::from_value(fill.clone()).unwrap();
            let expected_position: crate::http::models::MarketPosition =
                serde_json::from_value(position.clone()).unwrap();
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();

            let transport = KalshiDataClientConfig {
                base_url_http: Some(format!("http://{}", listener.local_addr().unwrap()).into()),
                api_key_id: Some("bounded-test-key".into()),
                private_key: Some(keys::rsa_pkcs8().into()),
                ..Default::default()
            };

            let http = KalshiHttpClient::new_authenticated(&transport).unwrap();
            let requests = Arc::new(Mutex::new(Vec::new()));
            let observed = Arc::clone(&requests);

            let peer = RecoveryResponses {
                fixtures,
                order: source,
                fill,
                position,
                archived,
                bound: resting,
            };

            let server = serve_recovery(listener, observed, move |target| peer.response(target));
            let server = tokio::spawn(server); // tokio-import-ok

            let tracked = if canceled_empty { Vec::new() } else { vec![id] };

            let (snapshot, _, _) = collect_recovery_snapshot(
                &http,
                &AccountQuery {
                    subaccount: 0,
                    exchange_index: 3,
                },
                start,
                &tracked,
                &owned,
                &HashMap::new(),
                None,
                &[],
                None,
            )
            .await
            .unwrap();

            server.abort();
            assert_eq!(snapshot.orders, vec![expected_order]);
            assert_eq!(
                snapshot.fills,
                if canceled_empty {
                    Vec::new()
                } else {
                    vec![expected_fill]
                }
            );
            assert_eq!(snapshot.lookback_start, Some(start));

            if canceled_empty {
                assert_eq!(snapshot.positions, Vec::new());
                assert_eq!(snapshot.positions_settled, Vec::new());
            } else if resting {
                assert_eq!(snapshot.positions, vec![expected_position]);
                assert_eq!(snapshot.positions_settled, Vec::new());
            } else {
                assert_eq!(snapshot.positions, Vec::new());
                assert_eq!(snapshot.positions_settled, vec![expected_position]);
            }

            let requests = requests.lock().unwrap();
            assert!(requests.iter().any(
                |target| target.starts_with("/portfolio/orders?") && target.contains("min_ts=")
            ));
            assert!(
                requests
                    .iter()
                    .any(|target| target.starts_with("/historical/orders?")
                        && target.contains("min_ts="))
            );
            assert_eq!(
                requests
                    .iter()
                    .filter(|target| target.starts_with("/portfolio/orders/"))
                    .count(),
                usize::from(!resting || canceled_empty)
            );
        })
        .await
        .unwrap();
    }

    #[cfg(not(all(feature = "simulation", madsim)))]
    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    enum CorrectedFillRecovery {
        StaleOrderCount,
        ScopedConflict,
        StaleCountWithValidFill,
        ScopedCorrection,
        ExternalCounterpart,
        OrdinaryPartialCount,
        UnrelatedNotice,
        LateNoticeUncachedCounterpart,
    }

    #[cfg(not(all(feature = "simulation", madsim)))]
    #[rstest]
    #[case::stale_order_count(CorrectedFillRecovery::StaleOrderCount)]
    #[case::conflicting_order_scoped_fill(CorrectedFillRecovery::ScopedConflict)]
    #[case::stale_count_with_valid_fill(CorrectedFillRecovery::StaleCountWithValidFill)]
    #[case::order_scoped_correction(CorrectedFillRecovery::ScopedCorrection)]
    #[case::external_counterpart(CorrectedFillRecovery::ExternalCounterpart)]
    #[case::ordinary_partial_count(CorrectedFillRecovery::OrdinaryPartialCount)]
    #[case::unrelated_notice(CorrectedFillRecovery::UnrelatedNotice)]
    #[case::late_notice_uncached_counterpart(CorrectedFillRecovery::LateNoticeUncachedCounterpart)]
    #[tokio::test]
    async fn private_recovery_delivers_corrected_fill(#[case] case: CorrectedFillRecovery) {
        use std::sync::atomic::AtomicUsize;

        use futures_util::StreamExt;
        use nautilus_common::messages::ExecutionEvent as EngineEvent;
        use nautilus_live::testing::ExecutionHarness;
        use nautilus_model::{
            accounts::AccountAny,
            enums::{OrderSide, OrderType},
            events::{AccountState, OrderAccepted, OrderEventAny},
            identifiers::StrategyId,
            orders::builder::OrderTestBuilder,
            types::{AccountBalance, Money, Price, Quantity},
        };
        use nautilus_portfolio::portfolio::Portfolio;
        use serde_json::{Value, json};

        use self::CorrectedFillRecovery::*;

        let ordinary = matches!(case, OrdinaryPartialCount | UnrelatedNotice);
        let independent_a = case == StaleOrderCount;
        let late = case == LateNoticeUncachedCounterpart;
        let sibling = ordinary || case == StaleCountWithValidFill;
        let scoped_a = matches!(
            case,
            ScopedCorrection | ExternalCounterpart | LateNoticeUncachedCounterpart
        );
        let a_first = case == ScopedConflict;
        let fixtures: Value =
            serde_json::from_str(include_str!("../../test_data/rest_responses.json")).unwrap();
        let definitions: Value =
            serde_json::from_str(include_str!("../../test_data/instruments.json")).unwrap();
        let mut market = definitions["definitions"]["live"]["market"].clone();
        let mut event = definitions["definitions"]["live"]["event"].clone();
        market["exchange_index"] = 3.into();
        event["exchange_index"] = 3.into();
        let instrument = crate::http::parse::parse_instrument(
            &serde_json::from_value(market).unwrap(),
            &serde_json::from_value(event).unwrap(),
            UnixNanos::from(1),
        )
        .unwrap();
        let id = instrument.id;
        let ticker = id.symbol.as_str();
        let now = jiff::Timestamp::now().as_second();
        let accepted = jiff::Timestamp::from_second(now - 4).unwrap();
        let first_execution = jiff::Timestamp::from_second(now - 3).unwrap();
        let filled = jiff::Timestamp::from_second(now - 2).unwrap();
        let accepted_at = timestamp(&Field::Value(accepted)).unwrap();
        let first_execution_at = timestamp(&Field::Value(first_execution)).unwrap();
        let filled_at = timestamp(&Field::Value(filled)).unwrap();

        let order_row = |client: &str, venue: &str, count: &str, leaves: &str| {
            let mut row = fixtures["order"]["order"].clone();
            row["ticker"] = ticker.into();
            row["client_order_id"] = client.into();
            row["order_id"] = venue.into();
            row["book_side"] = "bid".into();
            row["yes_price_dollars"] = "0.6000".into();
            row["no_price_dollars"] = "0.4000".into();
            row["initial_count_fp"] = "2.00".into();
            row["fill_count_fp"] = count.into();
            row["remaining_count_fp"] = leaves.into();
            row["created_time"] = json!(accepted);
            row["last_update_time"] = json!(filled);
            row
        };
        let fill_row = |trade: &str, venue: &str, quantity: &str, fee: &str| {
            let mut row = fixtures["fills"]["fills"][0].clone();
            row["ticker"] = ticker.into();
            row["market_ticker"] = ticker.into();
            row["trade_id"] = trade.into();
            row["fill_id"] = trade.into();
            row["order_id"] = venue.into();
            row["outcome_side"] = "yes".into();
            row["count_fp"] = quantity.into();
            row["yes_price_dollars"] = "0.6000".into();
            row["no_price_dollars"] = "0.4000".into();
            row["fee_cost"] = fee.into();
            row["created_time"] = json!(filled);
            row
        };
        let corrected = fill_row("noticed-fill", "order-a", "0.75", "0.0123");
        let mut wrong = corrected.clone();
        wrong["order_id"] = "order-b".into();
        wrong.as_object_mut().unwrap().remove("subaccount_number");
        let other = fill_row("other-fill", "order-b", "0.25", "0.0000");
        let mut independent = fill_row("unrelated-fill", "order-a", "0.25", "0.0000");
        independent["created_time"] = json!(first_execution);
        let a_empty = order_row("client-a", "order-a", "0.00", "2.00");
        let a_filled = order_row("client-a", "order-a", "0.75", "1.25");
        let mut a_partial = order_row("client-a", "order-a", "0.25", "1.75");
        a_partial["last_update_time"] = json!(first_execution);
        let a_both = order_row("client-a", "order-a", "1.00", "1.00");
        let b_stale = if case == StaleCountWithValidFill {
            order_row("client-b", "order-b", "1.00", "1.00")
        } else {
            order_row("client-b", "order-b", "0.75", "1.25")
        };
        let mut b_final = if sibling {
            order_row("client-b", "order-b", "0.25", "1.75")
        } else {
            order_row("client-b", "order-b", "0.00", "2.00")
        };
        let mut b_canceled_stale = b_stale.clone();
        if late {
            b_canceled_stale["status"] = "canceled".into();
            b_final["status"] = "canceled".into();
            b_canceled_stale["remaining_count_fp"] = "0.00".into();
            b_final["remaining_count_fp"] = "0.00".into();
        }
        let mut position = fixtures["positions"]["market_positions"][0].clone();
        position["ticker"] = ticker.into();
        position["realized_pnl_dollars"] = "0.0000".into();
        position["fees_paid_dollars"] = "0.0000".into();
        position["last_updated_ts"] = json!(filled);

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let websocket = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let transport = KalshiDataClientConfig {
            api_key_id: Some("fill-recovery-test".into()),
            private_key: Some(keys::rsa_pkcs8().into()),
            base_url_http: Some(format!("http://{}", listener.local_addr().unwrap()).into()),
            base_url_ws: Some(format!("ws://{}/ws", websocket.local_addr().unwrap()).into()),
            ws_timeout_secs: 5,
            ..Default::default()
        };
        let mut private = stream(&transport);
        private.config.exchange_index = 3;
        private.http = KalshiHttpClient::new_authenticated(&transport).unwrap();
        private
            .definitions
            .write()
            .unwrap()
            .insert(id, instrument.clone());
        private.instruments.insert(id);
        let (pending, mut receiver) = tokio::sync::mpsc::unbounded_channel();
        let (_requests, mut requests) = tokio::sync::mpsc::unbounded_channel();
        let refresh_again = AtomicBool::new(false);
        let intake = private.test_intake();
        let notice_ticker = ticker.to_owned();
        let fill_notice = move |trade: &str, venue: &str| {
            serde_json::from_value(json!({
            "type": "fill", "sid": 0,
            "msg": {"trade_id": trade, "fill_id": trade, "order_id": venue, "market_ticker": notice_ticker.as_str(),
                "exchange_index": 3, "subaccount": 0, "ts_ms": filled.as_millisecond() + 1}
        })).unwrap()
        };

        let noticed_trade = TradeId::from("noticed-fill");
        let other_trade = TradeId::from("other-fill");
        let independent_trade = TradeId::from("unrelated-fill");
        let original_notice = if !ordinary && !late || case == UnrelatedNotice {
            let (trade, venue) = if ordinary {
                (other_trade, "order-b")
            } else {
                (noticed_trade, "order-a")
            };
            let notice = private.test_admit(fill_notice(trade.as_str(), venue));
            pending.send(ExecutionEvent::Notice(notice)).unwrap();
            let state = private.state.lock().unwrap();
            let version = state.registry.lock().unwrap().notices()[&trade].version;
            Some(version)
        } else {
            None
        };
        let pass = Arc::new(AtomicUsize::new(0));
        let current = Arc::clone(&pass);
        let targets = Arc::new(Mutex::new(Vec::new()));
        let late_sender = pending.clone();
        let server = serve_recovery(listener, Arc::clone(&targets), move |target| {
            let phase = current.load(Ordering::SeqCst);
            let a = if independent_a {
                if phase == 0 { &a_partial } else { &a_both }
            } else if phase > 0 || ordinary || a_first {
                &a_filled
            } else {
                &a_empty
            };
            let counterpart_stale =
                !ordinary && (phase == 0 || independent_a && phase == 1 || scoped_a && phase <= 2);
            let b = if late && phase == 2 {
                &b_canceled_stale
            } else if counterpart_stale {
                &b_stale
            } else {
                &b_final
            };
            let body = match target.split('?').next().unwrap() {
                "/account/limits" => fixtures["limits"].clone(),
                "/account/endpoint_costs" => fixtures["costs"].clone(),
                "/historical/cutoff" => fixtures["cutoff"].clone(),
                "/portfolio/orders" if target.contains("status=resting") => {
                    let resting: Vec<_> = [a, b]
                        .into_iter()
                        .filter(|row| row["status"] == "resting")
                        .collect();
                    json!({"orders":resting,"cursor":""})
                }
                "/portfolio/orders" => json!({"orders":[a,b],"cursor":""}),
                "/historical/orders" => fixtures["empty_orders"].clone(),
                "/portfolio/orders/order-a" => json!({"order":a}),
                "/portfolio/orders/order-b" => json!({"order":b}),
                "/portfolio/fills" => {
                    let fills = if target.contains("order_id=order-a") {
                        if late && phase == 1 {
                            let notice = intake(fill_notice("noticed-fill", "order-a"));
                            late_sender.send(ExecutionEvent::Notice(notice)).unwrap();
                        }
                        match (phase, case) {
                            (0, StaleOrderCount) => vec![&independent],
                            (_, StaleOrderCount) => vec![&independent, &corrected],
                            (0, _) => Vec::new(),
                            (2.., _) if scoped_a => Vec::new(),
                            _ => vec![&corrected],
                        }
                    } else if target.contains("order_id=order-b") {
                        if phase == 0 && case == ScopedConflict {
                            vec![&wrong]
                        } else {
                            Vec::new()
                        }
                    } else {
                        let mut fills = match (phase, case) {
                            (0, OrdinaryPartialCount | UnrelatedNotice) => Vec::new(),
                            (0, ScopedConflict) => vec![&corrected],
                            (0, _) => vec![&wrong],
                            (1 | 3, _) if scoped_a => vec![&wrong],
                            (_, StaleOrderCount) => vec![&corrected],
                            (1, _) if !a_first => vec![&corrected],
                            _ => Vec::new(),
                        };
                        if independent_a {
                            fills.push(&independent);
                        }
                        if sibling && phase < 2 {
                            fills.push(&other);
                        }
                        fills
                    };
                    json!({"fills":fills,"cursor":""})
                }
                "/historical/fills" => fixtures["empty_fills"].clone(),
                "/portfolio/positions" if !target.contains("settlement_status=settled") => {
                    let mut position = position.clone();
                    position["position_fp"] =
                        match (a_first || phase > 0, sibling, independent_a) {
                            (false, false, false) => "0.00",
                            (false, _, _) => "0.25",
                            (true, false, false) => "0.75",
                            (true, _, _) => "1.00",
                        }
                        .into();
                    json!({"market_positions":[position],"event_positions":[],"cursor":""})
                }
                "/portfolio/positions" | "/historical/positions" => {
                    fixtures["empty_positions"].clone()
                }
                _ => panic!("unexpected request {target}"),
            };
            (200, body)
        });
        let http = tokio::spawn(server); // tokio-import-ok
        let socket = tokio::spawn(async move {
            // tokio-import-ok
            let (socket, _) = websocket.accept().await.unwrap();
            let mut ws_client = tokio_tungstenite::accept_async(socket).await.unwrap();
            while ws_client.next().await.is_some() {}
        });
        let (ws_client, _transport_events) = KalshiWebSocketClient::new(transport).unwrap();
        ws_client.connect().await.unwrap();
        private.ws_client = ws_client;

        let account = private.emitter.account_id();
        let harness = ExecutionHarness::new(
            private.emitter.trader_id(),
            "KALSHI".into(),
            account,
            instrument.clone().into(),
        );
        let cache = harness.cache();
        let mut portfolio = Portfolio::new(harness.clock().clone(), cache.clone(), None);
        let total = Money::from_decimal(Decimal::from(100), Currency::USD()).unwrap();
        let zero = Money::zero(Currency::USD());
        cache
            .borrow_mut()
            .add_account(AccountAny::from(AccountState::new(
                account,
                AccountType::Cash,
                vec![AccountBalance::new(total, zero, total)],
                Vec::new(),
                true,
                UUID4::new(),
                accepted_at,
                accepted_at,
                Some(Currency::USD()),
            )))
            .unwrap();
        {
            let mut state = private.state.lock().unwrap();
            state.start = accepted_at;
            state
                .seed_positions([(id, Decimal::ZERO, accepted_at)])
                .unwrap();
            super::super::account::fixtures::seed_total(
                &mut state.ledger,
                Decimal::from(100),
                accepted_at,
            )
            .unwrap();
            for (client, venue) in [("client-a", "order-a"), ("client-b", "order-b")] {
                if late && client == "client-b" {
                    continue;
                }
                let strategy = if case == ExternalCounterpart && client == "client-b" {
                    StrategyId::external()
                } else {
                    StrategyId::from("S-001")
                };
                let mut order = OrderTestBuilder::new(OrderType::Limit)
                    .strategy_id(strategy)
                    .instrument_id(id)
                    .trader_id(private.emitter.trader_id())
                    .client_order_id(client.into())
                    .side(OrderSide::Buy)
                    .quantity(Quantity::from("2.00"))
                    .price(Price::from("0.6000"))
                    .build();
                order
                    .apply(OrderEventAny::Accepted(OrderAccepted::new(
                        order.trader_id(),
                        order.strategy_id(),
                        id,
                        order.client_order_id(),
                        venue.into(),
                        account,
                        UUID4::new(),
                        accepted_at,
                        accepted_at,
                        false,
                    )))
                    .unwrap();
                cache
                    .borrow_mut()
                    .add_order(order.clone(), None, Some(harness.client_id()), false)
                    .unwrap();
                state.restore(order);
            }
        }
        let (output, mut events) = tokio::sync::mpsc::unbounded_channel();
        private.emitter.set_sender(output);
        let mut apply_events = || {
            let mut fills = Vec::new();
            while let Ok(event) = events.try_recv() {
                match event {
                    EngineEvent::Order(event) => {
                        harness.exec_engine().borrow_mut().process(&event);
                        if let OrderEventAny::Filled(fill) = event {
                            fills.push(fill);
                        }
                    }
                    EngineEvent::Report(report) => harness
                        .exec_engine()
                        .borrow_mut()
                        .reconcile_execution_report(&report),
                    EngineEvent::Account(mark) => {
                        portfolio.update_account(&mark);
                        observe_delivered_account(
                            &mut private.state.lock().unwrap(),
                            &cache.borrow(),
                            &mark,
                        );
                    }
                    _ => {}
                }
            }
            private
                .state
                .lock()
                .unwrap()
                .observe_cached(&cache.borrow(), account);
            fills
        };
        let exposure = || {
            cache
                .borrow()
                .positions_open(None, Some(&id), None, Some(&account), None)
                .iter()
                .map(|position| position.signed_decimal_qty())
                .sum::<Decimal>()
        };

        let unsettled = || {
            private
                .state
                .lock()
                .unwrap()
                .ledger
                .unsettled_amount()
                .unwrap()
        };
        let a_targeted = || {
            targets.lock().unwrap().iter().any(|request| {
                request.starts_with("/portfolio/fills?") && request.contains("order_id=order-a")
            })
        };
        let assert_independent_totals = |filled, leaves, cash| {
            let cached = cache.borrow();
            let a = cached.order(&"client-a".into()).unwrap();
            assert_eq!(a.filled_qty().as_decimal(), filled);
            assert_eq!(a.leaves_qty().as_decimal(), leaves);
            assert_eq!(
                cached
                    .order(&"client-b".into())
                    .unwrap()
                    .filled_qty()
                    .as_decimal(),
                Decimal::ZERO
            );
            assert_eq!(exposure(), filled);
            assert_eq!(unsettled(), cash);
        };
        let assert_dispute = || {
            let state = private.state.lock().unwrap();
            let registry = state.registry.lock().unwrap();
            let notice = &registry.notices()[&noticed_trade];
            assert_eq!(notice.order, Some("order-a".into()));
            assert_eq!(
                notice.disputed_order,
                Some(("order-b".into(), Decimal::new(75, 2)))
            );
            assert_eq!(notice.ts_event, filled_at);
            assert!(original_notice.is_none_or(|version| version == notice.version));
            assert!(!registry.has_identity_conflict());
            assert!(
                registry
                    .rest_rows()
                    .get(&noticed_trade)
                    .is_none_or(|row| row.venue_order_id == "order-a")
            );
            assert_eq!(state.report_gap("order-b".into(), None), Decimal::ZERO);
        };
        let assert_settlement_held = || {
            private
                .state
                .lock()
                .unwrap()
                .settle(
                    &instrument,
                    Decimal::ONE,
                    filled_at,
                    filled_at,
                    Some(&super::super::context::DispatchedPlans::default()),
                    &private.emitter,
                )
                .unwrap();
            assert!(
                !private
                    .state
                    .lock()
                    .unwrap()
                    .barrier
                    .lock()
                    .unwrap()
                    .sealed(id)
            );
        };
        // The late notice arrives during the first targeted read, as in the upstream schedule
        let first_fills = if late {
            Vec::new()
        } else {
            let first = private
                .recover(&mut receiver, &mut requests, &refresh_again)
                .await
                .unwrap();
            assert!(
                matches!(first, RecoveryOutcome::Incomplete(_)),
                "phase 0: {first:?}"
            );
            assert!(!private.ready.load(Ordering::Acquire));
            let fills = apply_events();
            let first_exposure = Decimal::new(
                i64::from(a_first) * 75 + i64::from(sibling || independent_a) * 25,
                2,
            );
            assert_eq!(
                fills.len(),
                usize::from(a_first) + usize::from(sibling || independent_a)
            );
            assert_eq!(exposure(), first_exposure);
            let expected_cash = first_exposure * Decimal::new(60, 2)
                + if a_first {
                    Decimal::new(123, 4)
                } else {
                    Decimal::ZERO
                };
            assert_eq!(unsettled(), expected_cash);
            if independent_a {
                let fill = &fills[0];
                assert_eq!(fill.trade_id, independent_trade);
                assert_eq!(fill.venue_order_id, VenueOrderId::from("order-a"));
                assert_eq!(fill.client_order_id, ClientOrderId::from("client-a"));
                assert_eq!(fill.ts_event, first_execution_at);
                assert_eq!(fill.last_qty, Quantity::from("0.25"));
                assert_eq!(fill.last_px, Price::from("0.6000"));
                assert_eq!(fill.commission.unwrap().as_decimal(), Decimal::ZERO);
                assert_independent_totals(
                    Decimal::new(25, 2),
                    Decimal::new(175, 2),
                    Decimal::new(1500, 4),
                );
            }
            assert!(matches!(
                private.observe_recovery(&mut receiver),
                RecoveryOutcome::Incomplete(_)
            ));
            if !ordinary {
                assert_dispute();
            }
            assert_settlement_held();
            if case == ScopedConflict {
                assert!(targets.lock().unwrap().iter().any(|request| {
                    request.starts_with("/portfolio/fills?") && request.contains("order_id=order-b")
                }));
            }
            fills
        };

        targets.lock().unwrap().clear();
        pass.store(1, Ordering::SeqCst);
        let next = private
            .recover(&mut receiver, &mut requests, &refresh_again)
            .await
            .unwrap();
        assert!(
            matches!(next, RecoveryOutcome::Incomplete(_)),
            "phase 1 awaits account/application or counterpart: {next:?}"
        );
        assert!(!private.ready.load(Ordering::Acquire));
        let next_fills = apply_events();
        if scoped_a || independent_a {
            assert_eq!(next_fills.len(), 1);
            assert_eq!(next_fills[0].trade_id, noticed_trade);
        }
        if scoped_a {
            assert!(
                a_targeted(),
                "phase 1 must request the original order's fills"
            );
        }
        if late {
            assert_dispute();
            assert_settlement_held();
        }
        let fills: Vec<_> = first_fills.into_iter().chain(next_fills).collect();
        assert_eq!(fills.len(), 1 + usize::from(sibling || independent_a));
        let fill = fills
            .iter()
            .find(|fill| fill.trade_id == noticed_trade)
            .unwrap();
        assert_eq!(fill.venue_order_id, VenueOrderId::from("order-a"));
        assert_eq!(fill.client_order_id, ClientOrderId::from("client-a"));
        assert_eq!(fill.ts_event, filled_at);
        assert_eq!(fill.last_qty, Quantity::from("0.75"));
        assert_eq!(fill.last_px, Price::from("0.6000"));
        assert_eq!(fill.commission.unwrap().as_decimal(), Decimal::new(123, 4));
        assert!(
            fills
                .iter()
                .all(|fill| fill.venue_order_id.as_str() != "order-b"
                    || fill.trade_id == other_trade)
        );
        let final_exposure = Decimal::new(75 + i64::from(sibling || independent_a) * 25, 2);
        let final_cash = final_exposure * Decimal::new(60, 2) + Decimal::new(123, 4);
        assert_eq!(exposure(), final_exposure);
        assert_eq!(unsettled(), final_cash);
        if independent_a {
            assert_independent_totals(Decimal::ONE, Decimal::ONE, Decimal::new(6123, 4));
        }
        let still_stale = independent_a || scoped_a;
        let observed = private.observe_recovery(&mut receiver);
        if still_stale {
            assert!(
                matches!(observed, RecoveryOutcome::Incomplete(_)),
                "phase 1: {observed:?}"
            );
            assert!(!private.ready.load(Ordering::Acquire));
        } else {
            assert!(
                matches!(observed, RecoveryOutcome::Complete),
                "phase 1: {observed:?}"
            );
        }

        if scoped_a {
            targets.lock().unwrap().clear();
            pass.store(2, Ordering::SeqCst);
            let omitted = private
                .recover(&mut receiver, &mut requests, &refresh_again)
                .await
                .unwrap();
            assert!(
                matches!(omitted, RecoveryOutcome::Incomplete(_)),
                "phase 2: {omitted:?}"
            );
            assert!(apply_events().is_empty());
            assert!(
                !a_targeted(),
                "phase 2 refetched a canonically applied fill"
            );
            assert!(matches!(
                private.observe_recovery(&mut receiver),
                RecoveryOutcome::Incomplete(_)
            ));
            assert!(!private.ready.load(Ordering::Acquire));
            let state = private.state.lock().unwrap();
            let registry = state.registry.lock().unwrap();
            assert!(registry.applied_notice(noticed_trade).is_some());
            assert!(registry.notices().contains_key(&noticed_trade));
            assert_eq!(exposure(), final_exposure);
            assert_eq!(state.ledger.unsettled_amount().unwrap(), final_cash);
        }

        let completion_phase = if scoped_a { 3 } else { 2 };
        targets.lock().unwrap().clear();
        pass.store(completion_phase, Ordering::SeqCst);
        private
            .recover(&mut receiver, &mut requests, &refresh_again)
            .await
            .unwrap();
        assert!(apply_events().is_empty());
        assert!(
            matches!(
                private.observe_recovery(&mut receiver),
                RecoveryOutcome::Complete
            ),
            "phase {completion_phase} should complete after account/application observation"
        );
        if scoped_a {
            assert!(
                !a_targeted(),
                "phase 3 refetched a canonically applied fill"
            );
        }
        assert!(
            private
                .state
                .lock()
                .unwrap()
                .registry
                .lock()
                .unwrap()
                .notices()
                .is_empty()
        );

        if still_stale {
            targets.lock().unwrap().clear();
            pass.store(completion_phase + 1, Ordering::SeqCst);
            private
                .recover(&mut receiver, &mut requests, &refresh_again)
                .await
                .unwrap();
            assert!(apply_events().is_empty());
            assert!(
                matches!(
                    private.observe_recovery(&mut receiver),
                    RecoveryOutcome::Complete
                ),
                "replay must complete with both fills already covered"
            );
            if scoped_a {
                assert!(!a_targeted(), "replay refetched a canonically applied fill");
            }
        }
        assert_eq!(exposure(), final_exposure);
        assert_eq!(unsettled(), final_cash);
        if independent_a {
            assert_independent_totals(Decimal::ONE, Decimal::ONE, Decimal::new(6123, 4));
        }
        private.ws_client.stop().await.unwrap();
        http.abort();
        socket.abort();
    }

    #[cfg(not(all(feature = "simulation", madsim)))]
    struct RecoveryResponses {
        fixtures: serde_json::Value,
        order: serde_json::Value,
        fill: serde_json::Value,
        position: serde_json::Value,
        archived: bool,
        bound: bool,
    }

    #[cfg(not(all(feature = "simulation", madsim)))]
    impl RecoveryResponses {
        fn response(&self, target: &str) -> (u16, serde_json::Value) {
            let ticker = self.order["ticker"].as_str().unwrap();
            let resting = self.order["status"] == "resting";
            let no_fills = self.order["fill_count_fp"] == "0.00";
            let path = target.split('?').next().unwrap();

            let (status, body) = match path {
                "/account/limits" => (200, self.fixtures["limits"].clone()),
                "/account/endpoint_costs" => (200, self.fixtures["costs"].clone()),
                "/historical/cutoff" => (200, self.fixtures["cutoff"].clone()),
                "/portfolio/orders" if resting && target.contains("status=resting") => (
                    200,
                    serde_json::json!({"orders": [self.order], "cursor":""}),
                ),
                "/portfolio/orders" | "/historical/orders"
                    if target.contains("min_ts=") || target.contains("status=resting") =>
                {
                    (200, self.fixtures["empty_orders"].clone())
                }
                "/portfolio/orders" | "/historical/orders" => {
                    assert!(
                        target.contains(&format!("ticker={ticker}")),
                        "unbounded archive query {target}"
                    );

                    (
                        200,
                        serde_json::json!({"orders": [self.order], "cursor":""}),
                    )
                }
                "/portfolio/fills" | "/historical/fills"
                    if self.bound && (no_fills || !target.contains("ticker=")) =>
                {
                    (200, self.fixtures["empty_fills"].clone())
                }
                "/portfolio/fills" | "/historical/fills" => {
                    (200, serde_json::json!({"fills": [self.fill], "cursor":""}))
                }
                "/portfolio/positions" if !target.contains("settlement_status=settled") => {
                    let positions = if resting {
                        vec![self.position.clone()]
                    } else {
                        Vec::new()
                    };

                    (
                        200,
                        serde_json::json!({"market_positions":positions,"event_positions":[],"cursor":""}),
                    )
                }
                "/portfolio/positions" | "/historical/positions" => {
                    assert!(
                        target.contains(&format!("ticker={ticker}")),
                        "unbounded position history {target}"
                    );

                    (
                        200,
                        serde_json::json!({"market_positions":[self.position],"event_positions":[],"cursor":""}),
                    )
                }
                _ if path.starts_with("/portfolio/orders/") => {
                    if self.archived {
                        (404, serde_json::json!({}))
                    } else {
                        (200, serde_json::json!({"order":self.order}))
                    }
                }
                _ => panic!("unexpected target {target}"),
            };

            (status, body)
        }
    }

    /// Test-only acknowledgement for a venue write. GET recovery replies stay on `reply`.
    #[cfg(not(all(feature = "simulation", madsim)))]
    fn write_ack(method: &str, target: &str, body: &str, ts_ms: i64) -> serde_json::Value {
        let path = target.split('?').next().unwrap_or(target);
        let parsed: serde_json::Value =
            serde_json::from_str(body).unwrap_or_else(|_| serde_json::json!({}));
        let segments: Vec<&str> = path.split('/').filter(|part| !part.is_empty()).collect();
        let order_id = segments
            .get(3)
            .copied()
            .filter(|_| segments.first() == Some(&"portfolio"))
            .unwrap_or("ack-order");
        if method == "POST" && path.ends_with("/batched") {
            let orders = parsed
                .get("orders")
                .and_then(serde_json::Value::as_array)
                .cloned()
                .unwrap_or_default();
            let orders: Vec<_> = orders
                .iter()
                .enumerate()
                .map(|(index, order)| {
                    let count = order
                        .get("count")
                        .cloned()
                        .unwrap_or_else(|| serde_json::json!("0.00"));
                    let client_order_id = order
                        .get("client_order_id")
                        .cloned()
                        .unwrap_or_else(|| serde_json::json!(""));
                    let order_id = client_order_id
                        .as_str()
                        .filter(|id| !id.is_empty())
                        .map(|id| serde_json::json!(id))
                        .unwrap_or_else(|| serde_json::json!(format!("ack-{index}")));
                    serde_json::json!({
                        "order_id": order_id,
                        "client_order_id": client_order_id,
                        "fill_count": "0.00",
                        "remaining_count": count,
                        "ts_ms": ts_ms,
                    })
                })
                .collect();
            return serde_json::json!({ "orders": orders });
        }
        if method == "POST" && path.ends_with("/amend") {
            let mut ack = serde_json::json!({
                "order_id": order_id,
                "ts_ms": ts_ms,
                "remaining_count": parsed.get("count").cloned().unwrap_or(serde_json::json!("0.00")),
            });
            if let Some(id) = parsed
                .get("client_order_id")
                .and_then(serde_json::Value::as_str)
                .filter(|id| !id.is_empty())
            {
                ack["client_order_id"] = serde_json::json!(id);
            }
            return ack;
        }
        if method == "POST" && path.ends_with("/decrease") {
            return serde_json::json!({
                "order_id": order_id,
                "remaining_count": "0.00",
                "ts_ms": ts_ms,
            });
        }
        if method == "DELETE" {
            return serde_json::json!({
                "order_id": order_id,
                "reduced_by": "0.10",
                "ts_ms": ts_ms,
            });
        }
        let count = parsed
            .get("count")
            .cloned()
            .unwrap_or_else(|| serde_json::json!("0.00"));
        let client_order_id = parsed
            .get("client_order_id")
            .cloned()
            .unwrap_or_else(|| serde_json::json!(""));
        let order_id = client_order_id
            .as_str()
            .filter(|id| !id.is_empty())
            .map(|id| serde_json::json!(id))
            .unwrap_or_else(|| serde_json::json!("ack-create"));
        serde_json::json!({
            "order_id": order_id,
            "fill_count": "0.00",
            "remaining_count": count,
            "ts_ms": ts_ms,
            "client_order_id": client_order_id,
        })
    }

    #[cfg(not(all(feature = "simulation", madsim)))]
    async fn serve_recovery(
        listener: tokio::net::TcpListener,
        observed: Arc<Mutex<Vec<String>>>,
        reply: impl Fn(&str) -> (u16, serde_json::Value) + Send + 'static,
    ) {
        serve_recovery_with_gate(listener, observed, None, reply).await;
    }

    #[cfg(not(all(feature = "simulation", madsim)))]
    async fn serve_recovery_with_cutoff(
        listener: tokio::net::TcpListener,
        observed: Arc<Mutex<Vec<String>>>,
        cutoff: Option<tokio::sync::mpsc::UnboundedSender<CutoffArrival>>,
        reply: impl Fn(&str) -> (u16, serde_json::Value) + Send + 'static,
    ) {
        let gate = cutoff.map(|arrivals| ("/historical/cutoff".into(), arrivals));
        serve_recovery_with_gate(listener, observed, gate, reply).await;
    }

    #[cfg(not(all(feature = "simulation", madsim)))]
    async fn serve_recovery_with_gate(
        listener: tokio::net::TcpListener,
        observed: Arc<Mutex<Vec<String>>>,
        gate: Option<(String, tokio::sync::mpsc::UnboundedSender<CutoffArrival>)>,
        reply: impl Fn(&str) -> (u16, serde_json::Value) + Send + 'static,
    ) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let mut collection = 0;
        'connections: loop {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            while !request.ends_with(b"\r\n\r\n") {
                match socket.read_u8().await {
                    Ok(byte) => request.push(byte),
                    Err(error)
                        if matches!(
                            error.kind(),
                            std::io::ErrorKind::UnexpectedEof | std::io::ErrorKind::ConnectionReset
                        ) =>
                    {
                        // Disconnect can cancel an execution read before its request is complete.
                        continue 'connections;
                    }
                    Err(error) => panic!("reading recovery request: {error}"),
                }
            }

            let request = String::from_utf8(request).unwrap();
            let head = request.lines().next().unwrap();
            let mut parts = head.split_whitespace();
            let method = parts.next().unwrap();
            let target = parts.next().unwrap();
            if method != "GET" && method != "HEAD" {
                let mut length = 0usize;
                for line in request.lines() {
                    if let Some(rest) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                        length = rest.trim().parse().unwrap_or(0);
                    }
                }
                let mut payload = vec![0u8; length];
                if length > 0 {
                    socket.read_exact(&mut payload).await.unwrap();
                }
                let payload = String::from_utf8_lossy(&payload);
                observed.lock().unwrap().push(format!("{method} {target}"));
                let body = write_ack(method, target, &payload, 1_792_800_000_000).to_string();
                let response = format!(
                    "HTTP/1.1 200 Response\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                socket.write_all(response.as_bytes()).await.unwrap();
                continue;
            }
            observed.lock().unwrap().push(target.to_owned());
            let (status, body) = reply(target);
            let body = body.to_string();
            let response = format!(
                "HTTP/1.1 {status} Response\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            if let Some((path, arrivals)) = &gate
                && target.split('?').next() == Some(path.as_str())
            {
                collection += 1;
                let (release, released) = tokio::sync::oneshot::channel();
                arrivals
                    .send(CutoffArrival {
                        collection,
                        release,
                    })
                    .unwrap();
                tokio::spawn(async move {
                    if released.await.is_ok() {
                        let _ = socket.write_all(response.as_bytes()).await;
                    }
                });
                continue;
            }
            if let Err(error) = socket.write_all(response.as_bytes()).await {
                assert!(
                    matches!(
                        error.kind(),
                        std::io::ErrorKind::BrokenPipe | std::io::ErrorKind::ConnectionReset
                    ),
                    "writing recovery response: {error}"
                );
            }
        }
    }

    #[cfg(not(all(feature = "simulation", madsim)))]
    #[rstest]
    #[case::identical(None, "last", None)]
    #[case::conflicting_revenue(
        Some("revenue_dollars"),
        "",
        Some("parse error: conflicting execution record")
    )]
    #[case::conflicting_value(
        Some("value_dollars"),
        "",
        Some("parse error: conflicting execution record")
    )]
    #[case::incomplete(None, "next", Some("pagination failed: repeated cursor"))]
    #[tokio::test]
    async fn settlement_recovery_requires_complete_consistent_pages(
        #[case] changed_field: Option<&str>,
        #[case] continuation: &str,
        #[case] error: Option<&str>,
    ) {
        use serde_json::{Value, json};

        let fixtures: Value =
            serde_json::from_str(include_str!("../../test_data/rest_responses.json")).unwrap();
        let definitions: Value =
            serde_json::from_str(include_str!("../../test_data/instruments.json")).unwrap();
        let mut market = definitions["definitions"]["settled"]["market"].clone();
        market["status"] = "finalized".into();
        let ticker = market["ticker"].as_str().unwrap();
        let mut position = fixtures["positions"]["market_positions"][0].clone();
        position["ticker"] = market["ticker"].clone();
        position["exchange_index"] = market["exchange_index"].clone();
        position["last_updated_ts"] = market["settlement_ts"].clone();
        let mut fill = fixtures["fills"]["fills"][0].clone();
        fill["ticker"] = market["ticker"].clone();
        let snapshot = KalshiExecutionSnapshot {
            orders: Vec::new(),
            fills: vec![serde_json::from_value(fill).unwrap()],
            positions: Vec::new(),
            positions_settled: vec![serde_json::from_value(position).unwrap()],
            cutoff: serde_json::from_value(fixtures["cutoff"].clone()).unwrap(),
            lookback_start: None,
            ts_init: UnixNanos::from(u64::MAX - 1000),
        };

        let mut record = fixtures["settlements"]["settlements"][0].clone();
        record["ticker"] = market["ticker"].clone();
        record["exchange_index"] = market["exchange_index"].clone();
        record["settled_time"] = market["settlement_ts"].clone();
        record["revenue_dollars"] = "3.259901".into();
        record["value_dollars"] = "1.000000".into();
        let mut foreign = record.clone();
        foreign["exchange_index"] = 3.into();
        foreign["yes_count_fp"] = "99.00".into();
        let mut replay = record.clone();
        if let Some(field) = changed_field {
            replay[field] = "0.123456".into();
        }

        let first = format!("/portfolio/settlements?ticker={ticker}&subaccount=7");
        let second = format!("/portfolio/settlements?ticker={ticker}&cursor=next&subaccount=7");
        let last = format!("/portfolio/settlements?ticker={ticker}&cursor=last&subaccount=7");
        let market_path = format!("/markets/{ticker}");
        let replies = HashMap::from([
            (market_path, json!({"market": market})),
            ("/account/limits".into(), fixtures["limits"].clone()),
            ("/account/endpoint_costs".into(), fixtures["costs"].clone()),
            (
                first.clone(),
                json!({"settlements": [record, foreign], "cursor": "next"}),
            ),
            (
                second.clone(),
                json!({"settlements": [replay], "cursor": continuation}),
            ),
            (last.clone(), fixtures["empty_settlements"].clone()),
        ]);

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let transport = KalshiDataClientConfig {
            api_key_id: Some("settlement-test".into()),
            private_key: Some(keys::ed25519_pkcs8().into()),
            base_url_http: Some(format!("http://{}", listener.local_addr().unwrap()).into()),
            ..Default::default()
        };
        let mut private = stream(&transport);
        private.http = KalshiHttpClient::new_authenticated(&transport).unwrap();
        private.config.subaccount = 7;
        private.config.exchange_index = 2;
        let requests = Arc::new(Mutex::new(Vec::new()));
        let server = tokio::spawn(serve_recovery(
            listener,
            Arc::clone(&requests),
            move |target| (200, replies[target].clone()),
        )); // tokio-import-ok

        let result = tokio::time::timeout(
            Duration::from_secs(5),
            private.prepare_settlements(&snapshot, None),
        )
        .await;
        server.abort();
        let result = result.unwrap();
        let mut expected = vec![first.as_str(), second.as_str()];
        if let Some(error) = error {
            assert_eq!(
                result
                    .err()
                    .expect("settlement collection must fail")
                    .to_string(),
                error
            );
        } else {
            let (settlements, _) = result.unwrap();
            assert_eq!(settlements.len(), 1);
            assert_eq!(settlements[0].0.net, Some(Decimal::new(-125, 2)));
            expected.push(&last);
        }

        let requests = requests.lock().unwrap();
        assert_eq!(
            requests
                .iter()
                .map(String::as_str)
                .filter(|target| target.starts_with("/portfolio/settlements"))
                .collect::<Vec<_>>(),
            expected,
        );
        assert!(
            requests
                .iter()
                .all(|target| !target.starts_with("/portfolio/balance"))
        );
    }

    #[cfg(not(all(feature = "simulation", madsim)))]
    #[rstest]
    #[case::transport_epoch(false)]
    #[case::settlement_signature(true)]
    #[tokio::test]
    async fn failed_recovery_publishes_no_account_state(#[case] settlement: bool) {
        use futures_util::StreamExt;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        tokio::time::timeout(Duration::from_secs(15), async {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let http_address = listener.local_addr().unwrap();
            let websocket = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let ws_address = websocket.local_addr().unwrap();
            let blocked = Arc::new(tokio::sync::Notify::new());
            let resume = Arc::new(tokio::sync::Notify::new());
            let reached = Arc::clone(&blocked);
            let release = Arc::clone(&resume);
            let mut fixtures: serde_json::Value = serde_json::from_str(include_str!("../../test_data/rest_responses.json")).unwrap();
            fixtures["balance"]["balance_dollars"] = "1.0001".into();
            let definitions: serde_json::Value = serde_json::from_str(include_str!("../../test_data/instruments.json")).unwrap();
            let market_json = &definitions["definitions"]["settled"]["market"];
            let market: crate::http::models::Market = serde_json::from_value(market_json.clone()).unwrap();
            let event = serde_json::from_value(definitions["definitions"]["settled"]["event"].clone()).unwrap();
            let instrument = crate::http::parse::parse_instrument(&market, &event, UnixNanos::from(1)).unwrap();
            let id = instrument.id;
            let settled_at = timestamp(&market.settlement_ts).unwrap();
            let mut position = fixtures["positions"]["market_positions"][0].clone();
            position["ticker"] = market.ticker.clone().into();
            position["position_fp"] = "0.00".into();
            position["exchange_index"] = 2.into();
            let settled_positions = serde_json::json!({"market_positions": [position], "event_positions": [], "cursor": ""});
            let market_reply = serde_json::json!({"market": market_json});

            let http = tokio::spawn(async move { // tokio-import-ok
                let mut paused = false;

                loop {
                    let (mut socket, _) = listener.accept().await.unwrap();
                    let mut request = Vec::new();
                    while !request.ends_with(b"\r\n\r\n") {
                        request.push(socket.read_u8().await.unwrap());
                    }

                    let request = String::from_utf8(request).unwrap();
                    let target = request.lines().next().unwrap().split_whitespace().nth(1).unwrap();
                    let path = target.split('?').next().unwrap();

                    let body = match path {
                        "/account/limits" => &fixtures["limits"],
                        "/account/endpoint_costs" => &fixtures["costs"],
                        "/portfolio/balance" => &fixtures["balance"],
                        "/historical/cutoff" => &fixtures["cutoff"],
                        "/portfolio/orders" | "/historical/orders" => {
                            if !paused {
                                paused = true;
                                reached.notify_one();
                                release.notified().await;
                            }

                            &fixtures["empty_orders"]
                        }
                        "/portfolio/fills" | "/historical/fills" => &fixtures["empty_fills"],
                        "/portfolio/positions" if settlement && target.contains("settlement_status=settled") => &settled_positions,
                        "/portfolio/positions" | "/historical/positions" => &fixtures["empty_positions"],
                        _ if settlement && path.starts_with("/markets/") => &market_reply,
                        _ => panic!("unexpected request {target}"),
                    }.to_string();

                    let response = format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",body.len());
                    socket.write_all(response.as_bytes()).await.unwrap();
                }
            });

            let sockets = tokio::spawn(async move { // tokio-import-ok

                loop {
                    let (socket, _) = websocket.accept().await.unwrap();
                    let mut ws_client = tokio_tungstenite::accept_async(socket).await.unwrap();
                    while ws_client.next().await.is_some() {}
                }
            });

            let transport = KalshiDataClientConfig {
                api_key_id: Some("epoch-test".into()),
                private_key: Some(keys::rsa_pkcs8().into()),
                base_url_http: Some(format!("http://{http_address}").into()),
                base_url_ws: Some(format!("ws://{ws_address}/ws").into()),
                ..Default::default()
            };

            let mut private = stream(&transport);
            private.http = KalshiHttpClient::new_authenticated(&transport).unwrap();
            let (ws_client, _transport_events) = KalshiWebSocketClient::new(transport).unwrap();
            ws_client.connect().await.unwrap();
            let epoch = ws_client.connection_epoch().unwrap();
            private.ws_client = ws_client.clone();
            if settlement {
                private.config.exchange_index = 2;
                private.definitions.write().unwrap().insert(id, instrument);
                let mut state = private.state.lock().unwrap();
                state.epoch = Some(epoch);
                state.positions.insert(id, Decimal::ONE);
                super::super::account::fixtures::seed_total(&mut state.ledger, Decimal::new(10001, 4), UnixNanos::default()).unwrap();
                state.barrier.lock().unwrap().prepare(id, Decimal::ZERO, settled_at, Decimal::ONE).unwrap();
            }

            let (output, mut events) = tokio::sync::mpsc::unbounded_channel();
            private.emitter.set_sender(output);
            let (_pending, mut receiver) = tokio::sync::mpsc::unbounded_channel();
            let (_commands, mut requests) = tokio::sync::mpsc::unbounded_channel();
            let refresh_again = std::sync::atomic::AtomicBool::new(false);
            let mut recovery =
                Box::pin(private.recover(&mut receiver, &mut requests, &refresh_again));
            tokio::select! {
                result = &mut recovery => panic!("recovery finished before blocked collection: {result:?}"),
                () = blocked.notified() => {},
            }

            let expected = if settlement {
                let mut state = private.state.lock().unwrap();
                state.ledger.reserve(ClientOrderId::from("overlap"), Decimal::new(1, 1)).unwrap();
                "settlement signature changed".to_owned()
            } else {
                ws_client.stop().await.unwrap();
                ws_client.connect().await.unwrap();
                assert_ne!(ws_client.connection_epoch(), Some(epoch));
                "private transport changed during collection".to_owned()
            };

            resume.notify_one();
            assert_eq!(recovery.await.unwrap_err().to_string(), expected);
            assert!(events.try_recv().is_err(), "failed recovery emitted account state");
            assert_eq!(private.state.lock().unwrap().barrier.lock().unwrap().is_blocked(), settlement);

            ws_client.stop().await.unwrap();
            http.abort();
            sockets.abort();
        }).await.unwrap();
    }

    #[cfg(not(all(feature = "simulation", madsim)))]
    #[rstest]
    #[case::covered_notice(true, false)]
    #[case::uncovered_notice(false, false)]
    #[case::report_admitted_during_pass(true, true)]
    #[tokio::test]
    async fn settlement_waits_for_rest_to_cover_notices_and_reports(
        #[case] covered: bool,
        #[case] admitted: bool,
    ) {
        use futures_util::StreamExt;

        tokio::time::timeout(Duration::from_secs(15), async {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let http_address = listener.local_addr().unwrap();
            let websocket = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let ws_address = websocket.local_addr().unwrap();
            let mut fixtures: serde_json::Value =
                serde_json::from_str(include_str!("../../test_data/rest_responses.json")).unwrap();
            fixtures["balance"]["balance_dollars"] = "1.0001".into();
            let definitions: serde_json::Value =
                serde_json::from_str(include_str!("../../test_data/instruments.json")).unwrap();
            let market_json = definitions["definitions"]["settled"]["market"].clone();
            let market: crate::http::models::Market =
                serde_json::from_value(market_json.clone()).unwrap();
            let event =
                serde_json::from_value(definitions["definitions"]["settled"]["event"].clone())
                    .unwrap();
            let instrument =
                crate::http::parse::parse_instrument(&market, &event, UnixNanos::from(1))
                    .unwrap();
            let id = instrument.id;
            let mut position = fixtures["positions"]["market_positions"][0].clone();
            position["ticker"] = market.ticker.clone().into();
            position["position_fp"] = "0.00".into();
            position["exchange_index"] = 2.into();
            let settled = serde_json::json!({"market_positions": [position], "event_positions": [], "cursor": ""});
            let market_reply = serde_json::json!({"market": market_json});

            let transport = KalshiDataClientConfig {
                api_key_id: Some("settlement-test".into()),
                private_key: Some(keys::rsa_pkcs8().into()),
                base_url_http: Some(format!("http://{http_address}").into()),
                base_url_ws: Some(format!("ws://{ws_address}/ws").into()),
                ..Default::default()
            };

            let mut private = stream(&transport);
            let admission = Arc::clone(&private.state);

            let server = serve_recovery(listener, Arc::default(), move |target| {
                let path = target.split('?').next().unwrap();
                let body = match path {
                    "/account/limits" => &fixtures["limits"],
                    "/account/endpoint_costs" => &fixtures["costs"],
                    "/portfolio/balance" => &fixtures["balance"],
                    "/historical/cutoff" => &fixtures["cutoff"],
                    "/portfolio/orders" | "/historical/orders" => &fixtures["empty_orders"],
                    "/portfolio/fills" | "/historical/fills" => {
                        // A report query admits evidence after the pass began its REST reads
                        admission.lock().unwrap().reports_admitted |= admitted;
                        &fixtures["empty_fills"]
                    }
                    "/portfolio/positions" if target.contains("settlement_status=settled") => {
                        &settled
                    }
                    "/portfolio/positions" | "/historical/positions" => {
                        &fixtures["empty_positions"]
                    }
                    _ if path.starts_with("/markets/") => &market_reply,
                    _ => panic!("unexpected request {target}"),
                };

                (200, body.clone())
            });

            let http = tokio::spawn(server); // tokio-import-ok

            let sockets = tokio::spawn(async move { // tokio-import-ok
                loop {
                    let (socket, _) = websocket.accept().await.unwrap();
                    let mut ws_client = tokio_tungstenite::accept_async(socket).await.unwrap();
                    while ws_client.next().await.is_some() {}
                }
            });

            private.http = KalshiHttpClient::new_authenticated(&transport).unwrap();
            let (ws_client, _transport_events) = KalshiWebSocketClient::new(transport).unwrap();
            ws_client.connect().await.unwrap();
            private.ws_client = ws_client.clone();
            private.config.exchange_index = 2;
            private.definitions.write().unwrap().insert(id, instrument);

            // The cached flat exposure is stale while REST lacks the notified position
            let messages: serde_json::Value =
                serde_json::from_str(include_str!("../../test_data/websocket_messages.json"))
                    .unwrap();
            let mut notice = messages["position_notice"].clone();
            notice["msg"]["market_ticker"] = market.ticker.clone().into();
            notice["msg"]["position_fp"] = if covered { "0.00" } else { "0.75" }.into();
            notice["msg"]["volume_fp"] = "0.00".into();
            notice["msg"]["realized_pnl_dollars"] = "-0.070007".into();
            notice["msg"]["fees_paid_dollars"] = "0.040004".into();
            let notice = serde_json::from_value(notice).unwrap();

            {
                let mut state = private.state.lock().unwrap();
                super::super::account::fixtures::seed_total(
                    &mut state.ledger, Decimal::new(10001, 4), UnixNanos::default(),
                ).unwrap();
                state.positions.insert(id, Decimal::ZERO);
                state.test_notice(&notice, false).unwrap();
                // Reports admitted before the pass begins its REST reads fall inside its window
                state.reports_admitted = true;
            }

            let (output, mut events) = tokio::sync::mpsc::unbounded_channel();
            private.emitter.set_sender(output);
            let (_pending, mut receiver) = tokio::sync::mpsc::unbounded_channel();
            let (_commands, mut requests) = tokio::sync::mpsc::unbounded_channel();
            let refresh_again = std::sync::atomic::AtomicBool::new(false);
            let outcome = private
                .recover(&mut receiver, &mut requests, &refresh_again)
                .await;
            let settles = covered && !admitted;

            {
                let state = private.state.lock().unwrap();
                assert_eq!(
                    outcome.as_ref().err().map(ToString::to_string),
                    admitted.then(|| "execution reports were admitted during recovery".to_owned())
                );
                assert!(
                    !matches!(outcome, Ok(RecoveryOutcome::Complete)),
                    "the due account keeps the covered pass closed: {outcome:?}"
                );
                assert_eq!(state.barrier.lock().unwrap().sealed(id), settles);
                assert_eq!(state.notices_positions.contains_key(&id), !settles);
            }

            if settles {
                let event = events.try_recv().expect("due account");
                let nautilus_common::messages::ExecutionEvent::Account(state) = event else {
                    panic!("due event is the reported Cash account");
                };
                let mut cache = Cache::default();
                cache
                    .add_account(AccountAny::from(state.clone()))
                    .expect("due account");
                observe_delivered_account(&mut private.state.lock().unwrap(), &cache, &state);
                let opened = private.observe_recovery(&mut receiver);
                assert!(
                    matches!(opened, RecoveryOutcome::Complete),
                    "observing the due account opens the sealed pass: {opened:?}"
                );
                assert!(private.state.lock().unwrap().barrier.lock().unwrap().sealed(id));
            }

            ws_client.stop().await.unwrap();
            http.abort();
            sockets.abort();
        })
        .await
        .unwrap();
    }

    #[cfg(not(all(feature = "simulation", madsim)))]
    #[tokio::test]
    async fn released_closes_do_not_repeat_metadata_reads_or_lose_late_fill_protection() {
        use std::sync::atomic::AtomicUsize;

        use nautilus_common::cache::Cache;
        use nautilus_model::{data::InstrumentClose, enums::InstrumentCloseType, types::Price};

        tokio::time::timeout(Duration::from_secs(5), async {
            let definitions: serde_json::Value =
                serde_json::from_str(include_str!("../../test_data/instruments.json")).unwrap();
            let mut market = definitions["definitions"]["settled"]["market"].clone();
            market["status"] = "finalized".into();
            let ticker = market["ticker"].as_str().unwrap();
            let id = crate::common::parse::parse_instrument_id(ticker).unwrap();
            let ts_event = timestamp(&Field::Value(
                market["settlement_ts"].as_str().unwrap().parse().unwrap(),
            ))
            .unwrap();

            let close = InstrumentClose::new(
                id,
                Price::from("1.000000"),
                InstrumentCloseType::ContractExpired,
                ts_event,
                ts_event,
            );

            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();

            let transport = KalshiDataClientConfig {
                base_url_http: Some(format!("http://{}", listener.local_addr().unwrap()).into()),
                ..Default::default()
            };

            let requests = Arc::new(Mutex::new(Vec::new()));
            let reads = Arc::new(AtomicUsize::new(0));
            let observed = Arc::clone(&reads);
            let server = serve_recovery(listener, requests, move |_| {
                observed.fetch_add(1, Ordering::SeqCst);
                (200, serde_json::json!({"market":market}))
            });

            let server = tokio::spawn(server); // tokio-import-ok

            let mut stream = stream(&transport);
            stream.config.exchange_index = 2;
            let barrier = Arc::clone(&stream.state.lock().unwrap().barrier);
            stream
                .state
                .lock()
                .unwrap()
                .positions
                .insert(id, Decimal::ZERO);
            let mut cache = Cache::default();
            cache.add_instrument_close(close).unwrap();
            barrier.lock().unwrap().track(id);
            barrier
                .lock()
                .unwrap()
                .observe(&cache, stream.emitter.account_id(), &HashSet::new(), None);
            let fixtures: serde_json::Value =
                serde_json::from_str(include_str!("../../test_data/rest_responses.json")).unwrap();

            let snapshot = KalshiExecutionSnapshot {
                orders: Vec::new(),
                fills: Vec::new(),
                positions: Vec::new(),
                positions_settled: Vec::new(),
                cutoff: serde_json::from_value(fixtures["cutoff"].clone()).unwrap(),
                lookback_start: None,
                ts_init: UnixNanos::from(u64::MAX - 1000),
            };

            let mut batches = Vec::new();

            for _ in 0..3 {
                barrier.lock().unwrap().invalidate("next session");
                batches.push(stream.prepare_settlements(&snapshot, None).await.unwrap().0);
            }

            server.abort();
            assert_eq!(reads.load(Ordering::SeqCst), 0);
            assert!(batches.iter().all(Vec::is_empty));
            assert!(barrier.lock().unwrap().sealed(id));
            assert_eq!(
                barrier
                    .lock()
                    .unwrap()
                    .check_signature(id, Decimal::ZERO, ts_event)
                    .unwrap_err()
                    .to_string(),
                "settlement signature changed"
            );
            assert!(barrier.lock().unwrap().is_blocked());
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn explicit_fill_notice_does_not_rewind_recovery_to_older_orders() {
        use nautilus_model::{
            enums::OrderType,
            orders::builder::OrderTestBuilder,
            types::{Price, Quantity},
        };

        use crate::http::{
            models::{Event, Market},
            parse::parse_instrument,
        };

        let definitions: serde_json::Value =
            serde_json::from_str(include_str!("../../test_data/instruments.json")).unwrap();
        let market: Market =
            serde_json::from_value(definitions["definitions"]["live"]["market"].clone()).unwrap();
        let event: Event =
            serde_json::from_value(definitions["definitions"]["live"]["event"].clone()).unwrap();
        let instrument = parse_instrument(&market, &event, UnixNanos::from(1)).unwrap();
        let id = instrument.id;
        let mut private = stream(&KalshiDataClientConfig::default());
        private.config.exchange_index = 3;
        private.definitions.write().unwrap().insert(id, instrument);
        let order = OrderTestBuilder::new(OrderType::Limit)
            .instrument_id(id)
            .quantity(Quantity::from("1.00"))
            .price(Price::from("0.600000"))
            .build();
        private.state.lock().unwrap().restore(order);
        let start = UnixNanos::from(1_792_800_000_000_000_000);
        private.state.lock().unwrap().start = start;

        let mut fill_notice = serde_json::from_str::<serde_json::Value>(include_str!(
            "../../test_data/websocket_messages.json"
        ))
        .unwrap()["fill"]
            .clone();
        fill_notice["msg"]["market_ticker"] = serde_json::json!(id.symbol.as_str());
        fill_notice["msg"]["ts"] = serde_json::json!(start.as_u64() / 1_000_000_000);
        fill_notice["msg"]["subaccount"] = 0.into();
        fill_notice["msg"]["exchange_index"] = 3.into();
        let fill_notice = serde_json::from_value(fill_notice).unwrap();
        assert!(private.test_notice(fill_notice).unwrap());

        let mut position_notice = serde_json::from_str::<serde_json::Value>(include_str!(
            "../../test_data/websocket_messages.json"
        ))
        .unwrap()["position_small"]
            .clone();
        position_notice["msg"]["market_ticker"] = serde_json::json!(id.symbol.as_str());
        position_notice["msg"]["subaccount"] = 0.into();
        let position_notice = serde_json::from_value(position_notice).unwrap();
        assert!(private.test_notice(position_notice).unwrap());

        private.rewind_position_notices();

        assert_eq!(private.state.lock().unwrap().start, start);
    }

    #[cfg(not(all(feature = "simulation", madsim)))]
    #[rstest]
    #[case(2, false, false)]
    #[case(3, false, true)]
    #[case(3, true, true)]
    #[tokio::test]
    async fn position_notification_scope_uses_confirmed_market_shard(
        #[case] shard: i32,
        #[case] owned: bool,
        #[case] retained: bool,
    ) {
        use nautilus_model::{
            enums::OrderType,
            orders::builder::OrderTestBuilder,
            types::{Price, Quantity},
        };
        let definitions: serde_json::Value =
            serde_json::from_str(include_str!("../../test_data/instruments.json")).unwrap();
        let mut market = definitions["definitions"]["live"]["market"].clone();
        market["exchange_index"] = shard.into();
        let ticker = market["ticker"].as_str().unwrap().to_string();
        let id = crate::common::parse::parse_instrument_id(&ticker).unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();

        let transport = KalshiDataClientConfig {
            base_url_http: Some(format!("http://{}", listener.local_addr().unwrap()).into()),
            ..Default::default()
        };

        let requests = Arc::new(Mutex::new(Vec::new()));
        let observed = Arc::clone(&requests);

        let fixtures: serde_json::Value =
            serde_json::from_str(include_str!("../../test_data/rest_responses.json")).unwrap();

        let server = serve_recovery(listener, observed, move |target| {
            let body = if target.starts_with("/markets/") {
                serde_json::json!({"market":market})
            } else if target.starts_with("/account/limits") {
                fixtures["limits"].clone()
            } else if target.starts_with("/account/endpoint_costs") {
                fixtures["costs"].clone()
            } else if target.starts_with("/historical/cutoff") {
                fixtures["cutoff"].clone()
            } else if target.contains("/orders?") {
                fixtures["empty_orders"].clone()
            } else if target.contains("/fills?") {
                fixtures["empty_fills"].clone()
            } else if target.contains("/positions?") {
                fixtures["empty_positions"].clone()
            } else {
                panic!("unexpected request {target}")
            };

            (200, body)
        });

        let server = tokio::spawn(server); // tokio-import-ok

        let mut stream = stream(&transport);
        stream.config.exchange_index = 3;
        let start = UnixNanos::from(1_792_800_000_000_000_000);

        if owned {
            let order = OrderTestBuilder::new(OrderType::Limit)
                .instrument_id(id)
                .quantity(Quantity::from("1.00"))
                .price(Price::from("0.600000"))
                .build();
            stream.state.lock().unwrap().restore(order);
        }

        stream.state.lock().unwrap().start = start;

        let mut notice = serde_json::from_str::<serde_json::Value>(include_str!(
            "../../test_data/websocket_messages.json"
        ))
        .unwrap()["position_refreshed"]
            .clone();
        notice["msg"]["market_ticker"] = serde_json::json!(ticker);
        let fields = notice["msg"].as_object_mut().unwrap();
        fields.remove("exchange_index");
        fields.insert("subaccount".to_owned(), 0.into());
        let notice = stream.test_admit(serde_json::from_value(notice).unwrap());

        stream.ready.store(true, Ordering::Release);
        let session = stream.state.lock().unwrap().session.clone();
        assert_eq!(stream.notice(notice, None).await.unwrap(), retained);
        assert_eq!(stream.state.lock().unwrap().session == session, !retained);
        assert_eq!(
            stream.state.lock().unwrap().start,
            start,
            "unscoped position notice must not rewind history"
        );
        stream.rewind_position_notices();
        assert_eq!(
            stream.state.lock().unwrap().start,
            if owned { UnixNanos::from(0) } else { start }
        );

        if !retained {
            let private = KalshiDataClientConfig {
                api_key_id: Some("scoped-test-key".into()),
                private_key: Some(keys::rsa_pkcs8().into()),
                ..transport.clone()
            };

            stream.http = KalshiHttpClient::new_authenticated(&private).unwrap();
            let recovery_start = stream.state.lock().unwrap().start;
            let (snapshot, _, _) = collect_recovery_snapshot(
                &stream.http,
                &stream.config.account_query(),
                recovery_start,
                &[],
                &[],
                &HashMap::new(),
                None,
                &[],
                None,
            )
            .await
            .unwrap();
            assert_eq!(snapshot.lookback_start, Some(start));
            assert!(snapshot.orders.is_empty());
            assert!(snapshot.fills.is_empty());
        }

        server.abort();
        assert_eq!(
            stream.state.lock().unwrap().recovery_targets(),
            if retained { vec![id] } else { Vec::new() }
        );
        assert_eq!(stream.ready.load(Ordering::Acquire), !retained);
        let requests = requests.lock().unwrap();
        assert_eq!(requests[0], format!("/markets/{ticker}"));

        if retained {
            assert_eq!(requests.len(), 1);
        } else {
            let reads: Vec<_> = requests
                .iter()
                .filter(|target| {
                    (target.contains("/orders?") || target.contains("/fills?"))
                        && !target.contains("status=resting")
                })
                .collect();

            assert_eq!(reads.len(), 4);
            let min_ts = format!("min_ts={}", start.as_u64() / 1_000_000_000 - 1);
            assert!(reads.iter().all(|target| target.contains(&min_ts)));
            assert_eq!(requests.len(), 10);
        }
    }

    // Design:144-148. The populated-pass driver lives in this module so it can call
    // `recover` and `observe_recovery` and read the registry. A public poll is not a proof.
    #[cfg(not(all(feature = "simulation", madsim)))]
    include!("proof_tests.rs");

    #[cfg(not(all(feature = "simulation", madsim)))]
    #[rstest]
    #[case::position(false, 2)]
    #[case::order(true, 1)]
    #[tokio::test]
    async fn startup_unrelated_notice_cannot_extend_context_retry(
        #[case] order_error: bool,
        #[case] passes: usize,
    ) {
        use serde_json::json;

        let mut peer = ProofPeer::open_fill_socket().await;
        let (cutoff, arrived) = tokio::sync::mpsc::unbounded_channel();
        let venue = ScopedProofVenue::open_with_cutoff(Some(cutoff)).await;
        let mut cutoffs = ProofCutoffs {
            arrivals: arrived,
            seen: 0,
        };
        let state = Arc::new(Mutex::new(PrivateState::new()));
        venue.maker_partial(&peer.cached_order);
        {
            let mut books = venue.books.lock().unwrap();
            if order_error {
                let order = &mut books["orders"]["orders"][0];
                order["status"] = "canceled".into();
                order["client_order_id"] = "".into();
                order["created_time"] = order["last_update_time"].clone();
            } else {
                books["orders"]["orders"] = json!([]);
                books["fills"]["fills"] = json!([]);
            }
        }

        let mut private = peer.private;
        let mut transport = peer.transport;
        transport.base_url_http = venue.config.base_url_http.clone();
        private.http = KalshiHttpClient::new_authenticated(&transport).unwrap();
        private.instruments.insert(peer.instrument_id);
        private.state = Arc::clone(&state);
        let ready = Arc::clone(&private.ready);
        let intake = private.test_intake();
        let (startup, result) = tokio::sync::oneshot::channel();
        let fixtures: serde_json::Value =
            serde_json::from_str(include_str!("../../test_data/rest_responses.json")).unwrap();
        let send_notices = async {
            for (yes, no) in [("0.6000", "0.4000"), ("0.6100", "0.3900")]
                .into_iter()
                .take(passes)
            {
                let arrival = cutoffs.next(&venue).await;
                let now = jiff::Timestamp::now();
                let mut order = venue.maker_order_row(
                    &peer.cached_order,
                    Decimal::ZERO,
                    now,
                    &fixtures["order"]["order"],
                );
                order["order_id"] = "unrelated-order".into();
                order["client_order_id"] = "".into();
                order["created_time"] = now.to_string().into();
                order["last_updated_ts_ms"] = now.as_millisecond().into();
                order["yes_price_dollars"] = yes.into();
                order["no_price_dollars"] = no.into();
                let mut books = venue.books.lock().unwrap();
                let orders = books["orders"]["orders"].as_array_mut().unwrap();
                orders.truncate(usize::from(order_error));
                orders.push(order.clone());
                drop(books);
                peer.event_sender
                    .send(ExecutionEvent::Notice(intake(
                        serde_json::from_value(
                            json!({"type": "user_order", "sid": 1, "msg": order}),
                        )
                        .unwrap(),
                    )))
                    .unwrap();
                arrival.release();
            }
        };
        loop {
            let event = peer.ws_events.recv().await.unwrap();
            if matches!(event, ExecutionEvent::Ready { .. }) {
                peer.event_sender.send(event).unwrap();
                break;
            }
        }
        let worker = private.run(
            peer.receiver,
            peer.requests,
            CancellationToken::new(),
            startup,
        );
        tokio::time::timeout(Duration::from_secs(9), async {
            tokio::join!(worker, send_notices)
        })
        .await
        .unwrap_or_else(|_| {
            panic!(
                "startup worker timed out, requests {:?}",
                venue.targets.lock().unwrap()
            )
        });
        let e = result.await.unwrap().unwrap_err();
        assert!(
            matches!(
                (order_error, e.downcast_ref::<RecoveryContextError>()),
                (true, Some(RecoveryContextError::Order))
                    | (false, Some(RecoveryContextError::Position))
            ),
            "{e:#}"
        );
        assert!(!ready.load(Ordering::Acquire));
        assert!(peer.emitted.is_empty());
        {
            let mut state = state.lock().unwrap();
            assert_eq!(
                state.begin_recovery(),
                passes as u64,
                "worker must ingest every notice"
            );
            assert!(state.orders.is_empty());
            assert!(state.positions.is_empty());
        }
        let targets = venue.targets.lock().unwrap();
        let paths: Vec<_> = targets
            .iter()
            .map(|target| target.split('?').next().unwrap())
            .filter(|path| !matches!(*path, "/account/limits" | "/account/endpoint_costs"))
            .collect();
        assert_eq!(
            paths,
            [
                "/historical/cutoff",
                "/portfolio/orders",
                "/historical/orders",
                "/portfolio/orders",
                "/portfolio/fills",
                "/historical/fills",
                "/portfolio/positions",
            ]
            .repeat(passes),
            "{targets:?}"
        );
        peer.http_task.abort();
        peer.ws_task.abort();
    }

    #[cfg(not(all(feature = "simulation", madsim)))]
    #[rstest]
    #[case::missing("", false, 16)]
    #[case::live("/portfolio/positions", true, 18)]
    #[case::historical("/historical/positions", true, 18)]
    #[case::missing_count("/portfolio/positions", false, 18)]
    #[tokio::test]
    async fn startup_settlement_cannot_erase_observed_opening(
        #[case] tier: &'static str,
        #[case] count: bool,
        #[case] expected_gets: usize,
    ) {
        check_startup_opening_settlement(tier, count, expected_gets, None).await;
    }

    #[cfg(not(all(feature = "simulation", madsim)))]
    #[tokio::test]
    async fn startup_observed_opening_recovers_with_authoritative_settlement() {
        check_startup_opening_settlement("/portfolio/positions", true, 18, Some(-1)).await;
    }

    #[cfg(not(all(feature = "simulation", madsim)))]
    #[tokio::test]
    async fn startup_settlement_cannot_attribute_a_later_fill_to_the_opening() {
        check_startup_opening_settlement("/portfolio/positions", true, 18, Some(1)).await;
    }

    #[cfg(not(all(feature = "simulation", madsim)))]
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum HeldPrivateRead {
        Balance,
        Snapshot,
        PositionScope,
        Settlement,
        Definition,
        FailedSettlement,
    }

    #[cfg(not(all(feature = "simulation", madsim)))]
    #[rstest]
    #[case::balance(HeldPrivateRead::Balance)]
    #[case::snapshot(HeldPrivateRead::Snapshot)]
    #[case::position_scope(HeldPrivateRead::PositionScope)]
    #[case::settlement(HeldPrivateRead::Settlement)]
    #[case::definition(HeldPrivateRead::Definition)]
    #[case::failed_settlement(HeldPrivateRead::FailedSettlement)]
    #[tokio::test]
    async fn held_private_read_consumes_bad_and_valid_notices(
        #[case] read: HeldPrivateRead,
        #[values(false, true)] change_epoch: bool,
    ) {
        use HeldPrivateRead::*;
        use serde_json::{Value, json};

        use super::super::account::AccountRefresh;

        time::timeout(Duration::from_secs(15), async {
            let mut peer = ProofPeer::open_fill_socket().await;
            let live = peer.instrument_id;
            let defs: Value = serde_json::from_str(include_str!("../../test_data/instruments.json")).unwrap();
            let mut live_market = defs["definitions"]["live"]["market"].clone();
            let mut live_event = defs["definitions"]["live"]["event"].clone();
            let mut settled_market = defs["definitions"]["settled"]["market"].clone();
            let mut settled_event = defs["definitions"]["settled"]["event"].clone();
            let mut series = defs["series"].clone();
            for row in [&mut live_market, &mut live_event, &mut settled_market, &mut settled_event, &mut series["series"]] {
                row["exchange_index"] = 3.into();
            }
            let settled = parse_instrument_id(settled_market["ticker"].as_str().unwrap()).unwrap();
            let live_market_path = format!("/markets/{}", live.symbol);
            let settled_market_path = format!("/markets/{}", settled.symbol);
            let live_event_path = format!("/events/{}", live_market["event_ticker"].as_str().unwrap());
            let settled_event_path = format!("/events/{}", settled_market["event_ticker"].as_str().unwrap());

            let mut fixtures: Value = serde_json::from_str(include_str!("../../test_data/rest_responses.json")).unwrap();
            fixtures["balance"]["balance_dollars"] = "100.0000".into();
            fixtures["balance"]["updated_ts"] = 1792800000_u64.into();
            let is_settlement = matches!(read, Settlement | FailedSettlement);
            let mut settled_position = fixtures["positions"]["market_positions"][0].clone();
            settled_position["ticker"] = settled.symbol.as_str().into();
            settled_position["position_fp"] = "0.00".into();
            let settled_positions = json!({"market_positions": [settled_position], "event_positions": [], "cursor": ""});
            if is_settlement {
                peer.private.state.lock().unwrap().positions.insert(settled, Decimal::ONE);
            }
            if read == Definition {
                peer.private.definitions.write().unwrap().remove(&live);
            }

            let gated = match read {
                Balance => "/portfolio/balance",
                Snapshot => "/historical/cutoff",
                PositionScope | Settlement | FailedSettlement => settled_market_path.as_str(),
                Definition => live_event_path.as_str(),
            }.to_owned();
            let paths = Arc::new(Mutex::new(Vec::new()));
            let (reached, mut gates) = tokio::sync::mpsc::unbounded_channel();
            let repaired = Arc::new(AtomicBool::new(false));
            let restored_market = Arc::clone(&repaired);
            const MISSING_PARENT: &str = "held-missing-parent";
            if read == FailedSettlement {
                let mut books = peer.books.lock().unwrap();
                let mut fill = books.fills["fills"][0].clone();
                fill["trade_id"] = "held-parentless-fill".into();
                fill["fill_id"] = fill["trade_id"].clone();
                fill["order_id"] = MISSING_PARENT.into();
                books.fills["fills"].as_array_mut().unwrap().push(fill);
            }
            let books = Arc::clone(&peer.books);
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            peer.transport.base_url_http = Some(format!("http://{}", listener.local_addr().unwrap()).into());
            peer.private.http = KalshiHttpClient::new_authenticated(&peer.transport).unwrap();
            let server = tokio::spawn(serve_recovery_with_gate(
                listener,
                Arc::clone(&paths),
                Some((gated.clone(), reached)),
                move |target| {
                    let path = target.split('?').next().unwrap();
                    let books = books.lock().unwrap();
                    let body = match path {
                        "/account/limits" => fixtures["limits"].clone(),
                        "/account/endpoint_costs" => fixtures["costs"].clone(),
                        "/historical/cutoff" => fixtures["cutoff"].clone(),
                        "/portfolio/balance" => fixtures["balance"].clone(),
                        "/portfolio/orders" => books.orders.clone(),
                        "/portfolio/orders/held-missing-parent" => {
                            return (404, json!({"code": "not_found"}));
                        }
                        "/historical/orders" => fixtures["empty_orders"].clone(),
                        "/portfolio/fills" => books.fills.clone(),
                        "/historical/fills" => fixtures["empty_fills"].clone(),
                        "/portfolio/positions" if !target.contains("settlement_status=settled") => books.positions.clone(),
                        "/portfolio/positions" if is_settlement && target.contains(settled.symbol.as_str()) => settled_positions.clone(),
                        "/portfolio/positions" | "/historical/positions" => fixtures["empty_positions"].clone(),
                        path if path == live_market_path => json!({"market": live_market}),
                        path if path == settled_market_path => {
                            if read == FailedSettlement && !restored_market.load(Ordering::Acquire) {
                                return (403, json!({"code": "forbidden", "message": "settlement metadata refused"}));
                            }
                            json!({"market": settled_market})
                        }
                        path if path == live_event_path => json!({"event": live_event, "markets": []}),
                        path if path == settled_event_path => json!({"event": settled_event, "markets": []}),
                        path if path.starts_with("/series/") => series.clone(),
                        _ => panic!("unexpected HTTP request {target}"),
                    };
                    (200, body)
                },
            ));

            let state = Arc::clone(&peer.private.state);
            let ready = Arc::clone(&peer.private.ready);
            let ws = peer.ws.clone();
            let epoch = ws.connection_epoch().unwrap();
            let balance = (read == Balance).then(|| {
                let refresh = AccountRefresh {
                    config: peer.private.config.clone(),
                    http: peer.private.http.clone(),
                    emitter: peer.private.emitter.clone(),
                    state: Arc::clone(&state),
                    ws: ws.clone(),
                    cancellation: CancellationToken::new(),
                    ready: Arc::clone(&ready),
                };
                tokio::spawn(async move { refresh.refresh(false).await })
            });
            let intake = peer.private.test_intake();
            let enqueue = |message| {
                let notice = intake(serde_json::from_value(message).unwrap());
                peer.event_sender.send(ExecutionEvent::Notice(notice)).unwrap();
            };
            if read == PositionScope {
                enqueue(json!({
                    "type": "market_position", "sid": 1, "msg": {
                        "market_ticker": settled.symbol.as_str(), "subaccount": 0,
                        "position_fp": "0.37", "volume_fp": "0.37",
                        "realized_pnl_dollars": "0", "fees_paid_dollars": "0",
                    }
                }));
            }
            let (trade, fill_time) = if is_settlement {
                let books = peer.books.lock().unwrap();
                let fill = &books.fills["fills"][0];
                let created: jiff::Timestamp = fill["created_time"].as_str().unwrap().parse().unwrap();
                (TradeId::from(fill["trade_id"].as_str().unwrap()), created.as_second() as u64)
            } else {
                (TradeId::from("held-recovery-fill"), TRADE_TWO_TS)
            };
            let sequence = || state.lock().unwrap().registry.lock().unwrap().notices()[&trade].sequence;
            let mut recovery = Box::pin(peer.private.recover(
                &mut peer.receiver, &mut peer.requests, &peer.refresh_again,
            ));
            let gate = if read == Balance {
                gates.recv().await.unwrap()
            } else {
                tokio::select! {
                    gate = gates.recv() => gate.unwrap(),
                    result = &mut recovery => panic!("{read:?} completed before the intended request: {result:?}"),
                }
            };
            assert_eq!(gate.collection, 1);
            let notified_order = (read == FailedSettlement).then(|| {
                let row = peer.books.lock().unwrap().orders["orders"][0].clone();
                enqueue(json!({"type": "user_order", "sid": 1, "msg": row}));
                let mut missing = row.clone();
                missing["order_id"] = MISSING_PARENT.into();
                missing["client_order_id"] = "".into();
                enqueue(json!({"type": "user_order", "sid": 1, "msg": missing}));
                row
            });
            for identity in [Value::Null, json!(trade.as_str())] {
                enqueue(json!({
                    "type": "fill", "sid": 1, "msg": {
                        "market_ticker": live.symbol.as_str(), "exchange_index": 3, "subaccount": 0,
                        "order_id": VENUE_ORDER, "trade_id": identity, "ts": fill_time,
                    }
                }));
            }
            assert_eq!(sequence(), 0);

            let before_release = tokio::select! {
                result = &mut recovery => {
                    assert_eq!(read, Balance, "recovery abandoned a held request: {result:?}");
                    Some(result)
                },
                () = async {
                    while sequence() == 0 {
                        time::sleep(Duration::from_millis(1)).await;
                    }
                } => None,
            };
            assert_ne!(sequence(), 0, "valid fill was still queued at {read:?}");
            assert!(!ready.load(Ordering::Acquire));
            if change_epoch {
                ws.stop().await.unwrap();
                ws.connect().await.unwrap();
                assert_ne!(ws.connection_epoch(), Some(epoch));
            }
            gate.release();
            let result = match before_release {
                Some(result) => result,
                None => (&mut recovery).await,
            };
            drop(recovery);
            let failure = result.unwrap_err();
            let diagnostic = format!("{failure:#}");
            assert!(diagnostic.contains("private fill notification lacks stable identity"), "{diagnostic}");
            if read == FailedSettlement && !change_epoch {
                assert!(failure.is::<crate::http::error::KalshiHttpError>(), "{diagnostic}");
                assert!(diagnostic.contains("REST recovery lacks a notified order"), "{diagnostic}");
                let coverage = failure.downcast_ref::<RecoveryDiagnostic>().unwrap();
                assert_eq!(coverage.stage, "snapshot order coverage");
                assert_eq!(coverage.error.to_string(), "REST recovery lacks a notified order");
                let mut earlier: crate::http::models::Order =
                    serde_json::from_value(notified_order.unwrap()).unwrap();
                let mut missing = earlier.clone();
                missing.order_id = MISSING_PARENT.into();
                missing.client_order_id.clear();
                earlier.last_update_time = earlier.created_time.clone();
                let mut state = state.lock().unwrap();
                let coverage = state.check_order_notices([&earlier, &missing], u64::MAX);
                assert_eq!(
                    coverage.unwrap_err().to_string(),
                    "REST order does not yet cover notified update time",
                    "the usable order row must keep its confirmation across preparation failure",
                );
                assert_eq!(
                    state.external_order_requirements().get(&VenueOrderId::from(MISSING_PARENT)),
                    Some(&Some(live)),
                    "the missing fill parent must remain in the next recovery scope",
                );
            }
            if let Some(balance) = balance {
                let result = balance.await.unwrap();
                if change_epoch {
                    assert!(format!("{:#}", result.unwrap_err()).contains("account transport changed"));
                } else {
                    assert!(result.unwrap());
                }
            } else {
                assert!(peer.emitted.try_recv().is_err(), "failed recovery emitted execution evidence");
            }
            assert!(!ready.load(Ordering::Acquire));
            assert!(!state.lock().unwrap().notices_positions.contains_key(&settled));
            if read == Definition {
                assert_eq!(peer.private.definitions.read().unwrap().contains_key(&live), !change_epoch);
            }
            {
                let paths = paths.lock().unwrap();
                let count = paths.iter().filter(|target| target.split('?').next() == Some(gated.as_str())).count();
                assert_eq!(count, 1, "held request was replaced: {paths:?}");
                if read == Snapshot && !change_epoch {
                    assert!(paths.iter().any(|target| target.starts_with("/portfolio/positions?")), "{paths:?}");
                }
                if matches!(read, Definition | Settlement) {
                    assert!(paths.iter().any(|target| target.starts_with("/series/")), "{paths:?}");
                }
            }
            if is_settlement {
                if read == FailedSettlement {
                    let mut books = peer.books.lock().unwrap();
                    let mut parent = books.orders["orders"][0].clone();
                    parent["order_id"] = MISSING_PARENT.into();
                    parent["client_order_id"] = "".into();
                    books.orders["orders"].as_array_mut().unwrap().push(parent);
                    books.positions["market_positions"][0]["position_fp"] = "2.00".into();
                    peer.private.instruments.insert(live);
                }
                repaired.store(true, Ordering::Release);
                let mut next = Box::pin(peer.private.recover(
                    &mut peer.receiver, &mut peer.requests, &peer.refresh_again,
                ));
                let gate = tokio::select! {
                    gate = gates.recv() => gate.unwrap(),
                    result = &mut next => panic!("the next pass skipped settlement: {result:?}"),
                };
                assert_eq!(gate.collection, 2);
                gate.release();
                next.await.expect("authoritative settlement recovery");
                assert_eq!(state.lock().unwrap().positions[&settled], Decimal::ZERO);
                assert!(std::iter::from_fn(|| peer.emitted.try_recv().ok()).any(|event| {
                    matches!(event, nautilus_common::messages::ExecutionEvent::Report(
                        nautilus_common::messages::ExecutionReport::Position(report),
                    ) if report.instrument_id == settled && report.quantity.is_zero())
                }));
            }
            ws.stop().await.unwrap();
            server.abort();
            peer.http_task.abort();
            peer.ws_task.abort();
        }).await.unwrap_or_else(|_| panic!("{read:?} stalled before finishing its gated schedule"));
    }

    #[cfg(not(all(feature = "simulation", madsim)))]
    async fn check_startup_opening_settlement(
        tier: &'static str,
        count: bool,
        expected_gets: usize,
        fill_offset: Option<i64>,
    ) {
        use nautilus_common::messages::{ExecutionEvent, ExecutionReport};
        use nautilus_model::{
            data::InstrumentClose, enums::InstrumentCloseType, events::OrderCanceled,
        };
        use serde_json::{Value, json};

        use super::super::settlement::{Registration, publish_close};

        let mut peer = ProofPeer::open_fill_socket().await;
        let id = peer.instrument_id;
        let now = jiff::Timestamp::now();
        let settled_at = now
            .checked_add(jiff::SignedDuration::from_millis(2))
            .unwrap();
        let settled_ts = timestamp(&Field::Value(settled_at)).unwrap();
        let close = InstrumentClose::new(
            id,
            Price::from("1.00"),
            InstrumentCloseType::ContractExpired,
            settled_ts,
            settled_ts,
        );
        let state = Arc::new(Mutex::new(PrivateState::new()));
        let mut order = peer.cached_order.clone();
        order
            .apply(OrderEventAny::Canceled(OrderCanceled::new(
                order.trader_id(),
                order.strategy_id(),
                id,
                order.client_order_id(),
                nautilus_core::UUID4::new(),
                UnixNanos::from(3),
                UnixNanos::from(3),
                false,
                order.venue_order_id(),
                order.account_id(),
                None,
            )))
            .unwrap();
        assert!(order.is_closed() && order.filled_qty().is_zero());
        let (data, mut closes) = tokio::sync::mpsc::unbounded_channel();
        let data = EventSender::from(data);
        let registration = {
            let mut state = state.lock().unwrap();
            state.restore(order.clone());
            state.seed_positions([]).unwrap();
            assert_eq!(state.positions.get(&id), Some(&Decimal::ZERO));
            Registration::new(data.clone(), &state.barrier, &state.registry)
        };
        peer.private.state = Arc::clone(&state);
        let owner = Owner::new(&peer, &Counts::new(), false);
        owner
            .cache
            .borrow_mut()
            .add_order(order, None, None, false)
            .unwrap();
        let recovered = fill_offset.is_some_and(|offset| offset < 0);

        let mut fixtures: Value =
            serde_json::from_str(include_str!("../../test_data/rest_responses.json")).unwrap();
        fixtures["balance"]["balance_dollars"] = "100.0000".into();
        fixtures["limits"]["usage_tier"] = "expert".into();
        fixtures["limits"]["read"] = json!({"refill_rate": 1000, "bucket_capacity": 3000});
        let defs: Value =
            serde_json::from_str(include_str!("../../test_data/instruments.json")).unwrap();
        let mut market = defs["definitions"]["live"]["market"].clone();
        market["ticker"] = id.symbol.as_str().into();
        market["exchange_index"] = 3.into();
        market["status"] = "finalized".into();
        market["settlement_ts"] = settled_at.to_string().into();
        market["settlement_value_dollars"] = "1.00".into();

        let mut current = fixtures["positions"].clone();
        let row = &mut current["market_positions"][0];
        row["ticker"] = id.symbol.as_str().into();
        row["exchange_index"] = 3.into();
        row["last_updated_ts"] = now.to_string().into();
        row["position_fp"] = "0.75".into();
        let mut settled = current.clone();
        settled["market_positions"][0]["position_fp"] = "0.00".into();
        let mut settlements = fixtures["settlements"].clone();
        let record = &mut settlements["settlements"][0];
        record["ticker"] = id.symbol.as_str().into();
        record["exchange_index"] = 3.into();
        record["settled_time"] = settled_at.to_string().into();
        record["yes_count_fp"] = "0.75".into();
        record["no_count_fp"] = "0.00".into();
        if !count {
            settlements["settlements"] = json!([]);
        }

        let mut orders_with_fill = fixtures["empty_orders"].clone();
        let mut fills = fixtures["empty_fills"].clone();
        if let Some(offset) = fill_offset {
            let trade_time = now
                .checked_add(jiff::SignedDuration::from_millis(offset))
                .unwrap();
            let created = now
                .checked_sub(jiff::SignedDuration::from_millis(2))
                .unwrap();
            let mut order = fixtures["order"]["order"].clone();
            order["ticker"] = id.symbol.as_str().into();
            order["order_id"] = "delayed-order".into();
            order["client_order_id"] = "".into();
            order["exchange_index"] = 3.into();
            order["book_side"] = "bid".into();
            order["outcome_side"] = "yes".into();
            order["status"] = "executed".into();
            order["created_time"] = created.to_string().into();
            order["last_update_time"] = trade_time.to_string().into();
            order["initial_count_fp"] = "0.75".into();
            order["remaining_count_fp"] = "0.00".into();
            order["fill_count_fp"] = "0.75".into();
            order["yes_price_dollars"] = "0.6000".into();
            order["no_price_dollars"] = "0.4000".into();
            orders_with_fill["orders"] = json!([order]);

            let mut fill = fixtures["fills"]["fills"][0].clone();
            fill["fill_id"] = "delayed-fill".into();
            fill["trade_id"] = "delayed-fill".into();
            fill["order_id"] = "delayed-order".into();
            fill["ticker"] = id.symbol.as_str().into();
            fill["market_ticker"] = id.symbol.as_str().into();
            fill["exchange_index"] = 3.into();
            fill["book_side"] = "bid".into();
            fill["outcome_side"] = "yes".into();
            fill["count_fp"] = "0.75".into();
            fill["yes_price_dollars"] = "0.6000".into();
            fill["no_price_dollars"] = "0.4000".into();
            fill["fee_cost"] = "0.00".into();
            fill["is_taker"] = false.into();
            fill["created_time"] = trade_time.to_string().into();
            fill["ts"] = trade_time.as_second().into();
            fills["fills"] = json!([fill]);
        }

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let balance_emitter = peer.private.emitter.clone();
        let config = peer.private.config.clone();
        peer.transport.base_url_http =
            Some(format!("http://{}", listener.local_addr().unwrap()).into());
        peer.private.http = KalshiHttpClient::new_authenticated(&peer.transport).unwrap();
        let balance_http = peer.private.http.clone();
        peer.private.instruments.insert(id);
        let ready = Arc::clone(&peer.private.ready);
        let targets = Arc::new(Mutex::new(Vec::new()));
        let (cutoff, mut arrivals) = tokio::sync::mpsc::unbounded_channel();
        let finalized = Arc::new(AtomicBool::new(false));
        let market_finalized = Arc::clone(&finalized);
        let server = tokio::spawn(serve_recovery_with_cutoff(
            listener,
            Arc::clone(&targets),
            Some(cutoff),
            move |target| {
                let path = target.split('?').next().unwrap();
                let body = match path {
                    "/account/limits" => fixtures["limits"].clone(),
                    "/account/endpoint_costs" => fixtures["costs"].clone(),
                    "/portfolio/balance" => {
                        let mut balance = fixtures["balance"].clone();
                        balance["updated_ts"] = (now.as_second()
                            + i64::from(market_finalized.load(Ordering::Acquire))
                            + 1)
                        .into();
                        balance
                    }
                    "/historical/cutoff" => fixtures["cutoff"].clone(),
                    "/portfolio/orders" if market_finalized.load(Ordering::Acquire) => {
                        orders_with_fill.clone()
                    }
                    "/portfolio/orders" | "/historical/orders" => fixtures["empty_orders"].clone(),
                    "/portfolio/fills" if market_finalized.load(Ordering::Acquire) => fills.clone(),
                    "/portfolio/fills" | "/historical/fills" => fixtures["empty_fills"].clone(),
                    "/historical/positions" | "/portfolio/positions"
                        if target.contains("settlement_status=settled")
                            || path == "/historical/positions" =>
                    {
                        assert!(market_finalized.load(Ordering::Acquire));
                        if path == tier {
                            settled.clone()
                        } else {
                            fixtures["empty_positions"].clone()
                        }
                    }
                    "/portfolio/positions" if !market_finalized.load(Ordering::Acquire) => {
                        current.clone()
                    }
                    "/portfolio/positions" => fixtures["empty_positions"].clone(),
                    "/portfolio/settlements" => settlements.clone(),
                    _ if path == format!("/markets/{}", id.symbol) => {
                        assert!(market_finalized.load(Ordering::Acquire));
                        json!({"market": market})
                    }
                    _ => panic!("unexpected startup request {target}"),
                };
                (200, body)
            },
        ));

        let cancel = CancellationToken::new();
        let (startup, result) = tokio::sync::oneshot::channel();
        let drive = async {
            let first = arrivals.recv().await.unwrap();
            assert_eq!(first.collection, 1);
            first.release();
            let second = arrivals.recv().await.unwrap();
            assert_eq!(second.collection, 2);
            assert!(
                peer.emitted.is_empty(),
                "the first pass must fail before publication"
            );
            finalized.store(true, Ordering::Release);
            assert!(!publish_close(&data, close).unwrap());
            second.release();
            let result: anyhow::Result<()> = result.await.unwrap();
            if recovered && result.is_ok() {
                assert!(state.lock().unwrap().opening_observations.is_none());
                assert!(!publish_close(&data, close).unwrap());
                let refresh = super::super::account::AccountRefresh {
                    config: config.clone(),
                    http: balance_http.clone(),
                    emitter: balance_emitter.clone(),
                    state: Arc::clone(&state),
                    ws: peer.ws.clone(),
                    cancellation: cancel.clone(),
                    ready: Arc::clone(&ready),
                };
                let mut reports = Vec::new();
                let mut flat_report = None;
                let mut account = None;
                while let Ok(event) = peer.emitted.try_recv() {
                    match event {
                        ExecutionEvent::Report(ExecutionReport::Position(report)) => {
                            assert!(flat_report.replace(report).is_none());
                        }
                        ExecutionEvent::Report(report) => reports.push(report),
                        ExecutionEvent::Account(cash) => assert!(account.replace(cash).is_none()),
                        other => panic!("unexpected settlement event {other:?}"),
                    }
                }
                let flat_report = flat_report.expect("settlement publishes its flat position");
                assert!(flat_report.quantity.is_zero());
                assert!(
                    account.is_none(),
                    "execution startup has no balance publication"
                );
                assert!(refresh.refresh(true).await.unwrap());
                let ExecutionEvent::Account(account) = peer.emitted.try_recv().unwrap() else {
                    panic!("expected independent opening Cash");
                };
                stage_account(&owner.cache, &account);
                {
                    let mut state = state.lock().unwrap();
                    observe_delivered_account(&mut state, &owner.cache.borrow(), &account);
                }
                assert!(
                    !publish_close(&data, close).unwrap(),
                    "Cash alone cannot release the close"
                );

                let trade_id = TradeId::from("delayed-fill");
                let reported_fills: Vec<_> = reports
                    .iter()
                    .filter_map(|report| match report {
                        ExecutionReport::Fill(fill) => Some((fill.trade_id, fill.last_qty)),
                        _ => None,
                    })
                    .collect();
                assert_eq!(reported_fills, vec![(trade_id, Quantity::from("0.75"))]);
                for report in &reports {
                    owner.engine.borrow_mut().reconcile_execution_report(report);
                }
                let canonical_net = || -> Decimal {
                    owner
                        .cache
                        .borrow()
                        .positions_open(None, Some(&id), None, Some(&peer.account_id), None)
                        .iter()
                        .map(|position| position.signed_decimal_qty())
                        .sum()
                };
                assert_eq!(canonical_net(), Decimal::new(75, 2));
                assert_eq!(
                    owner
                        .cache
                        .borrow()
                        .order(&ClientOrderId::from("delayed-order"))
                        .unwrap()
                        .trade_ids(),
                    vec![&trade_id],
                );
                assert!(
                    !publish_close(&data, close).unwrap(),
                    "the owner still has to observe the receipt"
                );
                state
                    .lock()
                    .unwrap()
                    .observe_cached(&owner.cache.borrow(), peer.account_id);
                assert!(publish_close(&data, close).unwrap());
                let DataEvent::Data(close_data @ Data::InstrumentClose(actual)) =
                    closes.try_recv().unwrap()
                else {
                    panic!("settlement did not publish the close");
                };
                assert_eq!(actual, close);
                assert!(closes.try_recv().is_err());
                ExecutionEngine::subscribe_venue_instrument_closes(&owner.engine, id.venue);
                let mut data_engine = nautilus_data::engine::DataEngine::new(
                    Rc::new(RefCell::new(VirtualClock::new())),
                    Rc::clone(&owner.cache),
                    None,
                );
                data_engine.process_data(close_data);
                owner
                    .engine
                    .borrow_mut()
                    .reconcile_position_report(&flat_report);
                assert_eq!(canonical_net(), Decimal::ZERO);
                assert_eq!(
                    owner.cache.borrow().instrument_close(&id).copied(),
                    Some(close)
                );
            }
            cancel.cancel();
            result
        };
        let worker = peer
            .private
            .run(peer.ws_events, peer.requests, cancel.clone(), startup);
        let (_, result) = tokio::time::timeout(Duration::from_secs(9), async {
            tokio::join!(worker, drive)
        })
        .await
        .unwrap_or_else(|_| {
            panic!(
                "settlement startup timed out, trace {:?}",
                targets.lock().unwrap()
            )
        });

        let trace = targets.lock().unwrap();
        let requests: Vec<_> = trace
            .iter()
            .filter(|target| !target.starts_with("/account/"))
            .collect();
        let published = peer.emitted.try_recv().ok();
        if recovered {
            assert!(result.is_ok(), "{result:?}, requests {requests:?}");
        } else {
            assert!(
                matches!(
                    result
                        .as_ref()
                        .err()
                        .and_then(|e| e.downcast_ref::<RecoveryContextError>()),
                    Some(RecoveryContextError::Position)
                ),
                "startup result {result:?}, publication {published:?}, trace {requests:?}"
            );
        }
        assert!(published.is_none());
        assert!(!ready.load(Ordering::Acquire));
        assert_eq!(
            requests.len(),
            expected_gets + usize::from(recovered),
            "{requests:?}"
        );
        assert_eq!(
            requests
                .iter()
                .filter(|target| target.starts_with("/portfolio/balance?"))
                .count(),
            usize::from(recovered)
        );
        assert!(
            requests.iter().all(|target| target.starts_with('/')),
            "{requests:?}"
        );
        for (path, shard) in [
            ("/portfolio/positions?", true),
            ("/historical/positions?", false),
            ("/portfolio/settlements?", false),
        ] {
            let matching: Vec<_> = requests
                .iter()
                .filter(|target| {
                    target.starts_with(path)
                        && (path != "/portfolio/positions?"
                            || target.contains("settlement_status=settled"))
                })
                .collect();
            assert_eq!(
                matching.len(),
                usize::from(path != "/portfolio/settlements?" || expected_gets == 18)
            );
            for target in matching {
                assert!(
                    target.contains(&format!("ticker={}", id.symbol)),
                    "{target}"
                );
                assert!(target.contains("subaccount=0"), "{target}");
                assert_eq!(target.contains("exchange_index="), shard, "{target}");
                if shard {
                    assert!(target.contains("exchange_index=3"), "{target}");
                }
            }
        }
        if !recovered {
            let mut state = state.lock().unwrap();
            assert!(state.epoch.is_none());
            assert_eq!(state.positions.get(&id), Some(&Decimal::ZERO));
            assert_eq!(
                state.barrier.lock().unwrap().requested(),
                vec![(id, Decimal::ONE, settled_ts)]
            );
            state.invalidate();
            let observed = session_account(peer.account_id, &state.session);
            stage_account(&owner.cache, &observed);
            observe_delivered_account(&mut state, &owner.cache.borrow(), &observed);
            assert_eq!(
                state.barrier.lock().unwrap().requested(),
                vec![(id, Decimal::ONE, settled_ts)]
            );
            drop(state);
            assert!(!publish_close(&data, close).unwrap());
            assert!(closes.try_recv().is_err());
            assert!(
                owner
                    .cache
                    .borrow()
                    .positions(None, None, None, None, None)
                    .is_empty()
            );
        }
        drop(registration);
        server.abort();
        peer.http_task.abort();
        peer.ws_task.abort();
    }

    // Piece 6 proofs call the same private `observe_recovery`. The stream body is unchanged.
    #[cfg(not(all(feature = "simulation", madsim)))]
    include!("piece6_tests.rs");
}
