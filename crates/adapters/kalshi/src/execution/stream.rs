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
    future::Future,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};

use anyhow::Context;
use nautilus_common::{
    live::{dst::time, sender::EventSender},
    messages::DataEvent,
};
use nautilus_core::{UnixNanos, time::get_atomic_clock_realtime};
use nautilus_live::ExecutionEventEmitter;
use nautilus_model::{
    identifiers::{InstrumentId, TradeId, VenueOrderId},
    instruments::{BinaryOption, InstrumentAny},
    orders::Order,
    reports::PositionStatusReport,
};
use rust_decimal::Decimal;
use serde::Deserialize;
use tokio_util::sync::CancellationToken;

use super::{
    InstrumentDefinitions, KalshiExecutionSnapshot,
    account::ReservationId,
    collect_recovery_snapshot,
    context::{
        OrderPlan, PrivateState, RecoveryContextError, RecoveryNotices, Settlement, filled_through,
    },
    gap::{
        Coverage, FillGap, GapAges, GapReason, PositionGaps, check_fill_evidence, position_gaps,
    },
    load_definition, reports,
    settlement::{DeferredClose, RecoveryCloses},
    snapshot::FinalizedPositionConflict,
    timestamp,
};
use crate::{
    common::enums::MarketStatus,
    config::KalshiExecutionClientConfig,
    http::{
        client::KalshiHttpClient,
        error::KalshiHttpError,
        models::{Field, OrderStatus as VenueStatus},
        parse::Pagination,
        query::{AccountQuery, SettlementsQuery},
    },
    websocket::{
        client::{KalshiWebSocketClient, KalshiWsEvent},
        messages::KalshiWsMessage,
    },
};

const RECOVERY_TIMEOUT: Duration = Duration::from_secs(30);
static RECOVERY_PASS_ID: AtomicU64 = AtomicU64::new(1);

struct RecoveryDeadline(Mutex<time::Instant>);

impl RecoveryDeadline {
    fn new() -> Self {
        Self(Mutex::new(time::Instant::now() + RECOVERY_TIMEOUT))
    }

    fn extend(&self) {
        *self.0.lock().expect("recovery deadline lock") = time::Instant::now() + RECOVERY_TIMEOUT;
    }

    async fn expired(&self) {
        loop {
            let deadline = *self.0.lock().expect("recovery deadline lock");
            time::sleep_until(deadline).await;

            if time::Instant::now() >= *self.0.lock().expect("recovery deadline lock") {
                return;
            }
        }
    }
}

pub(super) enum PrivateStreamCommand {
    Refresh,
}

impl PrivateStreamCommand {
    async fn next_refresh(
        requests: &mut tokio::sync::mpsc::UnboundedReceiver<Self>,
    ) -> Option<Self> {
        let request = requests.recv().await?;
        for _ in 0..requests.len() {
            let _ = requests.try_recv();
        }

        Some(request)
    }
}

pub(super) struct PrivateStream {
    pub(super) config: KalshiExecutionClientConfig,
    pub(super) http: KalshiHttpClient,
    pub(super) emitter: ExecutionEventEmitter,
    pub(super) data_sender: Option<EventSender<DataEvent>>,
    pub(super) state: Arc<Mutex<PrivateState>>,
    pub(super) definitions: Arc<InstrumentDefinitions>,
    pub(super) instruments: HashSet<InstrumentId>,
    pub(super) ready: Arc<AtomicBool>,
    pub(super) ws_client: KalshiWebSocketClient,
}

impl PrivateStream {
    pub(super) async fn run(
        self,
        receiver: tokio::sync::mpsc::UnboundedReceiver<KalshiWsEvent>,
        requests: tokio::sync::mpsc::UnboundedReceiver<PrivateStreamCommand>,
        cancellation: CancellationToken,
        startup: tokio::sync::oneshot::Sender<anyhow::Result<()>>,
    ) {
        tokio::select! {
            biased;
            () = self.receive(receiver, requests, &cancellation, startup) => {},
            () = self.ws_client.reconnect_on_close(|| self.invalidate_connection()) => {},
        }

        self.invalidate_connection();

        if let Err(e) = self.ws_client.stop().await {
            log::warn!("Kalshi private shutdown failed: {e}");
        }
    }

    fn invalidate_connection(&self) {
        self.ready.store(false, Ordering::Release);
        self.state
            .lock()
            .expect("private state lock is not poisoned")
            .invalidate();
    }

    async fn receive(
        &self,
        mut receiver: tokio::sync::mpsc::UnboundedReceiver<KalshiWsEvent>,
        mut requests: tokio::sync::mpsc::UnboundedReceiver<PrivateStreamCommand>,
        cancellation: &CancellationToken,
        startup: tokio::sync::oneshot::Sender<anyhow::Result<()>>,
    ) {
        let mut startup = Some(startup);
        let mut gap_ages = GapAges::default();
        // An incomplete pass leaves a named gap (#283); retry it on the
        // 1s tick until it completes. This is gap-only retry, not the
        // periodic full snapshot #254 removed: a complete pass clears it
        // and idle WS stays snapshot-free.
        let mut retry_pending = false;

        let mut interval = time::interval(Duration::from_secs(1));
        interval.set_missed_tick_behavior(time::MissedTickBehavior::Skip);

        loop {
            let recover = tokio::select! {
                biased;
                () = cancellation.cancelled() => break,
                request = PrivateStreamCommand::next_refresh(&mut requests) => match request {
                    Some(PrivateStreamCommand::Refresh) => {
                        // An explicit refresh re-reads the venue even when
                        // state looks valid (#254): discard the current
                        // validation so the pass below is not short-circuited.
                        self.state
                            .lock()
                            .expect("private state lock is not poisoned")
                            .recovery_valid = false;
                        Some(false)
                    }
                    None => break,
                },
                event = receiver.recv() => match event {
                    Some(event) if self.ws_client.is_stale_event(&event) => None,
                    Some(KalshiWsEvent::Ready { .. }) => {
                        self.invalidate();
                        Some(false)
                    }
                    Some(KalshiWsEvent::Error { message, .. }) => {
                        self.invalidate();
                        log::warn!("Kalshi private stream requires recovery: {message}");
                        None
                    }
                    Some(KalshiWsEvent::Message { generation, message }) => {
                        // A cleanly applied notice is live evidence, not a
                        // gap (#254): `notice()` records it and (for fills
                        // and orders) delivers it directly, so no REST
                        // snapshot is needed. Only an ingestion error —
                        // the notice could not be applied locally — is a
                        // gap that requires authoritative recovery.
                        // `notice()` keeps its return contract (true =
                        // relevant and recorded, false = irrelevant, #276);
                        // the recovery decision lives here, not in it.
                        match self.notice_inner(&message, generation, None) {
                            Ok((_, true)) => Some(true),
                            Ok(_) => None,
                            Err(e) => {
                                log::warn!("Kalshi private notification requires authoritative recovery: {e}");
                                Some(true)
                            }
                        }
                    },
                    Some(_) => None,
                    None => break,
                },
                // The 1s tick only bootstraps the startup pass (#254):
                // once startup completes, recovery is purely event-driven
                // (Refresh / Ready / gap notice), like Polymarket, and the
                // tick no longer triggers a full REST snapshot.
                _ = interval.tick(), if startup.is_some() || retry_pending => {
                    if retry_pending {
                        Some(true)
                    } else {
                        self.ws_client.is_active().then_some(false)
                    }
                },
            };

            let Some(gap_triggered) = recover else {
                continue;
            };

            let deadline = RecoveryDeadline::new();
            // Extend only when a paginated source or a variable-size lookup loop makes progress
            let advance = || deadline.extend();
            let on_advance = startup.is_none().then_some(&advance as &(dyn Fn() + Sync));
            let result = tokio::select! {
                biased;
                () = cancellation.cancelled() => break,
                () = deadline.expired(), if startup.is_none() => {
                    Err(anyhow::anyhow!("Kalshi private recovery deadline exceeded"))
                }
                result = self.recover_logged(&mut receiver, on_advance, &mut gap_ages, gap_triggered) => result,
            };

            match result {
                Ok(RecoveryOutcome::Complete) => {
                    retry_pending = false;
                    if let Some(startup) = startup.take() {
                        let _ = startup.send(Ok(()));
                    }
                }
                Ok(RecoveryOutcome::Incomplete(e)) => {
                    retry_pending = true;
                    log::debug!(
                        "Kalshi private recovery applied venue evidence, readiness pending: {e:#}"
                    );
                }
                Err(e) => {
                    retry_pending = true;
                    let fatal = e.downcast_ref::<RecoveryContextError>().is_some();
                    self.invalidate();
                    log::warn!("Kalshi private recovery remains incomplete: {e}");

                    if fatal && let Some(startup) = startup.take() {
                        let _ = startup.send(Err(e));
                        break;
                    }
                }
            }
        }
    }

    /// Whether a previous recovery pass already validated this connection
    /// epoch with nothing changing since (#254). Only a completed pass
    /// sets `recovery_valid`; any notice, reconnect, or explicit refresh
    /// clears it, so this is true only when a full snapshot would re-read
    /// exactly what is already known.
    fn is_recovery_current(
        &self,
        epoch: &(u64, u64),
        notices: &RecoveryNotices,
        gap_ages: &GapAges,
    ) -> bool {
        if notices.received() || gap_ages.pending().next().is_some() {
            return false;
        }
        let state = self
            .state
            .lock()
            .expect("private state lock is not poisoned");
        state.recovery_valid
            && state.epoch == Some(*epoch)
            && state.provisional_openings.is_empty()
            && state.mutations.values().all(|pending| !pending.dispatched)
    }

    async fn recover_logged(
        &self,
        receiver: &mut tokio::sync::mpsc::UnboundedReceiver<KalshiWsEvent>,
        on_advance: Option<&(dyn Fn() + Sync)>,
        gap_ages: &mut GapAges,
        gap_triggered: bool,
    ) -> anyhow::Result<RecoveryOutcome> {
        let pass_id = RECOVERY_PASS_ID.fetch_add(1, Ordering::Relaxed);
        let exchange_index = self.config.exchange_index;
        let subaccount = self.config.subaccount;
        log::info!(
            "Kalshi recovery pass started pass_id={pass_id} exchange_index={exchange_index} subaccount={subaccount} ts_ns={}",
            get_atomic_clock_realtime().get_time_ns()
        );
        let started_at = time::Instant::now();
        let result = self
            .recover_pass(receiver, on_advance, gap_ages, pass_id)
            .await;
        // A pass triggered by a notice that could not be applied locally
        // is logged incomplete: the triggering evidence remains
        // unapplied even when the authoritative pass itself completes.
        let outcome = match &result {
            Ok(RecoveryOutcome::Complete) if gap_triggered => "incomplete",
            Ok(RecoveryOutcome::Complete) => "complete",
            Ok(RecoveryOutcome::Incomplete(_)) => "incomplete",
            Err(_) => "error",
        };
        log::info!(
            "Kalshi recovery pass completed pass_id={pass_id} exchange_index={exchange_index} subaccount={subaccount} outcome={outcome} ts_ns={} duration_ms={}",
            get_atomic_clock_realtime().get_time_ns(),
            started_at.elapsed().as_millis()
        );
        result
    }

    async fn recover_pass(
        &self,
        receiver: &mut tokio::sync::mpsc::UnboundedReceiver<KalshiWsEvent>,
        on_advance: Option<&(dyn Fn() + Sync)>,
        gap_ages: &mut GapAges,
        pass_id: u64,
    ) -> anyhow::Result<RecoveryOutcome> {
        let epoch = self
            .ws_client
            .connection_epoch()
            .context("private transport is not active")?;
        let mut notices = RecoveryNotices::default();
        self.receive_during(
            receiver,
            &mut notices,
            self.scope_position_notices(on_advance),
        )
        .await?;

        // Already-valid short-circuit (#254): when a previous pass
        // validated this connection epoch and nothing has changed since —
        // no gaps, no new notices, no provisional openings, no pending
        // mutation — there is nothing to re-read, so return without a
        // REST snapshot.
        if self.is_recovery_current(&epoch, &notices, gap_ages) {
            return Ok(RecoveryOutcome::Complete);
        }

        let query = self.config.account_query();
        let CollectedRecovery {
            balance,
            ts_event,
            cash_changed,
            snapshot,
            started_at,
            notices_cutoff,
            closes,
        } = self
            .collect(receiver, &query, &mut notices, on_advance, gap_ages)
            .await?;
        anyhow::ensure!(
            balance >= Decimal::ZERO && balance.normalize().scale() <= 4,
            "invalid Direct cash precision"
        );

        let prepared = async {
            let prepared = self
                .receive_during(
                    receiver,
                    &mut notices,
                    self.prepare_settlements(&snapshot, gap_ages, &closes, on_advance),
                )
                .await?;
            self.receive_during(
                receiver,
                &mut notices,
                self.load_definitions(&snapshot, &prepared.settlements, on_advance),
            )
            .await?;
            // Plans hold cancellations against every notice received so far
            self.check_preparation(receiver, &mut notices)?;
            let (plans, holds, gaps) = self.prepare_orders(&snapshot, started_at, gap_ages)?;
            let gap_instruments: HashSet<_> = gaps
                .iter()
                .chain(gap_ages.pending())
                .map(|gap| gap.instrument_id)
                .collect();
            let state = self
                .state
                .lock()
                .expect("private state lock is not poisoned");

            for &id in &prepared.requires_flat {
                anyhow::ensure!(
                    gap_instruments.contains(&id)
                        || state.has_market_notice_after(id, notices_cutoff)
                        || !gap_instruments.is_empty() && state.has_unattributed_notice()
                        || state.has_verified_flat_position(id),
                    "final close lacks authoritative flat exposure"
                );
            }

            for id in &prepared.missing_counts {
                anyhow::ensure!(
                    gap_instruments.contains(id) || state.provisional_openings.contains(id),
                    "settlement lacks unique contract-count authority for {id}"
                );
            }
            Ok::<_, anyhow::Error>((prepared, plans, holds, gaps))
        }
        .await;

        let (
            PreparedSettlements {
                mut settlements,
                requires_flat,
                missing_counts,
            },
            mut plans,
            mut holds,
            mut gaps,
        ) = match prepared {
            Ok(prepared) => prepared,
            Err(e) => {
                self.confirm_orders_after_failed_preparation(
                    &snapshot,
                    epoch,
                    receiver,
                    &mut notices,
                );
                return retry_if_active(Err(e), cash_changed || notices.received());
            }
        };

        let mut external_leaves = HashMap::new();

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

        anyhow::ensure!(
            self.ws_client.connection_epoch() == Some(epoch),
            "private connection changed during recovery"
        );
        let mut state = self
            .state
            .lock()
            .expect("private state lock is not poisoned");
        // REST reads can predate admitted reports; settling or advancing past them is unsafe
        anyhow::ensure!(
            !state.reports_admitted,
            "execution reports were admitted during recovery"
        );

        plans.retain(|plan| state.plan_is_current(plan));
        let current_positions: HashSet<_> = snapshot
            .positions
            .iter()
            .map(|position| position.ticker.as_str())
            .collect();

        // Without a current or cached opening, even an order-backed fill needs the close counts
        for plan in plans.extract_if(.., |plan| {
            plan.fills().next().is_some_and(|fill| {
                let id = fill.instrument_id;
                missing_counts.contains(&id)
                    && !state.positions.contains_key(&id)
                    && !current_positions.contains(id.symbol.as_str())
            })
        }) {
            let mut fills: Vec<_> = plan.fills().cloned().collect();
            fills.sort_unstable_by_key(|fill| fill.ts_event);
            let first = &fills[0];
            let (venue_order_id, filled) = plan.filled_coverage();
            gaps.push(FillGap {
                venue_order_id,
                instrument_id: first.instrument_id,
                reported: None,
                reason: GapReason::MissingSettlementCounts,
                retry_from: first.ts_event,
                required: Coverage {
                    through: fills.last().unwrap().ts_event,
                    filled,
                },
                quantity: Decimal::ZERO,
                missing_qty: Decimal::ZERO,
                fills,
            });
        }
        let planned_orders: HashMap<_, _> = plans
            .iter()
            .map(|plan| (plan.filled_coverage().0, plan))
            .collect();
        let accounted_through = |id, through| {
            planned_orders.get(&id).map_or_else(
                || {
                    state
                        .bound_order(id)
                        .map_or(Decimal::ZERO, |order| filled_through(order, through))
                },
                |plan| plan.filled_through(through),
            )
        };
        let mut reported = HashMap::new();

        for source in &snapshot.orders {
            let cached = state.source_order(source)?;
            let id = VenueOrderId::new_checked(&source.order_id)?;
            let through = timestamp(&source.last_update_time)?;
            let filled = planned_orders
                .get(&id)
                .map(|plan| plan.filled_coverage().1)
                .or_else(|| cached.map(|order| order.filled_qty().as_decimal()))
                .unwrap_or_default();
            reported.insert(
                id,
                Coverage {
                    through,
                    filled: filled.min(source.fill_count_fp.0),
                },
            );
        }

        gap_ages.remember(gaps)?;
        let planned_trades: HashMap<_, _> = plans
            .iter()
            .flat_map(OrderPlan::fills)
            .map(|fill| (fill.trade_id, fill))
            .collect();
        let gaps = gap_ages.unresolved(&reported, accounted_through, |fill| {
            if let Some(current) = planned_trades.get(&fill.trade_id) {
                check_fill_evidence(fill, current)?;
                return Ok(true);
            }
            Ok(!state.missing_order_fill_pending(fill)?)
        })?;
        gap_ages.observe(&gaps, time::Instant::now());
        let position_gaps = position_gaps(&gaps, accounted_through, |fill| {
            state
                .bound_order(fill.venue_order_id)
                .is_some_and(|order| order.trade_ids().contains(&&fill.trade_id))
        })?;

        // REST can lack notices received after its reads began; those wait for the next pass
        let mut coverage = state.check_notices(&snapshot, &plans, &notices, u64::MAX);
        let (covered_cutoff, pending) = if let Err(e) = coverage.result {
            coverage = state.check_notices(&snapshot, &plans, &notices, notices_cutoff);
            (
                notices_cutoff,
                Some(e.context("REST lacks notices received after its reads began")),
            )
        } else {
            (u64::MAX, None)
        };

        holds.extend(pending_holds(&state, &snapshot)?);
        state.preserve_fill_holds(&plans, &mut holds);

        state.preserve_gap_holds(&gaps, &mut holds);
        let amendments =
            state.check_amendments_logged(&plans, Some((pass_id, self.config.exchange_index)));
        let mapped = plans.iter().all(|plan| plan.mapped);
        let notice_covered =
            |sequence| mapped && sequence <= covered_cutoff && coverage.covered.contains(&sequence);
        let deferred_settlements: HashSet<_> = settlements
            .iter()
            .map(|settlement| settlement.instrument_id)
            .filter(|id| {
                missing_counts.contains(id)
                    || position_gaps.contains_key(id)
                    || state.has_market_notice_matching(*id, |sequence| !notice_covered(sequence))
                    || !position_gaps.is_empty() && state.has_unattributed_notice()
            })
            .collect();

        for &id in &requires_flat {
            anyhow::ensure!(
                deferred_settlements.contains(&id) || state.has_verified_flat_position(id),
                "final close lacks authoritative flat exposure"
            );
        }
        state.check_settlements(&plans, &settlements, &position_gaps, &deferred_settlements)?;
        let mut openings = retry_if_active(
            state.openings(
                &plans,
                &snapshot.positions,
                &settlements,
                &position_gaps,
                &deferred_settlements,
            ),
            cash_changed || notices.received(),
        )?;
        openings.provisional.extend(missing_counts.iter().copied());

        // Keep the validated close until settlement consumes it, including notice-only deferral.
        {
            let mut barrier = state.barrier.lock().expect("settlement barrier lock");

            for close in &settlements {
                let id = close.instrument_id;

                let deferred = if close.net.is_some() || missing_counts.contains(&id) {
                    DeferredClose::Counts(close.net)
                } else if requires_flat.contains(&id) {
                    DeferredClose::Requested
                } else {
                    DeferredClose::SettledPosition
                };
                barrier.defer_close(id, close.value, close.ts_event, deferred)?;
            }
        }
        settlements.retain(|settlement| !deferred_settlements.contains(&settlement.instrument_id));
        let projected = state.preview(&plans, &openings.positions, &settlements)?;
        let positions =
            self.prepare_positions(&snapshot, &projected, &position_gaps, &deferred_settlements)?;

        let exposure_changed =
            projected != state.positions || external_leaves != state.external_leaves;

        if exposure_changed
            || plans.iter().any(OrderPlan::has_events)
            || coverage.result.is_err()
            || !gaps.is_empty()
            || !openings.provisional.is_empty()
        {
            self.ready.store(false, Ordering::Release);
            state.invalidate();
        }

        state.ledger.refresh(balance, holds)?;
        state.record_execution(&plans);
        state.positions = openings.positions;
        state.provisional_openings = openings.provisional;
        state.apply_plans(plans, &self.emitter)?;
        state.clear_notices(covered_cutoff, &position_gaps, notice_covered);

        for Settlement {
            instrument_id: id,
            value,
            ts_event: ts_settled,
            ..
        } in settlements
        {
            // Settlement seals the market's exposure, so it waits until REST covers its notices
            if state.has_market_notice_after(id, 0) {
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
                &self.emitter,
            )?;
        }

        for position in positions {
            state.apply_position(position, &self.emitter)?;
        }

        state.external_leaves = external_leaves;
        let oldest = gaps.iter().map(|gap| gap.retry_from).min();
        gap_ages.commit(&reported, gaps);

        if oldest.is_some() || !state.provisional_openings.is_empty() {
            let retry_start = oldest.map_or(state.start, |oldest| state.start.min(oldest));
            state.advance_recovery(retry_start);
            let mut reasons = gap_ages
                .pending()
                .map(|gap| format!("{} for {}", gap.reason.description(), gap.venue_order_id))
                .chain(state.provisional_openings.iter().map(|id| {
                    if missing_counts.contains(id) {
                        format!("missing settlement contract counts for {id}")
                    } else {
                        format!("provisional opening for {id} lacks covering position evidence")
                    }
                }))
                .collect::<Vec<_>>();
            reasons.sort_unstable();
            reasons.dedup();
            let reasons = reasons.join(", ");
            state.publish_balance(&self.emitter, ts_event)?;
            return Ok(RecoveryOutcome::Incomplete(anyhow::anyhow!(
                "Kalshi recovery gaps: {reasons}"
            )));
        }

        if let Err(e) = coverage.result {
            state.publish_balance(&self.emitter, ts_event)?;
            return Ok(RecoveryOutcome::Incomplete(e));
        }

        if mapped {
            state.advance_recovery(started_at);
        }

        if let Some(e) = pending {
            state.publish_balance(&self.emitter, ts_event)?;
            return Ok(RecoveryOutcome::Incomplete(e));
        }

        state.epoch = Some(epoch);
        state.recovery_valid = true;
        state.publish_balance(&self.emitter, ts_event)?;

        if let Err(e) = &amendments {
            log::debug!("Kalshi command admission remains blocked: {e}");
        }

        self.ready.store(amendments.is_ok(), Ordering::Release);
        Ok(RecoveryOutcome::Complete)
    }

    fn prepare_positions(
        &self,
        snapshot: &KalshiExecutionSnapshot,
        projected: &HashMap<InstrumentId, Decimal>,
        gaps: &PositionGaps,
        deferred_settlements: &HashSet<InstrumentId>,
    ) -> anyhow::Result<Vec<PositionStatusReport>> {
        let mut positions = Vec::new();
        let mut deferred_positions = HashSet::new();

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

            if projected.get(&id) != Some(&report.signed_decimal_qty) {
                let difference = report
                    .signed_decimal_qty
                    .checked_sub(projected.get(&id).copied().unwrap_or_default())
                    .context("deferred position delta overflow")?;
                anyhow::ensure!(
                    super::gap::explains_position(gaps, id, difference, report.ts_last)?,
                    "private position does not yet cover fills"
                );
                deferred_positions.insert(id);
                continue;
            }
            positions.push(report);
        }

        for (id, net) in projected {
            anyhow::ensure!(
                net.is_zero()
                    || deferred_positions.contains(id)
                    || deferred_settlements.contains(id)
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
        receiver: &mut tokio::sync::mpsc::UnboundedReceiver<KalshiWsEvent>,
        notices: &mut RecoveryNotices,
    ) {
        let _ = self.check_preparation(receiver, notices);

        if self.ws_client.connection_epoch() != Some(epoch) {
            return;
        }

        let mut state = self
            .state
            .lock()
            .expect("private state lock is not poisoned");

        let orders: Vec<_> = snapshot
            .orders
            .iter()
            .filter_map(|source| {
                let id = crate::common::parse::parse_instrument_id(&source.ticker).ok()?;
                let definition = self.instrument_definition(&id)?;
                let cached = state.source_order(source).ok()?;
                reports::order(
                    source,
                    &definition,
                    self.emitter.account_id(),
                    cached.as_ref(),
                    snapshot.ts_init,
                )
                .ok()
                .map(|_| source)
            })
            .collect();

        let _ = state.check_order_notices(orders, u64::MAX, &mut HashSet::new());
    }

    async fn scope_position_notices(
        &self,
        on_advance: Option<&(dyn Fn() + Sync)>,
    ) -> anyhow::Result<()> {
        let pending: Vec<_> = self
            .state
            .lock()
            .expect("private state lock is not poisoned")
            .notices_positions
            .keys()
            .copied()
            .collect();

        for id in pending {
            if !self
                .definitions
                .read()
                .expect("instrument definitions lock is not poisoned")
                .contains_key(&id)
            {
                let market = crate::providers::KalshiInstrumentProvider::load_market(
                    &self.http,
                    id.symbol.as_str(),
                )
                .await?;
                anyhow::ensure!(
                    market.ticker == id.symbol.as_str(),
                    "private position market identity mismatch"
                );

                let Field::Value(shard) = market.exchange_index else {
                    anyhow::bail!("private position lacks confirmed exchange shard");
                };

                if let Some(on_advance) = on_advance {
                    on_advance();
                }

                if i64::from(shard) != i64::from(self.config.exchange_index) {
                    self.state
                        .lock()
                        .expect("private state lock is not poisoned")
                        .notices_positions
                        .remove(&id);
                    continue;
                }
            }

            let mut state = self
                .state
                .lock()
                .expect("private state lock is not poisoned");

            // Explicit fills supersede cumulative volume, which includes pre-recovery trades
            if state.has_fill_notice(id) {
                continue;
            }

            state.start = state
                .orders
                .values()
                .filter(|context| context.order.instrument_id() == id)
                .fold(state.start, |start, context| {
                    start.min(context.order.ts_init())
                });
        }

        Ok(())
    }

    fn notice(
        &self,
        message: &KalshiWsMessage,
        generation: u64,
        recovery: Option<&mut RecoveryNotices>,
    ) -> anyhow::Result<bool> {
        self.notice_inner(message, generation, recovery)
            .map(|(relevant, _)| relevant)
    }

    /// Returns `(relevant, recovery_required)`. A WS fill/order is venue
    /// evidence delivered directly, live and during a recovery pass
    /// (#289, Polymarket-style): exactly-once comes from the existing
    /// emit dedup (notice emitted marker, bound order trade ids,
    /// accounted fills), not from holding the fill for REST. A notice
    /// that cannot be applied locally (sparse identity-only frame, emit
    /// failure, unbound/conflicted evidence, filled count or position
    /// economics ahead of local state) is a recorded gap and triggers
    /// the authoritative recovery pass. A cleanly applied notice does
    /// not invalidate session/epoch/readiness.
    fn notice_inner(
        &self,
        message: &KalshiWsMessage,
        generation: u64,
        mut recovery: Option<&mut RecoveryNotices>,
    ) -> anyhow::Result<(bool, bool)> {
        if !relevant(message, &self.config.account_query()) {
            return Ok((false, false));
        }

        let mut state = self
            .state
            .lock()
            .expect("private state lock is not poisoned");

        let recorded =
            state
                .record_notice(message, recovery.is_some())
                .and_then(|()| match recovery.as_deref_mut() {
                    Some(notices) => notices.record(message),
                    None => Ok(()),
                });
        if let Err(e) = recorded {
            self.ready.store(false, Ordering::Release);
            state.invalidate();
            return Err(e);
        }

        let mut recovery_required = false;
        if let KalshiWsMessage::Fill(data) = message {
            let trade_id = data
                .msg
                .get("trade_id")
                .and_then(serde_json::Value::as_str)
                .and_then(|raw| TradeId::new_checked(raw).ok());
            let accounted = trade_id
                .as_ref()
                .is_some_and(|trade_id| state.fill_notice_accounted(trade_id));
            if !accounted {
                let attempted =
                    self.ws_client
                        .connection_epoch()
                        .is_some_and(|(next_generation, _)| {
                            next_generation == generation.wrapping_add(1)
                        })
                        && reports::WsFill::deserialize(&data.msg).is_ok_and(|fill| {
                            fill.exchange_index == self.config.exchange_index
                            && data.msg.get("subaccount_number").is_none_or(|value| {
                                value.as_u64() == Some(u64::from(self.config.subaccount))
                            })
                            && crate::common::parse::parse_instrument_id(&fill.market_ticker)
                                .ok()
                                .and_then(|id| self.instrument_definition(&id))
                                .is_some_and(|instrument| {
                                    match state.emit_ws_fill(
                                        &fill,
                                        &instrument,
                                        &self.emitter,
                                        get_atomic_clock_realtime().get_time_ns(),
                                    ) {
                                        Ok(()) => true,
                                        Err(e) => {
                                            log::debug!(
                                                "Kalshi WS fill awaits authoritative recovery: {e}"
                                            );
                                            false
                                        }
                                    }
                                })
                        });
                // Successful emit marks the fill accounted (#289), so it
                // requires no recovery pass; anything else is a gap.
                recovery_required = !attempted
                    || trade_id
                        .as_ref()
                        .is_none_or(|trade_id| !state.fill_notice_accounted(trade_id));
            }
        }

        // Direct order delivery (#276): a reportable `UserOrder` frame
        // confirms new terms at the venue, so the strategy reads them now
        // instead of after a later full REST reconciliation pass. There is
        // no connection-epoch gate here (unlike fills): subaccount / shard
        // relevance is already governed by `relevant()` above, and venue
        // timestamp ordering is enforced inside `emit_ws_order`.
        if let KalshiWsMessage::UserOrder(data) = message
            && let Some(ticker) = data.msg.get("ticker").and_then(serde_json::Value::as_str)
            && let Ok(id) = crate::common::parse::parse_instrument_id(ticker)
            && let Some(instrument) = self.instrument_definition(&id)
            && let Err(e) = state.emit_ws_order(
                &data.msg,
                &instrument,
                &self.emitter,
                get_atomic_clock_realtime().get_time_ns(),
            )
        {
            log::debug!("Kalshi WS order update awaits authoritative recovery: {e}");
            recovery_required = true;
        }

        if let KalshiWsMessage::MarketPosition(data) = message {
            let covered = data
                .msg
                .get("market_ticker")
                .and_then(serde_json::Value::as_str)
                .and_then(|ticker| crate::common::parse::parse_instrument_id(ticker).ok())
                .is_some_and(|id| state.position_notice_covered(id));
            recovery_required = !covered;
        }

        if recovery_required {
            self.ready.store(false, Ordering::Release);
            state.invalidate();
        }

        Ok((true, recovery_required))
    }

    fn check_preparation(
        &self,
        receiver: &mut tokio::sync::mpsc::UnboundedReceiver<KalshiWsEvent>,
        notices: &mut RecoveryNotices,
    ) -> anyhow::Result<()> {
        let mut coverage = Ok(());

        while let Ok(event) = receiver.try_recv() {
            if self.ws_client.is_stale_event(&event) {
                continue;
            }

            match event {
                KalshiWsEvent::Ready { .. } | KalshiWsEvent::Error { .. } => {
                    self.invalidate();
                    anyhow::bail!("private connection changed during preparation")
                }
                KalshiWsEvent::Message {
                    generation,
                    message,
                } => {
                    let result = self.notice(&message, generation, Some(notices)).map(|_| ());
                    coverage = coverage.and(result);
                }
                _ => {}
            }
        }

        coverage
    }

    fn invalidate(&self) {
        let mut state = self
            .state
            .lock()
            .expect("private state lock is not poisoned");
        self.ready.store(false, Ordering::Release);
        state.invalidate();
    }

    async fn collect(
        &self,
        receiver: &mut tokio::sync::mpsc::UnboundedReceiver<KalshiWsEvent>,
        query: &AccountQuery,
        notices: &mut RecoveryNotices,
        on_advance: Option<&(dyn Fn() + Sync)>,
        gap_ages: &GapAges,
    ) -> anyhow::Result<CollectedRecovery> {
        let http = self.http.clone();
        let gap_start = gap_ages.pending().map(|gap| gap.retry_from).min();
        // Startup iff no deadline-extension callback (running recovery passes one)
        let startup = on_advance.is_none();
        let collection = async {
            // Only bootstrap distinguishes cash activity from a fatal context mismatch
            let before = if startup {
                Some(http.get_account_balance(query).await?.balance_dollars)
            } else {
                None
            };
            let started_at = get_atomic_clock_realtime().get_time_ns();

            let (notices_cutoff, start, tracked, owned, external, startup_pending, closes) = {
                let mut state = self
                    .state
                    .lock()
                    .expect("private state lock is not poisoned");

                let closes = state
                    .barrier
                    .lock()
                    .expect("settlement barrier lock")
                    .recovery_closes();
                (
                    state.begin_recovery(),
                    gap_start.map_or(state.start, |start| start.min(state.start)),
                    state.recovery_targets(),
                    state
                        .orders
                        .values()
                        .filter(|context| !context.order.is_closed())
                        .map(|context| context.order.clone())
                        .collect::<Vec<_>>(),
                    state.external_order_notices(),
                    state.startup_cash.is_some(),
                    closes,
                )
            };

            let mut snapshot = match collect_recovery_snapshot(
                &http, query, start, &tracked, &owned, gap_ages, &closes, on_advance,
            )
            .await
            {
                Err(e) if e.is::<FinalizedPositionConflict>() => {
                    // A contradiction must fence writes even when collection stops before planning.
                    self.state
                        .lock()
                        .expect("private state lock is not poisoned")
                        .barrier
                        .lock()
                        .expect("settlement barrier lock")
                        .block();
                    return Err(e);
                }
                result => result?,
            };

            for id in external {
                if snapshot
                    .orders
                    .iter()
                    .any(|order| order.order_id == id.as_str())
                {
                    continue;
                }

                let order = match http.get_order(id.as_str()).await {
                    Ok(response) => {
                        let order = response.order;
                        super::validate_order_scope(&order, query, false)?;
                        anyhow::ensure!(
                            order.order_id == id.as_str()
                                && snapshot
                                    .fills
                                    .iter()
                                    .filter(|fill| fill.order_id == id.as_str())
                                    .all(|fill| fill.ticker == order.ticker)
                                && gap_ages
                                    .pending()
                                    .filter(|gap| gap.venue_order_id == id)
                                    .all(|gap| gap.instrument_id.symbol.as_str() == order.ticker),
                            "external order lookup identity mismatch"
                        );
                        Some(order)
                    }
                    Err(
                        KalshiHttpError::Status(404)
                        | KalshiHttpError::Http { status: 404, .. }
                        | KalshiHttpError::Venue { status: 404, .. },
                    ) if snapshot
                        .fills
                        .iter()
                        .any(|fill| fill.order_id == id.as_str())
                        || gap_ages
                            .pending()
                            .any(|gap| gap.venue_order_id == id && !gap.fills.is_empty()) =>
                    {
                        None
                    }
                    Err(e) => return Err(e.into()),
                };
                snapshot.orders.extend(order);

                if let Some(on_advance) = on_advance {
                    on_advance();
                }
            }

            let balance = http.get_account_balance(query).await?;
            let total = balance.balance_dollars.0;
            anyhow::ensure!(
                total >= Decimal::ZERO && total.normalize().scale() <= 4,
                "invalid Direct cash precision"
            );
            let seconds =
                u64::try_from(balance.updated_ts).context("negative account timestamp")?;
            let nanos = seconds
                .checked_mul(1_000_000_000)
                .context("account timestamp overflow")?;

            if startup_pending {
                self.state
                    .lock()
                    .expect("private state lock is not poisoned")
                    .check_startup_cash(seconds, &snapshot.fills)?;
            }

            Ok(CollectedRecovery {
                cash_changed: before.is_some_and(|cash| cash != balance.balance_dollars),
                balance: total,
                ts_event: UnixNanos::from(nanos),
                snapshot,
                started_at,
                notices_cutoff,
                closes,
            })
        };

        self.receive_during(receiver, notices, collection).await
    }

    async fn receive_during<T>(
        &self,
        receiver: &mut tokio::sync::mpsc::UnboundedReceiver<KalshiWsEvent>,
        notices: &mut RecoveryNotices,
        work: impl Future<Output = anyhow::Result<T>>,
    ) -> anyhow::Result<T> {
        tokio::pin!(work);

        loop {
            tokio::select! {
                biased;
                event = receiver.recv() => match event {
                    Some(event) if self.ws_client.is_stale_event(&event) => {},
                    Some(KalshiWsEvent::Error { .. } | KalshiWsEvent::Ready { .. }) | None => {
                        anyhow::bail!("private transport changed during recovery");
                    }
                    Some(KalshiWsEvent::Message { generation, message }) => {
                        self.notice(&message, generation, Some(notices))?;
                    }
                    Some(_) => {},
                },
                result = &mut work => return result,
            }
        }
    }

    async fn prepare_settlements(
        &self,
        snapshot: &KalshiExecutionSnapshot,
        gap_ages: &GapAges,
        closes: &RecoveryCloses,
        on_advance: Option<&(dyn Fn() + Sync)>,
    ) -> anyhow::Result<PreparedSettlements> {
        let mut settlement_targets = {
            let state = self
                .state
                .lock()
                .expect("private state lock is not poisoned");
            state
                .positions
                .keys()
                .copied()
                .chain(state.recovery_targets())
                .chain(closes.deferred.iter().map(|(id, ..)| *id))
                .map(|id| id.symbol.to_string())
                .collect::<HashSet<_>>()
        };
        let fill_tickers: HashSet<_> = snapshot
            .fills
            .iter()
            .map(|fill| fill.ticker.as_str())
            .chain(
                gap_ages
                    .pending()
                    .map(|gap| gap.instrument_id.symbol.as_str()),
            )
            .collect();
        settlement_targets.extend(fill_tickers.iter().map(|ticker| (*ticker).to_owned()));
        let settled: Vec<_> = snapshot
            .positions_settled
            .iter()
            .filter(|position| settlement_targets.contains(&position.ticker))
            .collect();
        let mut settlements = Vec::new();
        let mut missing_counts = HashSet::new();

        for position in &settled {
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
            let authority = closes
                .deferred
                .iter()
                .find_map(|(pending, _, _, authority)| (*pending == id).then_some(*authority));
            let needs_opening = matches!(authority, Some(DeferredClose::Counts(_)))
                || !self
                    .state
                    .lock()
                    .expect("private state lock is not poisoned")
                    .has_verified_opening(id);
            let net = if needs_opening {
                let mut net = self
                    .settlement_net(&position.ticker, ts_settled, on_advance)
                    .await?;

                if let Some(DeferredClose::Counts(Some(previous))) = authority {
                    anyhow::ensure!(
                        net.is_none_or(|current| current == previous),
                        "settlement contract counts changed"
                    );
                    net = Some(previous);
                }

                if net.is_none() {
                    missing_counts.insert(id);
                }
                net
            } else {
                None
            };

            settlements.push(Settlement {
                instrument_id: id,
                value: value.0,
                ts_event: ts_settled,
                net,
            });

            if let Some(on_advance) = on_advance {
                on_advance();
            }
        }

        for &(id, value, ts_event, authority) in &closes.deferred {
            if authority == DeferredClose::Requested
                || settlements
                    .iter()
                    .any(|settlement| settlement.instrument_id == id)
            {
                continue;
            }

            let net = match authority {
                DeferredClose::Counts(None) => {
                    let net = self
                        .settlement_net(id.symbol.as_str(), ts_event, on_advance)
                        .await?;

                    if let Some(on_advance) = on_advance {
                        on_advance();
                    }
                    if net.is_none() {
                        missing_counts.insert(id);
                    }
                    net
                }
                DeferredClose::Counts(net) => net,
                DeferredClose::SettledPosition | DeferredClose::Requested => None,
            };
            settlements.push(Settlement {
                instrument_id: id,
                value,
                ts_event,
                net,
            });
        }

        let requests = self
            .state
            .lock()
            .expect("private state lock is not poisoned")
            .barrier
            .lock()
            .expect("settlement barrier lock")
            .requested();

        let mut requires_flat = Vec::new();

        for (id, value, ts_event) in requests {
            if settlements
                .iter()
                .any(|settlement| settlement.instrument_id == id)
            {
                continue;
            }

            if closes.sealed.contains(&id) {
                // A sealed market may still need to re-arm the barrier for this session.
                requires_flat.push(id);
                settlements.push(Settlement {
                    instrument_id: id,
                    value,
                    ts_event,
                    net: None,
                });
                continue;
            }

            let market = crate::providers::KalshiInstrumentProvider::load_market(
                &self.http,
                id.symbol.as_str(),
            )
            .await?;
            anyhow::ensure!(
                market.ticker == id.symbol.as_str()
                    && market.status == MarketStatus::Finalized
                    && matches!(market.exchange_index, Field::Value(shard) if i64::from(shard) == i64::from(self.config.exchange_index))
                    && matches!(market.settlement_value_dollars, Field::Value(actual) if actual.0 == value)
                    && timestamp(&market.settlement_ts)? == ts_event,
                "final close lacks authoritative settlement metadata"
            );
            let needs_counts = {
                let state = self
                    .state
                    .lock()
                    .expect("private state lock is not poisoned");
                state.provisional_openings.contains(&id)
                    || !state.has_verified_opening(id) && fill_tickers.contains(id.symbol.as_str())
            };
            let net = if needs_counts {
                let net = self
                    .settlement_net(id.symbol.as_str(), ts_event, on_advance)
                    .await?;

                if net.is_none() {
                    missing_counts.insert(id);
                }
                net
            } else {
                requires_flat.push(id);
                None
            };
            settlements.push(Settlement {
                instrument_id: id,
                value,
                ts_event,
                net,
            });

            if let Some(on_advance) = on_advance {
                on_advance();
            }
        }

        Ok(PreparedSettlements {
            settlements,
            requires_flat,
            missing_counts,
        })
    }

    async fn settlement_net(
        &self,
        ticker: &str,
        ts_settled: UnixNanos,
        on_advance: Option<&(dyn Fn() + Sync)>,
    ) -> anyhow::Result<Option<Decimal>> {
        let mut query = SettlementsQuery {
            ticker: Some(ticker.to_owned()),
            subaccount: self.config.subaccount,
            ..Default::default()
        };
        let mut pagination = Pagination::new(None);
        let mut shards = HashSet::new();
        let mut net = None;

        // Validate every scoped authority row before pagination can deduplicate it
        for _ in 0..100 {
            let page = self.http.get_settlements(&query).await?;
            let empty = page.settlements.is_empty();
            let mut advanced = false;

            for record in page.settlements {
                anyhow::ensure!(
                    record.ticker == ticker,
                    "settlement count market identity mismatch"
                );
                advanced |= shards.insert(record.exchange_index);
                if i64::from(record.exchange_index) != i64::from(self.config.exchange_index) {
                    continue;
                }

                anyhow::ensure!(
                    net.is_none(),
                    "settlement lacks unique contract-count authority"
                );
                anyhow::ensure!(
                    record.yes_count_fp.0 >= Decimal::ZERO
                        && record.no_count_fp.0 >= Decimal::ZERO
                        && timestamp(&Field::Value(record.settled_time))? == ts_settled,
                    "settlement counts or timestamp disagree"
                );
                net = Some(
                    record
                        .yes_count_fp
                        .0
                        .checked_sub(record.no_count_fp.0)
                        .context("settled contract count overflow")?,
                );
            }

            query.cursor = pagination.advance(page.cursor, empty)?;
            if query.cursor.is_none() {
                return Ok(net);
            }
            anyhow::ensure!(advanced, "settlement pagination contains no new identities");

            if let Some(on_advance) = on_advance {
                on_advance();
            }
        }

        anyhow::bail!("settlement pagination is incomplete")
    }

    async fn load_definitions(
        &self,
        snapshot: &KalshiExecutionSnapshot,
        settlements: &[Settlement],
        on_advance: Option<&(dyn Fn() + Sync)>,
    ) -> anyhow::Result<()> {
        let mut needed = HashSet::new();
        for settlement in settlements {
            needed.insert(settlement.instrument_id.symbol.to_string());
        }

        for order in &snapshot.orders {
            needed.insert(order.ticker.clone());
        }

        for position in &snapshot.positions {
            needed.insert(position.ticker.clone());
        }
        needed.extend(snapshot.fills.iter().map(|fill| fill.ticker.clone()));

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
                needed.insert(order.instrument_id().symbol.to_string());
            }
        }

        for ticker in needed {
            let id = crate::common::parse::parse_instrument_id(&ticker)?;
            if !self
                .definitions
                .read()
                .expect("instrument definitions lock is not poisoned")
                .contains_key(&id)
            {
                let definition = load_definition(&self.http, &ticker, snapshot.ts_init)
                    .await
                    .and_then(|definition| {
                        super::validate_definition(&definition, self.config.exchange_index)?;
                        Ok(definition)
                    });

                let mut definitions = self
                    .definitions
                    .write()
                    .expect("instrument definitions lock is not poisoned");

                if definitions.get(&id).is_some_and(|current| {
                    definition
                        .as_ref()
                        .map_or(true, |loaded| current.ts_init >= loaded.ts_init)
                }) {
                    continue;
                }

                let definition = definition?;

                if let Some(on_advance) = on_advance {
                    on_advance();
                }

                if let Some(sender) = &self.data_sender {
                    let data = InstrumentAny::BinaryOption(definition.clone()).into();
                    sender
                        .send(DataEvent::Data(data))
                        .map_err(|_| anyhow::anyhow!("private instrument receiver closed"))?;
                }

                definitions.insert(id, definition);
            }
        }

        for definition in self
            .definitions
            .read()
            .expect("instrument definitions lock is not poisoned")
            .values()
        {
            super::validate_definition(definition, self.config.exchange_index)?;
        }

        Ok(())
    }

    fn prepare_orders(
        &self,
        snapshot: &KalshiExecutionSnapshot,
        started_at: UnixNanos,
        gap_ages: &GapAges,
    ) -> anyhow::Result<PreparedOrders> {
        let mut holds = HashMap::new();
        let mut plans = Vec::new();
        let mut gaps = Vec::new();
        let mut retained: HashMap<_, Vec<_>> = HashMap::new();

        for gap in gap_ages.pending() {
            retained.entry(gap.venue_order_id).or_default().push(gap);
        }

        let mut by_order: HashMap<&str, Vec<_>> = HashMap::new();

        for fill in &snapshot.fills {
            by_order.entry(&fill.order_id).or_default().push(fill);
        }
        let mut state = self
            .state
            .lock()
            .expect("private state lock is not poisoned");

        for source in &snapshot.orders {
            let id = crate::common::parse::parse_instrument_id(&source.ticker)?;
            let definition = self
                .instrument_definition(&id)
                .context("private definition missing")?;
            anyhow::ensure!(
                state.source_order(source)?.is_some()
                    || source.fill_count_fp.0 <= Decimal::ZERO
                    || self.instruments.contains(&id),
                "external fill instrument must be loaded before execution connects"
            );
            let context = state.recovery_order(source, &definition, &self.emitter, started_at)?;

            let mut fills = Vec::new();

            for fill in by_order
                .remove(source.order_id.as_str())
                .into_iter()
                .flatten()
            {
                let mut report = reports::recovery_fill(
                    fill,
                    &definition,
                    self.emitter.account_id(),
                    source,
                    snapshot.ts_init,
                )?;

                if let Some(order) = &context {
                    report.client_order_id = Some(order.client_order_id());
                }
                state.note_rest_fill(fill, &report)?;
                fills.push(report);
            }
            let venue_id = VenueOrderId::new_checked(&source.order_id)?;
            let prior = retained.remove(&venue_id).unwrap_or_default();
            let mut known: HashMap<_, _> = fills.iter().map(|fill| (fill.trade_id, fill)).collect();
            let mut carried = Vec::new();
            let side = reports::direction(source.book_side, source.outcome_side)?;
            anyhow::ensure!(
                prior.iter().all(|gap| {
                    gap.instrument_id == id
                        && gap.shortfall_side().is_none_or(|pending| pending == side)
                }),
                "deferred fill order or instrument identity mismatch"
            );

            // A later order report must account for trades seen in earlier REST passes.
            for fill in prior.iter().flat_map(|gap| &gap.fills) {
                if let Some(current) = known.insert(fill.trade_id, fill) {
                    check_fill_evidence(fill, current)?;
                    continue;
                }

                anyhow::ensure!(
                    fill.instrument_id == id && fill.order_side == side,
                    "fill order or instrument identity mismatch"
                );
                let mut fill = fill.clone();
                fill.client_order_id = context.as_ref().map(Order::client_order_id);
                carried.push(fill);
            }

            fills.extend(carried);
            let (fills, gap) = state.select_recovery_fills(source, id, context.as_ref(), fills)?;
            let deferred_qty = gap.quantity;
            let missing_fills = gap.reason == GapReason::MissingFills
                || prior.iter().any(|pending| {
                    if pending.missing_qty.is_zero() {
                        return false;
                    }
                    let through = pending.required.through;
                    let cached = context.as_ref();
                    let covered =
                        cached.map_or(Decimal::ZERO, |order| filled_through(order, through));
                    let fresh: Decimal = fills
                        .iter()
                        .filter(|fill| {
                            fill.ts_event <= through
                                && !cached.is_some_and(|order| {
                                    order.trade_ids().contains(&&fill.trade_id)
                                })
                        })
                        .map(|fill| fill.last_qty.as_decimal())
                        .sum();
                    covered + fresh < pending.required.filled
                        || gap
                            .reported
                            .is_some_and(|report| !report.covers(pending.required))
                });

            if gap.reason == GapReason::MissingFills || !gap.fills.is_empty() {
                gaps.push(gap);
            }

            let Some(context) = context else {
                reports::order(
                    source,
                    &definition,
                    self.emitter.account_id(),
                    None,
                    snapshot.ts_init,
                )?;

                anyhow::ensure!(
                    source.fill_count_fp.0.is_zero() && fills.is_empty(),
                    RecoveryContextError::Order
                );

                if source.status != VenueStatus::Resting {
                    continue;
                }

                holds.insert(
                    ReservationId::Venue(venue_id),
                    super::account::hold(
                        side,
                        source.remaining_count_fp.0,
                        source.yes_price_dollars.0,
                    )?,
                );

                continue;
            };

            let plan = state.plan_recovered_order(
                source,
                &fills,
                &definition,
                &self.emitter,
                snapshot.ts_init,
                context.clone(),
                Some(deferred_qty),
                missing_fills,
            )?;

            if plan
                .as_ref()
                .map_or(!context.is_closed(), OrderPlan::is_open)
            {
                let (qty, price) = if let Some(plan) = &plan {
                    plan.hold_terms()
                } else {
                    (
                        context.leaves_qty().as_decimal(),
                        context
                            .price()
                            .context("stale order lacks cached price")?
                            .as_decimal(),
                    )
                };

                holds.insert(
                    ReservationId::Client(context.client_order_id()),
                    super::account::hold(context.order_side(), qty, price)?,
                );
            }

            if let Some(plan) = plan {
                plans.push(plan);
            }
        }

        for (order_id, rows) in by_order {
            let venue_order_id = VenueOrderId::new_checked(order_id)?;
            let id = crate::common::parse::parse_instrument_id(&rows[0].ticker)?;
            let definition = self
                .instrument_definition(&id)
                .context("private definition missing")?;
            let mut validated = Vec::new();
            let side = reports::direction(rows[0].book_side, rows[0].outcome_side)?;
            for raw in rows {
                let fill = reports::recovery_fill_evidence(
                    raw,
                    &definition,
                    self.emitter.account_id(),
                    snapshot.ts_init,
                )?;
                anyhow::ensure!(
                    fill.order_side == side,
                    "fill directions disagree for {order_id}"
                );
                state.note_rest_fill(raw, &fill)?;
                if state.missing_order_fill_pending(&fill)? {
                    validated.push(fill);
                }
            }
            validated.sort_by_key(|fill| (fill.ts_event, fill.trade_id));
            let Some(first) = validated.first() else {
                continue;
            };
            let retry_from = first.ts_event;
            let mut required = Coverage {
                through: retry_from,
                filled: Decimal::ZERO,
            };

            for fill in &validated {
                required.filled = required
                    .filled
                    .checked_add(fill.last_qty.as_decimal())
                    .context("deferred fill count overflow")?;
                required.through = fill.ts_event;
            }
            gaps.push(FillGap {
                venue_order_id,
                instrument_id: id,
                reported: None,
                reason: GapReason::MissingOrder,
                retry_from,
                required,
                fills: validated,
                quantity: required.filled,
                missing_qty: Decimal::ZERO,
            });
        }
        gaps.sort_by_key(|gap| gap.venue_order_id);
        Ok((plans, holds, gaps))
    }

    fn instrument_definition(&self, id: &InstrumentId) -> Option<BinaryOption> {
        self.definitions
            .read()
            .expect("instrument definitions lock is not poisoned")
            .get(id)
            .cloned()
    }
}

struct PreparedSettlements {
    settlements: Vec<Settlement>,
    requires_flat: Vec<InstrumentId>,
    missing_counts: HashSet<InstrumentId>,
}

type PreparedOrders = (
    Vec<OrderPlan>,
    HashMap<ReservationId, Decimal>,
    Vec<FillGap>,
);

#[derive(Debug)]
enum RecoveryOutcome {
    Complete,
    Incomplete(anyhow::Error),
}

struct CollectedRecovery {
    balance: Decimal,
    ts_event: UnixNanos,
    cash_changed: bool,
    snapshot: KalshiExecutionSnapshot,
    started_at: UnixNanos,
    notices_cutoff: u64,
    closes: RecoveryCloses,
}

// Concurrent execution can explain missing context, so startup retries instead of failing
fn retry_if_active<T>(result: anyhow::Result<T>, active: bool) -> anyhow::Result<T> {
    match result {
        Err(e) if active && e.is::<RecoveryContextError>() => {
            anyhow::bail!("Kalshi account changed during recovery: {e}")
        }
        result => result,
    }
}

// Read under the recovery lock so orders admitted during the pass keep their holds
fn pending_holds(
    state: &PrivateState,
    snapshot: &KalshiExecutionSnapshot,
) -> anyhow::Result<Vec<(ReservationId, Decimal)>> {
    let mut holds = Vec::new();

    for order in state
        .orders
        .values()
        .map(|context| &context.order)
        .filter(|order| !order.is_closed())
    {
        let reported = snapshot.orders.iter().any(|source| {
            source.client_order_id == order.client_order_id().as_str()
                || order
                    .venue_order_id()
                    .is_some_and(|id| id.as_str() == source.order_id)
        });

        if reported {
            continue;
        }

        let price = order.price().context("pending order lacks price")?;
        let hold = super::account::hold(
            order.order_side(),
            order.leaves_qty().as_decimal(),
            price.as_decimal(),
        )?;
        holds.push((ReservationId::Client(order.client_order_id()), hold));
    }

    Ok(holds)
}

fn relevant(message: &KalshiWsMessage, scope: &AccountQuery) -> bool {
    let data = match message {
        KalshiWsMessage::UserOrder(data)
        | KalshiWsMessage::Fill(data)
        | KalshiWsMessage::MarketPosition(data) => data,
        _ => return false,
    };

    let account = data
        .msg
        .get("subaccount")
        .or_else(|| data.msg.get("subaccount_number"));

    let account = match account {
        Some(value) => match value.as_u64() {
            Some(value) => value,
            None => return false,
        },
        None if scope.subaccount == 0 => 0,
        None => return false,
    };

    if account != u64::from(scope.subaccount) {
        return false;
    }

    data.msg
        .get("exchange_index")
        .and_then(serde_json::Value::as_u64)
        .is_none_or(|actual| actual == u64::from(scope.exchange_index))
}

#[cfg(test)]
mod tests {
    #[cfg(not(all(feature = "simulation", madsim)))]
    use nautilus_core::UUID4;
    use nautilus_core::time::get_atomic_clock_realtime;
    #[cfg(not(all(feature = "simulation", madsim)))]
    use nautilus_model::identifiers::ClientOrderId;
    use nautilus_model::{enums::AccountType, types::Currency};
    use rstest::rstest;

    use super::*;
    use crate::config::KalshiDataClientConfig;

    #[cfg(not(all(feature = "simulation", madsim)))]
    impl PrivateStream {
        async fn recover(
            &self,
            receiver: &mut tokio::sync::mpsc::UnboundedReceiver<KalshiWsEvent>,
            on_advance: Option<&(dyn Fn() + Sync)>,
            gap_ages: &mut GapAges,
        ) -> anyhow::Result<RecoveryOutcome> {
            self.recover_logged(receiver, on_advance, gap_ages, false)
                .await
        }
    }

    #[cfg(not(all(feature = "simulation", madsim)))]
    #[rstest]
    #[case::no_progress(false, 30)]
    #[case::paginated_progress(true, 32)]
    #[tokio::test(start_paused = true)]
    async fn recovery_deadline_tracks_validated_pagination(
        #[case] progress: bool,
        #[case] expected_seconds: u64,
    ) {
        let start = time::Instant::now();
        let deadline = RecoveryDeadline::new();
        let recover = async {
            time::sleep(Duration::from_secs(16)).await;

            if progress {
                deadline.extend();
            }
            time::sleep(Duration::from_secs(16)).await;
        };
        let completed = tokio::select! {
            biased;
            () = deadline.expired() => false,
            () = recover => true,
        };

        assert_eq!(completed, progress);
        assert_eq!(start.elapsed(), Duration::from_secs(expected_seconds));
    }

    #[rstest]
    #[case::startup(true, false, 2)]
    #[case::runtime(false, false, 1)]
    #[case::failed_startup(true, true, 1)]
    #[case::failed_runtime(false, true, 0)]
    #[tokio::test]
    async fn recovery_balance_reads_follow_the_phase(
        #[case] startup: bool,
        #[case] invalid_cutoff: bool,
        #[case] expected_reads: usize,
    ) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let transport = KalshiDataClientConfig {
            api_key_id: Some("recovery-balance-test".into()),
            private_key: Some(keys::rsa_pkcs8().into()),
            base_url_http: Some(format!("http://{address}").into()),
            ..Default::default()
        };
        let observed = Arc::new(Mutex::new(Vec::new()));
        let mut fixtures: serde_json::Value =
            serde_json::from_str(include_str!("../../test_data/rest_responses.json")).unwrap();
        // Direct cash precision is validated (max 4 decimals); the shared fixture has 6.
        fixtures["balance"]["balance_dollars"] = serde_json::Value::String("123.4567".to_string());

        let peer = nautilus_common::live::dst::task::spawn(serve_recovery(
            listener,
            Arc::clone(&observed),
            move |target| {
                let route = target.split('?').next().unwrap();
                let key = match route {
                    "/account/limits" => "limits",
                    "/account/endpoint_costs" => "costs",
                    "/portfolio/balance" => "balance",
                    "/historical/cutoff" if invalid_cutoff => {
                        let mut cutoff = fixtures["cutoff"].clone();
                        cutoff
                            .as_object_mut()
                            .unwrap()
                            .remove("market_positions_last_updated_ts");
                        return (200, cutoff);
                    }
                    "/historical/cutoff" => "cutoff",
                    "/portfolio/orders" | "/historical/orders" => "empty_orders",
                    "/portfolio/fills" | "/historical/fills" => "empty_fills",
                    "/portfolio/positions" => "empty_positions",
                    _ => panic!("unexpected request {target}"),
                };
                (200, fixtures[key].clone())
            },
        ));
        let mut private = stream(&transport);
        private.http = KalshiHttpClient::new_authenticated(&transport).unwrap();
        let (_sender, mut receiver) = tokio::sync::mpsc::unbounded_channel();
        let advance = || {};
        let on_advance = if startup {
            None
        } else {
            Some(&advance as &(dyn Fn() + Sync))
        };
        let collected = time::timeout(
            Duration::from_secs(8),
            private.collect(
                &mut receiver,
                &private.config.account_query(),
                &mut RecoveryNotices::default(),
                on_advance,
                &GapAges::default(),
            ),
        )
        .await
        .unwrap();
        peer.abort();

        assert_eq!(collected.is_err(), invalid_cutoff);
        let observed = observed.lock().unwrap();
        assert_eq!(
            observed
                .iter()
                .filter(|route| route.starts_with("/portfolio/balance"))
                .count(),
            expected_reads,
        );
    }

    #[tokio::test]
    async fn refresh_requests_coalesce_only_the_queued_burst() {
        let (sender, mut requests) = tokio::sync::mpsc::unbounded_channel();
        for _ in 0..8 {
            sender.send(PrivateStreamCommand::Refresh).unwrap();
        }

        assert!(matches!(
            PrivateStreamCommand::next_refresh(&mut requests).await,
            Some(PrivateStreamCommand::Refresh)
        ));
        assert!(requests.is_empty());

        sender.send(PrivateStreamCommand::Refresh).unwrap();
        drop(sender);
        assert!(matches!(
            PrivateStreamCommand::next_refresh(&mut requests).await,
            Some(PrivateStreamCommand::Refresh)
        ));
        assert!(
            PrivateStreamCommand::next_refresh(&mut requests)
                .await
                .is_none()
        );
    }

    #[rstest]
    #[case(Some(serde_json::json!(7)), false, true)]
    #[case(Some(serde_json::json!(0)), true, false)]
    #[case(Some(serde_json::json!(-1)), false, false)]
    #[case(Some(serde_json::Value::Null), false, false)]
    #[case(Some(serde_json::json!("7")), false, false)]
    #[case(None, true, false)]
    fn account_notices_require_matching_identity(
        #[case] identity: Option<serde_json::Value>,
        #[case] expected_primary: bool,
        #[case] expected_numbered: bool,
        #[values(0, 7)] subaccount: u32,
    ) {
        let fixtures: serde_json::Value =
            serde_json::from_str(include_str!("../../test_data/websocket_messages.json")).unwrap();

        for key in ["fill", "position_notice", "order_native"] {
            for field in ["subaccount", "subaccount_number"] {
                let mut raw = fixtures[key].clone();
                let payload = raw["msg"].as_object_mut().unwrap();
                payload.remove("subaccount");
                payload.remove("subaccount_number");
                payload.insert("exchange_index".into(), 3.into());
                if let Some(value) = &identity {
                    payload.insert(field.into(), value.clone());
                }

                let message: KalshiWsMessage = serde_json::from_value(raw).unwrap();
                assert_eq!(
                    relevant(
                        &message,
                        &AccountQuery {
                            subaccount,
                            exchange_index: 3
                        }
                    ),
                    if subaccount == 0 {
                        expected_primary
                    } else {
                        expected_numbered
                    },
                    "{key} {field}"
                );
                assert!(!relevant(
                    &message,
                    &AccountQuery {
                        subaccount,
                        exchange_index: 1
                    }
                ));
            }
        }
    }

    #[rstest]
    #[case(KalshiWsEvent::Ready {generation: 2})]
    #[case(KalshiWsEvent::Error {generation: 2, message: "transport lost".into()})]
    fn preparation_epoch_change_invalidates_account_coverage(#[case] event: KalshiWsEvent) {
        let stream = stream(&KalshiDataClientConfig::default());
        let state = Arc::clone(&stream.state);
        let ready = Arc::clone(&stream.ready);
        state.lock().unwrap().epoch = Some((1, 2));
        let session = state.lock().unwrap().session.clone();

        let (sender, mut receiver) = tokio::sync::mpsc::unbounded_channel();
        sender.send(event).unwrap();
        assert_eq!(
            stream
                .check_preparation(&mut receiver, &mut RecoveryNotices::default())
                .unwrap_err()
                .to_string(),
            "private connection changed during preparation"
        );
        assert!(!ready.load(Ordering::Acquire));
        assert_ne!(state.lock().unwrap().session, session);
        assert_eq!(state.lock().unwrap().epoch, None);
        assert!(receiver.try_recv().is_err());
    }

    #[rstest]
    fn failed_preparation_drains_queued_order_notices() {
        let mut private = stream(&KalshiDataClientConfig::default());
        private.config.exchange_index = 3;
        let fixtures: serde_json::Value =
            serde_json::from_str(include_str!("../../test_data/rest_responses.json")).unwrap();
        let message = serde_json::from_value(serde_json::json!({
            "type": "user_order",
            "sid": 1,
            "msg": fixtures["order"]["order"],
        }))
        .unwrap();
        let (sender, mut receiver) = tokio::sync::mpsc::unbounded_channel();
        let partial = serde_json::from_value(serde_json::json!({
            "type": "user_order",
            "sid": 1,
            "msg": {"order_id": "partial-order", "fill_count_fp": "0.00"},
        }))
        .unwrap();
        sender
            .send(KalshiWsEvent::Message {
                generation: 0,
                message: partial,
            })
            .unwrap();

        sender
            .send(KalshiWsEvent::Message {
                generation: 0,
                message,
            })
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

        private.confirm_orders_after_failed_preparation(
            &snapshot,
            (0, 0),
            &mut receiver,
            &mut notices,
        );

        assert!(receiver.is_empty());
        assert!(!private.ready.load(Ordering::Acquire));
        assert_eq!(
            private
                .state
                .lock()
                .unwrap()
                .check_notices(&snapshot, &[], &notices, u64::MAX)
                .result
                .unwrap_err()
                .to_string(),
            "REST recovery lacks a notified order",
        );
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
            instruments: HashSet::new(),
            ready: Arc::clone(&ready),
            ws_client,
        }
    }

    #[rstest]
    #[case::collected(false)]
    #[case::delayed(true)]
    #[tokio::test]
    async fn external_recovery_defers_missing_fill_evidence(#[case] delayed: bool) {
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
            fill.order_id = order.order_id.clone();
            fill.book_side = side;
            fill.outcome_side = outcome;
            fill.ticker = order.ticker.clone();
            fill.market_ticker = order.ticker.clone();
            fill.count_fp = FixedPoint(Decimal::ONE);
            orders.push(order);
            fills.push(fill);
        }

        let complete_fills = fills.clone();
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

        let mut snapshot = KalshiExecutionSnapshot {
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
        if delayed {
            let (plans, holds, gaps) = private
                .prepare_orders(&snapshot, snapshot.ts_init, &GapAges::default())
                .unwrap();
            assert_eq!(gaps.len(), 2);
            assert!(gaps.iter().all(|gap| {
                gap.reason == GapReason::MissingFills
                    && gap.quantity.is_zero()
                    && gap.fills.is_empty()
            }));
            assert_eq!(plans.len(), 2);
            assert_eq!(holds.len(), 2);
            assert!(
                plans
                    .iter()
                    .all(|plan| plan.is_open() && plan.hold_terms().0 == Decimal::ONE)
            );
            snapshot.fills = complete_fills;
        }

        let (plans, holds, gaps) = private
            .prepare_orders(&snapshot, snapshot.ts_init, &GapAges::default())
            .unwrap();
        assert_eq!(plans.len(), 2);
        assert!(holds.is_empty());
        assert!(gaps.is_empty());
        assert!(
            plans
                .iter()
                .all(|plan| !plan.is_open() && plan.has_events())
        );

        private.instruments.clear();
        assert_eq!(
            private
                .prepare_orders(&snapshot, snapshot.ts_init, &GapAges::default())
                .err()
                .unwrap()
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

        let (plans, holds, _) = private
            .prepare_orders(&snapshot, snapshot.ts_init, &GapAges::default())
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
        next.trade_id = "trade-b".into();
        next.count_fp = FixedPoint(Decimal::new(5, 2));
        next.created_time = Field::Value("2026-10-16T02:02:02.200000002Z".parse().unwrap());
        snapshot.fills.push(next);

        let (plans, holds, _) = private
            .prepare_orders(&snapshot, snapshot.ts_init, &GapAges::default())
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

        let result = stream
            .prepare_settlements(
                &snapshot,
                &GapAges::default(),
                &RecoveryCloses::default(),
                None,
            )
            .await;
        server.await.unwrap();

        if final_market {
            let PreparedSettlements {
                settlements,
                requires_flat,
                missing_counts,
            } = result.unwrap();
            assert!(missing_counts.is_empty());
            assert!(requires_flat.is_empty());
            assert_eq!(settlements.len(), 1);
            assert_eq!(settlements[0].instrument_id, id);
            assert_eq!(settlements[0].value, Decimal::ONE);
            assert_eq!(
                settlements[0].ts_event,
                nautilus_core::datetime::try_datetime_to_unix_nanos(timestamp).unwrap()
            );
            assert_eq!(settlements[0].net, None);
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
    #[cfg(not(all(feature = "simulation", madsim)))]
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

            let snapshot = collect_recovery_snapshot(
                &http,
                &AccountQuery {
                    subaccount: 0,
                    exchange_index: 3,
                },
                start,
                &tracked,
                &owned,
                &GapAges::default(),
                &RecoveryCloses::default(),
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

    #[cfg(not(all(feature = "simulation", madsim)))]
    async fn serve_recovery(
        listener: tokio::net::TcpListener,
        observed: Arc<Mutex<Vec<String>>>,
        reply: impl Fn(&str) -> (u16, serde_json::Value) + Send + 'static,
    ) {
        serve_recovery_with(listener, observed, |target| {
            std::future::ready(reply(&target))
        })
        .await;
    }

    #[cfg(not(all(feature = "simulation", madsim)))]
    async fn serve_recovery_with<F>(
        listener: tokio::net::TcpListener,
        observed: Arc<Mutex<Vec<String>>>,
        reply: impl Fn(String) -> F,
    ) where
        F: Future<Output = (u16, serde_json::Value)>,
    {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        loop {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            while !request.ends_with(b"\r\n\r\n") {
                request.push(socket.read_u8().await.unwrap());
            }

            let request = String::from_utf8(request).unwrap();
            let target = request
                .lines()
                .next()
                .unwrap()
                .split_whitespace()
                .nth(1)
                .unwrap();
            observed.lock().unwrap().push(target.to_owned());
            let (status, body) = reply(target.to_owned()).await;
            let body = body.to_string();
            let response = format!(
                "HTTP/1.1 {status} Response\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            socket.write_all(response.as_bytes()).await.unwrap();
        }
    }

    #[cfg(not(all(feature = "simulation", madsim)))]
    #[rstest]
    #[case::empty("empty", Ok(None))]
    #[case::net_zero("zero", Ok(Some(Decimal::ZERO)))]
    #[case::duplicate("duplicate", Err("unique contract-count authority"))]
    #[case::negative("negative", Err("counts or timestamp disagree"))]
    #[case::timestamp("timestamp", Err("counts or timestamp disagree"))]
    #[case::wrong_ticker("ticker", Err("count market identity mismatch"))]
    #[case::incomplete("incomplete", Err("pagination"))]
    #[tokio::test]
    async fn settlement_count_absence_requires_a_complete_scoped_read(
        #[case] scenario: &str,
        #[case] expected: Result<Option<Decimal>, &str>,
    ) {
        use serde_json::{Value, json};

        let fixtures: Value =
            serde_json::from_str(include_str!("../../test_data/rest_responses.json")).unwrap();
        let mut row = fixtures["settlements"]["settlements"][0].clone();
        let settled_at = timestamp(&Field::Value(
            row["settled_time"].as_str().unwrap().parse().unwrap(),
        ))
        .unwrap();
        row["yes_count_fp"] = "0.00".into();
        row["no_count_fp"] = "0.00".into();
        if scenario == "negative" {
            row["yes_count_fp"] = "-1.00".into();
        } else if scenario == "timestamp" {
            row["settled_time"] = "2026-10-16T08:08:09Z".into();
        } else if scenario == "ticker" {
            row["ticker"] = "ANOTHER-MARKET".into();
        }
        let records = match scenario {
            "empty" | "incomplete" => vec![],
            "duplicate" => vec![row.clone(), row],
            _ => vec![row],
        };
        let cursor = if scenario == "incomplete" {
            "unexpected-next-page"
        } else {
            ""
        };
        let settlements = json!({"settlements": records, "cursor": cursor});
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let config = KalshiDataClientConfig {
            base_url_http: Some(format!("http://{}", listener.local_addr().unwrap()).into()),
            api_key_id: Some("recovery-test".into()),
            private_key: Some(keys::rsa_pkcs8().into()),
            ..Default::default()
        };
        let mut stream = stream(&config);
        stream.config.exchange_index = 3;
        stream.http = KalshiHttpClient::new_authenticated(&config).unwrap();
        let server = serve_recovery(listener, Arc::default(), move |target| {
            let body = match target.split('?').next().unwrap() {
                "/account/limits" => &fixtures["limits"],
                "/account/endpoint_costs" => &fixtures["costs"],
                "/portfolio/settlements" => &settlements,
                _ => panic!("unexpected request {target}"),
            };
            (200, body.clone())
        });

        let server = tokio::spawn(server); // tokio-import-ok

        let result = stream.settlement_net("TEST-MARKET", settled_at, None).await;
        server.abort();

        match expected {
            Ok(net) => assert_eq!(result.unwrap(), net),
            Err(message) => {
                let error = result.unwrap_err().to_string();
                assert!(error.contains(message), "{error}");
            }
        }
    }

    #[cfg(not(all(feature = "simulation", madsim)))]
    #[rstest]
    #[case::matching_count("0.50", true)]
    #[case::conflicting_count("1.00", false)]
    #[tokio::test]
    async fn settlement_verifies_counts_after_provisional_opening(
        #[case] count: &str,
        #[case] covered: bool,
    ) {
        use serde_json::{Value, json};

        use crate::http::models::{BookSide, Fill, FixedPoint, MarketPosition, OutcomeSide};

        let fixtures: Value =
            serde_json::from_str(include_str!("../../test_data/rest_responses.json")).unwrap();
        let definitions: Value =
            serde_json::from_str(include_str!("../../test_data/instruments.json")).unwrap();
        let market = definitions["definitions"]["settled"]["market"].clone();
        let ticker = market["ticker"].as_str().unwrap().to_owned();
        let settled = market["settlement_ts"].as_str().unwrap().parse().unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let transport = KalshiDataClientConfig {
            base_url_http: Some(format!("http://{}", listener.local_addr().unwrap()).into()),
            api_key_id: Some("recovery-test".into()),
            private_key: Some(keys::rsa_pkcs8().into()),
            ..Default::default()
        };
        let mut private = stream(&transport);
        private.config.exchange_index = 2;
        private.http = KalshiHttpClient::new_authenticated(&transport).unwrap();
        let definition = crate::http::parse::parse_instrument(
            &serde_json::from_value(market.clone()).unwrap(),
            &serde_json::from_value(definitions["definitions"]["settled"]["event"].clone())
                .unwrap(),
            1.into(),
        )
        .unwrap();
        let id = definition.id;
        private.instruments.insert(id);
        private
            .definitions
            .write()
            .unwrap()
            .insert(id, definition.clone());

        let mut fill: Fill = serde_json::from_value(fixtures["fills"]["fills"][0].clone()).unwrap();
        fill.ticker.clone_from(&ticker);
        fill.market_ticker.clone_from(&ticker);
        fill.exchange_index = 2;
        fill.book_side = BookSide::Bid;
        fill.outcome_side = OutcomeSide::Yes;
        fill.count_fp = FixedPoint(Decimal::new(50, 2));
        let mut position: MarketPosition =
            serde_json::from_value(fixtures["positions"]["market_positions"][0].clone()).unwrap();
        position.ticker.clone_from(&ticker);
        position.exchange_index = 2;
        position.position_fp = fill.count_fp;

        let mut snapshot = KalshiExecutionSnapshot {
            positions: vec![position.clone()],
            positions_settled: Vec::new(),
            orders: Vec::new(),
            fills: vec![fill],
            ts_init: u64::MAX.into(),
            lookback_start: None,
            cutoff: serde_json::from_value(fixtures["cutoff"].clone()).unwrap(),
        };
        let (_, _, gaps) = private
            .prepare_orders(&snapshot, snapshot.ts_init, &GapAges::default())
            .unwrap();
        let position_gaps = position_gaps(&gaps, |_, _| Decimal::ZERO, |_| false).unwrap();
        {
            let mut state = private.state.lock().unwrap();
            let openings = state
                .openings(
                    &[],
                    &snapshot.positions,
                    &[],
                    &position_gaps,
                    &HashSet::new(),
                )
                .unwrap();
            state.positions = openings.positions;
            state.provisional_openings = openings.provisional;
            assert_eq!(state.positions[&id], Decimal::ZERO);
            assert!(!state.has_verified_opening(id));
        }

        let mut order = fixtures["order"]["order"].clone();
        order["ticker"] = ticker.clone().into();
        order["order_id"] = snapshot.fills[0].order_id.clone().into();
        order["client_order_id"] = "".into();
        order["book_side"] = "bid".into();
        order["outcome_side"] = "yes".into();
        order["exchange_index"] = 2.into();
        order["initial_count_fp"] = "0.50".into();
        order["fill_count_fp"] = "0.50".into();
        order["remaining_count_fp"] = "0.00".into();
        order["status"] = "executed".into();
        snapshot.orders.push(serde_json::from_value(order).unwrap());
        snapshot.positions.clear();
        position.last_updated_ts = settled;
        snapshot.positions_settled.push(position);

        let mut record = fixtures["settlements"]["settlements"][0].clone();
        record["ticker"] = ticker.into();
        record["exchange_index"] = 2.into();
        record["yes_count_fp"] = count.into();
        record["no_count_fp"] = "0.00".into();
        record["settled_time"] = market["settlement_ts"].clone();
        let requests = Arc::new(Mutex::new(Vec::new()));

        let peer = tokio::spawn(serve_recovery(
            // tokio-import-ok
            listener,
            Arc::clone(&requests),
            move |target| {
                let path = target.split('?').next().unwrap();
                let response = match path {
                    "/account/limits" => fixtures["limits"].clone(),
                    "/account/endpoint_costs" => fixtures["costs"].clone(),
                    "/portfolio/settlements" => json!({"settlements":[record],"cursor":""}),
                    _ if path.starts_with("/markets/") => json!({"market": market}),
                    _ => panic!("unexpected request {target}"),
                };
                (200, response)
            },
        ));

        let prepared = private
            .prepare_settlements(
                &snapshot,
                &GapAges::default(),
                &RecoveryCloses::default(),
                None,
            )
            .await
            .unwrap();
        peer.abort();
        assert!(
            requests
                .lock()
                .unwrap()
                .iter()
                .any(|target| target.starts_with("/portfolio/settlements?"))
        );
        assert_eq!(prepared.settlements[0].net, Some(count.parse().unwrap()));

        let mut gap_ages = GapAges::default();
        gap_ages.remember(gaps).unwrap();
        snapshot.fills.clear();
        let (plans, _, gaps) = private
            .prepare_orders(&snapshot, snapshot.ts_init, &gap_ages)
            .unwrap();
        assert_eq!(plans.len(), 1);
        assert!(gaps.is_empty());
        let mut state = private.state.lock().unwrap();
        let openings = state.openings(
            &plans,
            &[],
            &prepared.settlements,
            &PositionGaps::new(),
            &HashSet::new(),
        );

        if covered {
            let openings = openings.unwrap();
            assert!(!openings.provisional.contains(&id));
            let projected = state
                .preview(&plans, &openings.positions, &prepared.settlements)
                .unwrap();
            assert_eq!(projected[&id], Decimal::ZERO);
            state.positions = openings.positions;
            state.provisional_openings = openings.provisional;
            let (sender, _events) = tokio::sync::mpsc::unbounded_channel();
            private.emitter.set_sender(sender);
            state.apply_plans(plans, &private.emitter).unwrap();
            let settlement = &prepared.settlements[0];
            state
                .settle(
                    &definition,
                    settlement.value,
                    settlement.ts_event,
                    snapshot.ts_init,
                    &private.emitter,
                )
                .unwrap();
        } else {
            assert!(openings.err().unwrap().is::<RecoveryContextError>());
            assert!(!state.has_verified_opening(id));
        }
        assert_eq!(state.barrier.lock().unwrap().sealed(id), covered);
    }

    #[cfg(not(all(feature = "simulation", madsim)))]
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum GapScenario {
        StaleCancel,
        WebSocketFirst,
        MissingFill,
        ExternalNotice,
        ExternalBehind,
        LaterFill,
        LaterFillCovered,
        RetainedDirect,
        RetainedDirectWithNewNotice,
        RetainedHistory,
        RetainedSettledPosition,
        MissingSettledCounts,
        MissingCountsWithoutOpening,
        MissingRequestedCounts,
        CountedCloseOmitted,
        CountedCloseWithStalePosition,
        FillNoticeWithoutOrder,
        CountedCloseWithNoticeOnly,
        CountedCloseWithAliasError,
        BootstrapGap,
    }

    #[cfg(not(all(feature = "simulation", madsim)))]
    #[rstest]
    #[case::orphan_then_stale_cancel(GapScenario::StaleCancel)]
    #[case::websocket_first(GapScenario::WebSocketFirst)]
    #[case::order_ahead_of_fills(GapScenario::MissingFill)]
    #[case::external_notice_after_orphan(GapScenario::ExternalNotice)]
    #[case::external_notice_after_order_behind(GapScenario::ExternalBehind)]
    #[case::later_fill_after_missing_fill(GapScenario::LaterFill)]
    #[case::newer_report_does_not_cover_earlier_shortfall(GapScenario::LaterFillCovered)]
    #[case::retained_only_direct_hit(GapScenario::RetainedDirect)]
    #[case::retained_only_with_new_notice(GapScenario::RetainedDirectWithNewNotice)]
    #[case::retained_only_history_hit(GapScenario::RetainedHistory)]
    #[case::retained_only_settled_position(GapScenario::RetainedSettledPosition)]
    #[case::missing_settled_position_counts(GapScenario::MissingSettledCounts)]
    #[case::filled_order_still_needs_opening_counts(GapScenario::MissingCountsWithoutOpening)]
    #[case::missing_requested_close_counts(GapScenario::MissingRequestedCounts)]
    #[case::counted_close_then_omitted(GapScenario::CountedCloseOmitted)]
    #[case::counted_close_then_stale_position(GapScenario::CountedCloseWithStalePosition)]
    #[case::fill_notice_without_order(GapScenario::FillNoticeWithoutOrder)]
    #[case::counted_close_with_notice_only(GapScenario::CountedCloseWithNoticeOnly)]
    #[case::counted_close_with_alias_error(GapScenario::CountedCloseWithAliasError)]
    #[case::bootstrap_retries_provisional_opening(GapScenario::BootstrapGap)]
    #[tokio::test]
    async fn private_recovery_applies_independent_fill_while_evidence_is_missing(
        #[case] scenario: GapScenario,
    ) {
        use std::sync::atomic::AtomicUsize;

        use futures_util::StreamExt;
        use nautilus_common::messages::{ExecutionEvent, ExecutionReport};
        use nautilus_live::{runner::AsyncRunner, testing::ExecutionHarness};
        use nautilus_model::{
            data::InstrumentClose,
            enums::{InstrumentCloseType, OrderSide, OrderStatus, OrderType},
            events::{OrderAccepted, OrderEventAny, OrderSubmitted},
            identifiers::{StrategyId, TradeId},
            orders::builder::OrderTestBuilder,
            types::{Price, Quantity},
        };
        use serde_json::{Value, json};

        let bootstrap = scenario == GapScenario::BootstrapGap;
        let behind = scenario == GapScenario::ExternalBehind;
        let external_notice = behind || scenario == GapScenario::ExternalNotice;
        let later_fill_covered = scenario == GapScenario::LaterFillCovered;
        let later_fill = later_fill_covered || scenario == GapScenario::LaterFill;
        let stale_cancel = scenario == GapScenario::StaleCancel;
        let missing_fills = later_fill || scenario == GapScenario::MissingFill;
        let notice_only = scenario == GapScenario::CountedCloseWithNoticeOnly;
        let alias_error = scenario == GapScenario::CountedCloseWithAliasError;
        let counted_close = matches!(
            scenario,
            GapScenario::CountedCloseOmitted
                | GapScenario::CountedCloseWithStalePosition
                | GapScenario::CountedCloseWithNoticeOnly
                | GapScenario::CountedCloseWithAliasError
        );
        let settled_lookup = counted_close || scenario == GapScenario::RetainedSettledPosition;
        let requested_close = scenario == GapScenario::MissingRequestedCounts;
        let no_opening = scenario == GapScenario::MissingCountsWithoutOpening;
        let newer_notice = scenario == GapScenario::RetainedDirectWithNewNotice;
        let sparse_notice = scenario == GapScenario::FillNoticeWithoutOrder;
        let fill_notice = newer_notice || sparse_notice || scenario == GapScenario::RetainedDirect;
        let stale_position = scenario == GapScenario::MissingSettledCounts;
        let missing_counts = requested_close || no_opening || stale_position;
        let seal_pass = if stale_position {
            4
        } else if missing_counts || notice_only || alias_error {
            3
        } else {
            2
        };
        let settlement = settled_lookup || missing_counts;
        let unbound =
            bootstrap || settlement || fill_notice || scenario == GapScenario::RetainedHistory;
        let independent_retry = external_notice || unbound;

        tokio::time::timeout(Duration::from_secs(20), async {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let websocket = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let transport = KalshiDataClientConfig {
                api_key_id: Some("recovery-test".into()),
                private_key: Some(keys::rsa_pkcs8().into()),
                base_url_http: Some(format!("http://{}", listener.local_addr().unwrap()).into()),
                base_url_ws: Some(format!("ws://{}/ws", websocket.local_addr().unwrap()).into()),
                ..Default::default()
            };

            let sockets = tokio::spawn(async move {
                // tokio-import-ok
                let (socket, _) = websocket.accept().await.unwrap();
                let mut ws = tokio_tungstenite::accept_async(socket).await.unwrap();
                while ws.next().await.is_some() {}
            });

            let mut fixtures: Value =
                serde_json::from_str(include_str!("../../test_data/rest_responses.json")).unwrap();
            fixtures["balance"]["balance_dollars"] = "123.4500".into();
            let definitions: Value =
                serde_json::from_str(include_str!("../../test_data/instruments.json")).unwrap();

            let mut private = stream(&transport);
            private.config.exchange_index = 2;
            private.http = KalshiHttpClient::new_authenticated(&transport).unwrap();
            let (ws_client, _transport_events) = KalshiWebSocketClient::new(transport).unwrap();
            private.ws_client = ws_client.clone();

            let instruments = ["live", "settled"].map(|name| {
                let value = &definitions["definitions"][name];
                let market = serde_json::from_value(value["market"].clone()).unwrap();
                let event = serde_json::from_value(value["event"].clone()).unwrap();
                crate::http::parse::parse_instrument(&market, &event, UnixNanos::from(1)).unwrap()
            });
            let harness = ExecutionHarness::new(
                private.emitter.trader_id(),
                "KALSHI".into(),
                private.emitter.account_id(),
                InstrumentAny::BinaryOption(instruments[0].clone()),
            );
            harness
                .cache()
                .borrow_mut()
                .add_instrument(InstrumentAny::BinaryOption(instruments[1].clone()))
                .unwrap();

            let mut orders = Vec::new();
            let mut fills = Vec::new();
            let mut positions = Vec::new();
            let mut client_ids = Vec::new();
            let fill_time = "2026-10-16T02:02:02Z";
            let fill_ts = timestamp(&Field::Value(fill_time.parse().unwrap())).unwrap();

            let first_instrument = instruments[0].id;
            let second_instrument = instruments[1].id;
            let settled_ticker = second_instrument.symbol.to_string();
            let settled_market = definitions["definitions"]["settled"]["market"].clone();
            let settled_value = Price::from(settled_market["settlement_value_dollars"]
                .as_str().unwrap());
            let settled_ts = timestamp(&Field::Value(
                settled_market["settlement_ts"].as_str().unwrap().parse().unwrap(),
            )).unwrap();

            for (index, instrument) in instruments.into_iter().enumerate() {
                let id = instrument.id;
                let ticker = id.symbol.as_str();
                let order_id = format!("recovery-order-{index}");
                let client_id = ClientOrderId::from(format!("recovery-client-{index}").as_str());
                client_ids.push(client_id);

                let mut source = fixtures["order"]["order"].clone();
                source["order_id"] = order_id.clone().into();
                source["client_order_id"] = client_id.as_str().into();
                source["ticker"] = ticker.into();
                source["book_side"] = "bid".into();
                source["fill_count_fp"] = "0.75".into();
                source["remaining_count_fp"] = "0.50".into();
                source["initial_count_fp"] = "1.25".into();
                source["yes_price_dollars"] = "0.600000".into();
                source["no_price_dollars"] = "0.400000".into();
                source["exchange_index"] = 2.into();
                orders.push(source);

                let mut fill = fixtures["fills"]["fills"][0].clone();
                fill["fill_id"] = format!("recovered-fill-{index}").into();
                fill["trade_id"] = fill["fill_id"].clone();
                fill["order_id"] = order_id.clone().into();
                fill["ticker"] = ticker.into();
                fill["market_ticker"] = ticker.into();
                fill["outcome_side"] = "yes".into();
                fill["count_fp"] = "0.75".into();
                fill["exchange_index"] = 2.into();
                fill["created_time"] = fill_time.into();
                fills.push(fill);

                let mut position = fixtures["positions"]["market_positions"][0].clone();
                position["ticker"] = ticker.into();
                position["exchange_index"] = 2.into();
                position["position_fp"] = "0.75".into();
                positions.push(position);

                let mut builder = OrderTestBuilder::new(OrderType::Limit);
                if (external_notice || unbound) && index == 1 {
                    builder.strategy_id(StrategyId::external());
                }
                let mut order = builder
                    .trader_id(harness.trader_id())
                    .instrument_id(id)
                    .client_order_id(client_id)
                    .side(OrderSide::Buy)
                    .quantity(Quantity::from("1.25"))
                    .price(Price::from("0.700000"))
                    .build();
                let now = UnixNanos::from(1);
                order
                    .apply(OrderEventAny::Submitted(OrderSubmitted::new(
                        order.trader_id(),
                        order.strategy_id(),
                        id,
                        client_id,
                        harness.account_id(),
                        UUID4::new(),
                        now,
                        now,
                    )))
                    .unwrap();
                order
                    .apply(OrderEventAny::Accepted(OrderAccepted::new(
                        order.trader_id(),
                        order.strategy_id(),
                        id,
                        client_id,
                        VenueOrderId::from(order_id.as_str()),
                        harness.account_id(),
                        UUID4::new(),
                        now,
                        now,
                        false,
                    )))
                    .unwrap();
                harness
                    .cache()
                    .borrow_mut()
                    .add_order(order.clone(), None, Some(harness.client_id()), false)
                    .unwrap();
                if !unbound || index == 0 {
                    private.state.lock().unwrap().restore(order);
                }
                private.definitions.write().unwrap().insert(id, instrument);
                private.instruments.insert(id);
            }

            let mut notice = json!({
                "type": "fill",
                "sid": 3,
                "msg": {
                    "trade_id": fills[1]["trade_id"],
                    "fill_id": fills[1]["fill_id"],
                    "order_id": fills[1]["order_id"],
                    "market_ticker": fills[1]["ticker"],
                    "exchange_index": 2,
                    "subaccount": 0,
                    "ts_ms": u64::from(fill_ts) / 1_000_000,
                    "book_side": "bid",
                    "outcome_side": "yes",
                    "count_fp": fills[1]["count_fp"],
                    "yes_price_dollars": fills[1]["yes_price_dollars"],
                    "fee_cost": fills[1]["fee_cost"],
                    "is_taker": true,
                }
            });

            let mut alias_replay_value = notice.clone();
            alias_replay_value["msg"]["fill_id"] = "other-fill".into();
            let alias_replay = serde_json::from_value(alias_replay_value).unwrap();
            if sparse_notice || notice_only || alias_error {
                notice["msg"] = json!({
                    "trade_id": fills[1]["trade_id"],
                    "market_ticker": fills[1]["ticker"],
                    "exchange_index": 2,
                    "subaccount": 0,
                });
            }
            let mut replay = notice.clone();
            replay["msg"]["client_order_id"] = client_ids[1].as_str().into();
            let matching_replay = serde_json::from_value(replay.clone()).unwrap();
            replay["msg"]["client_order_id"] = "wrong-client".into();
            let conflicting_replay = serde_json::from_value(replay).unwrap();
            let ws_fill = serde_json::from_value(notice).unwrap();
            let order_notice = serde_json::from_value(json!({
                "type": "user_order",
                "sid": 1,
                "msg": orders[1],
            }))
            .unwrap();
            let independent_notice = serde_json::from_value(json!({
                "type": "user_order", "sid": 1, "msg": orders[0]
            })).unwrap();
            let reservation = Decimal::new(875, 3);
            {
                let mut state = private.state.lock().unwrap();
                state.start = fill_ts;
                state
                    .ledger
                    .refresh(
                        Decimal::from(100),
                        HashMap::from([(ReservationId::Client(client_ids[1]), reservation)]),
                    )
                    .unwrap();
            }

            let mut canceled_orders = orders.clone();
            canceled_orders[1]["status"] = "canceled".into();
            canceled_orders[1]["remaining_count_fp"] = "0.00".into();
            let mut stale_orders = canceled_orders.clone();
            stale_orders[1]["fill_count_fp"] = "0.00".into();
            // Isolate the stale cancellation from position evidence.
            let mut flat_positions = positions.clone();
            flat_positions[1]["position_fp"] = "0.00".into();
            let mut initial_orders = orders.clone();
            let mut initial_positions = positions.clone();
            let mut initial_fills = fills.clone();

            if behind {
                initial_orders[1]["fill_count_fp"] = "0.00".into();
                initial_orders[1]["remaining_count_fp"] = "1.25".into();
            }

            if independent_retry {
                initial_orders[0]["fill_count_fp"] = "0.50".into();
                initial_orders[0]["remaining_count_fp"] = "0.75".into();
                initial_positions[0]["position_fp"] = "0.50".into();
                fills[0]["count_fp"] = "0.50".into();
                initial_fills[0] = fills[0].clone();
                let mut independent = fills[0].clone();
                independent["fill_id"] = "independent-retry-fill".into();
                independent["trade_id"] = independent["fill_id"].clone();
                independent["count_fp"] = "0.25".into();
                independent["created_time"] = "2026-10-16T02:02:03Z".into();
                fills.insert(1, independent);
            }

            let mut more_orders = orders.clone();
            let mut more_positions = positions.clone();
            let mut more_fills = fills[..2].to_vec();

            if no_opening || counted_close {
                more_orders[0]["fill_count_fp"] = "1.00".into();
                more_orders[0]["remaining_count_fp"] = "0.25".into();
                more_positions[0]["position_fp"] = "1.00".into();
                let mut trade = fills[1].clone();
                trade["fill_id"] = "independent-third-fill".into();
                trade["trade_id"] = trade["fill_id"].clone();
                trade["created_time"] = "2026-10-16T02:02:04Z".into();
                more_fills.push(trade);
            }
            let mut replayed_fills = more_fills.clone();
            replayed_fills.push(fills.last().unwrap().clone());
            let mut settled_position = positions[1].clone();
            settled_position["last_updated_ts"] = settled_market["settlement_ts"].clone();
            let mut settlement_record = fixtures["settlements"]["settlements"][0].clone();
            settlement_record["ticker"] = settled_ticker.clone().into();
            settlement_record["settled_time"] = settled_market["settlement_ts"].clone();
            settlement_record["exchange_index"] = 2.into();
            settlement_record["yes_count_fp"] = "0.75".into();
            settlement_record["no_count_fp"] = "0.00".into();
            if settlement {
                orders[1]["initial_count_fp"] = "0.75".into();
                orders[1]["remaining_count_fp"] = "0.00".into();
                orders[1]["status"] = "executed".into();
            }

            if later_fill {
                initial_orders[1]["fill_count_fp"] = "0.50".into();
                initial_orders[1]["remaining_count_fp"] = "0.75".into();
                initial_orders[1]["last_update_time"] = fill_time.into();
                initial_positions[1]["position_fp"] = "0.50".into();
                initial_positions[1]["last_updated_ts"] = fill_time.into();
                orders[1]["fill_count_fp"] = "1.00".into();
                orders[1]["remaining_count_fp"] = "0.25".into();
                positions[1]["position_fp"] = "1.00".into();
                fills[1]["count_fp"] = "0.50".into();
                let late = &mut initial_fills[1];
                late["fill_id"] = "later-fill".into();
                late["trade_id"] = late["fill_id"].clone();
                late["count_fp"] = "0.50".into();
                late["created_time"] = "2026-10-16T02:02:03Z".into();
                fills.push(late.clone());
            }

            let mut newer_orders = initial_orders.clone();
            let mut newer_positions = initial_positions.clone();

            if later_fill_covered {
                newer_orders[1]["last_update_time"] = "2026-10-16T02:02:03Z".into();
                newer_positions[1]["last_updated_ts"] = "2026-10-16T02:02:03Z".into();
            }

            let recovery_pass = Arc::new(AtomicUsize::new(0));
            let peer_pass = Arc::clone(&recovery_pass);
            let requests = Arc::new(Mutex::new(Vec::new()));
            let ticker_query = format!("ticker={settled_ticker}");
            let peer_ticker_query = ticker_query.clone();
            let server = serve_recovery(listener, Arc::clone(&requests), move |target| {
                let path = target.split('?').next().unwrap();
                let pass = peer_pass.load(Ordering::Acquire);
                let available = match pass {
                    1 if stale_cancel => &stale_orders[..],
                    2.. if stale_cancel => &canceled_orders[..],
                    2.. if no_opening || counted_close => &more_orders[..1],
                    0 if behind => &initial_orders[..],
                    0 if independent_retry => &initial_orders[..1],
                    1 if independent_retry => &orders[..1],
                    _ if unbound => &orders[..1],
                    1 if later_fill_covered => &newer_orders[..],
                    2 if later_fill_covered => &initial_orders[..],
                    0..=1 if later_fill => &initial_orders[..],
                    _ if pass >= 2 || missing_fills => &orders[..],
                    _ => &orders[..1],
                };
                let body = match path {
                    "/account/limits" => fixtures["limits"].clone(),
                    "/account/endpoint_costs" => fixtures["costs"].clone(),
                    "/historical/cutoff" => fixtures["cutoff"].clone(),
                    "/portfolio/balance" => fixtures["balance"].clone(),
                    "/portfolio/orders" | "/historical/orders" => {
                        if scenario == GapScenario::RetainedHistory
                            && pass >= 2 && path == "/historical/orders"
                            && target.contains(&peer_ticker_query)
                        {
                            return (200, json!({"orders": [&orders[1]], "cursor": ""}));
                        }
                        let orders: Vec<_> = available
                            .iter()
                            .filter(|order| {
                                !target.contains("ticker=")
                                    || target.contains(&format!(
                                        "ticker={}",
                                        order["ticker"].as_str().unwrap()
                                    ))
                            })
                            .collect();
                        json!({"orders": orders, "cursor": ""})
                    }
                    "/portfolio/fills" | "/historical/fills" => {
                        let available = match pass {
                            3.. if notice_only || alias_error => &replayed_fills[..],
                            2.. if no_opening || counted_close => &more_fills[..],
                            0 if independent_retry => &initial_fills[..],
                            3.. if newer_notice => &fills[..],
                            _ if unbound => &fills[..2],
                            _ if pass >= 1 && external_notice => &fills[..2],
                            0..=1 if later_fill => &initial_fills[..],
                            0 if missing_fills => &fills[..1],
                            1 => &fills[..1],
                            2 if later_fill => &fills[..2],
                            _ => &fills[..],
                        };
                        let fills: Vec<_> = available
                            .iter()
                            .filter(|fill| {
                                !target.contains("order_id=")
                                    || target.contains(&format!(
                                        "order_id={}",
                                        fill["order_id"].as_str().unwrap()
                                    ))
                            })
                            .collect();
                        json!({"fills": fills, "cursor": ""})
                    }
                    "/portfolio/positions" if !target.contains("settlement_status=settled") => {
                        let positions = match pass {
                            0..=1 if stale_cancel => &flat_positions[..],
                            0 if settled_lookup || no_opening => &initial_positions[..1],
                            2.. if scenario == GapScenario::CountedCloseWithStalePosition => &more_positions[..],
                            3 if stale_position => &positions[..],
                            2.. if no_opening || counted_close => &more_positions[..1],
                            0 if independent_retry => &initial_positions[..],
                            _ if settlement => &positions[..1],
                            1 if later_fill_covered => &newer_positions[..],
                            0..=1 if later_fill => &initial_positions[..],
                            _ => &positions[..],
                        };
                        json!({"market_positions": positions, "event_positions": [], "cursor": ""})
                    }
                    "/portfolio/positions" | "/historical/positions" => {
                        if settlement && !requested_close && pass >= 1
                            && !(counted_close && pass >= 2)
                            && !(no_opening && (2..=seal_pass).contains(&pass))
                            && !(stale_position && (3..=seal_pass).contains(&pass))
                            && path == "/portfolio/positions"
                            && target.contains(&peer_ticker_query)
                        {
                            return (200, json!({"market_positions": [&settled_position], "event_positions": [], "cursor": ""}));
                        }
                        fixtures["empty_positions"].clone()
                    }
                    "/portfolio/settlements" if settlement => {
                        let records = if missing_counts && pass < seal_pass || counted_close && pass >= 2 {
                            Vec::new()
                        } else {
                            vec![&settlement_record]
                        };
                        json!({"settlements": records, "cursor": ""})
                    }
                    _ if settlement && path == format!("/markets/{settled_ticker}") => {
                        json!({"market": settled_market})
                    }
                    _ if path.starts_with("/portfolio/orders/") => {
                        let id = path.rsplit('/').next().unwrap();

                        if unbound && (pass >= 2 || pass == 1 && (notice_only || alias_error)) && scenario != GapScenario::RetainedHistory
                            && id == "recovery-order-1"
                        {
                            return (200, json!({"order": &orders[1]}));
                        }
                        return available
                            .iter()
                            .find(|order| order["order_id"] == id)
                            .map_or((404, json!({})), |order| (200, json!({"order": order})));
                    }
                    _ => panic!("unexpected target {target}"),
                };
                (200, body)
            });

            let http = tokio::spawn(server); // tokio-import-ok

            ws_client.connect().await.unwrap();
            let (output, mut events) = tokio::sync::mpsc::unbounded_channel();
            private.emitter.set_sender(output);
            let (_pending, mut receiver) = tokio::sync::mpsc::unbounded_channel();
            if bootstrap {
                private.invalidate();
                let (sender, requests) = tokio::sync::mpsc::unbounded_channel();
                let (started, mut startup) = tokio::sync::oneshot::channel();
                let cancel = CancellationToken::new();
                let receive = private.receive(receiver, requests, &cancel, started);
                tokio::pin!(receive);

                for pass in 0..=2 {
                    recovery_pass.store(pass, Ordering::Release);
                    sender.send(PrivateStreamCommand::Refresh).unwrap();
                    let mut pending = Vec::new();
                    loop {
                        let event = tokio::select! {
                            biased;
                            event = events.recv() => event.unwrap(),
                            () = &mut receive => panic!("bootstrap stopped on pass {pass}"),
                        };
                        if matches!(event, ExecutionEvent::Account(_)) {
                            AsyncRunner::handle_exec_event(event);
                            break;
                        }
                        pending.push(event);
                    }
                    let mut recovered = 0;
                    for event in pending {
                        if matches!(&event, ExecutionEvent::Report(ExecutionReport::Fill(fill))
                            if fill.trade_id == TradeId::from("recovered-fill-1"))
                        {
                            recovered += 1;
                        }
                        AsyncRunner::handle_exec_event(event);
                    }
                    assert_eq!(recovered, usize::from(pass == 2));
                    assert_eq!(private.ready.load(Ordering::Acquire), pass == 2);
                    if pass < 2 {
                        assert!(matches!(startup.try_recv(), Err(tokio::sync::oneshot::error::TryRecvError::Empty)));
                        assert!(private.state.lock().unwrap().provisional_openings.contains(&second_instrument));
                    } else {
                        startup.try_recv().unwrap().unwrap();
                        assert_eq!(
                            harness.cache().borrow().order(&client_ids[1]).unwrap().filled_qty(),
                            Quantity::from("0.75"),
                        );
                    }
                }
                cancel.cancel();
                receive.await;
                ws_client.stop().await.unwrap();
                http.abort();
                sockets.abort();
                return;
            }
            let mut gap_ages = GapAges::default();
            let mut fill_count = 0;
            let mut flat_reports = 0;
            let (data_sender, _data_events) = tokio::sync::mpsc::unbounded_channel();
            let data_sender = EventSender::new(data_sender);
            let barrier = Arc::clone(&private.state.lock().unwrap().barrier);
            let _registration = requested_close.then(|| {
                super::super::settlement::Registration::new(data_sender.clone(), &barrier)
            });

            let covering_pass = if notice_only || alias_error { 1 } else if later_fill_covered { 3 } else { 2 };
            let last_pass = if settlement { seal_pass } else { covering_pass } + 1;
            let generation = ws_client.connection_epoch().unwrap().0 - 1;

            for pass in 0..=last_pass {
                recovery_pass.store(pass, Ordering::Release);

                if unbound {
                    requests.lock().unwrap().clear();
                }

                if pass == 1 && requested_close {
                    barrier.lock().unwrap().track(second_instrument);
                    let close = InstrumentClose::new(
                        second_instrument, settled_value, InstrumentCloseType::ContractExpired,
                        settled_ts, settled_ts,
                    );
                    assert!(!super::super::settlement::publish_close(&data_sender, close).unwrap());
                }

                if pass == 1 && external_notice {
                    let mut state = private.state.lock().unwrap();
                    state.notice(&order_notice, false).unwrap();
                    state.notice(&independent_notice, false).unwrap();
                    assert!(state.has_market_notice_after(first_instrument, 0));
                    assert_eq!(state.external_order_notices().len(), 1);
                    assert_eq!(gap_ages.pending().count(), 1);
                    requests.lock().unwrap().clear();
                }

                if fill_notice && pass == 0 || newer_notice && pass == covering_pass || notice_only && pass == 1 || alias_error && pass == 1 {
                    assert!(private.notice(&ws_fill, generation, None).unwrap());
                }

                if pass == 2 {
                    if scenario == GapScenario::WebSocketFirst {
                        private.notice(&ws_fill, generation, None).unwrap();
                        assert!(
                            !events.is_empty(),
                            "the WS fill should reach the engine before REST recovery"
                        );
                    }
                    requests.lock().unwrap().clear();
                }
                if alias_error && pass == seal_pass {
                    let ingestion = private.notice(&alias_replay, generation, None);
                    assert!(
                        ingestion.is_err(),
                        "a conflicting fill_id alias must error at ingestion"
                    );
                }
                if notice_only && pass == seal_pass {
                    assert!(private.notice(&matching_replay, generation, None).unwrap());
                    assert!(private.notice(&conflicting_replay, generation, None).unwrap());
                }
                let advance = || {};
                let on_advance =
                    (!later_fill || pass > 0).then_some(&advance as &(dyn Fn() + Sync));
                let outcome = private
                    .recover(&mut receiver, on_advance, &mut gap_ages)
                    .await
                    .unwrap_or_else(|e| panic!("recovery pass {pass} failed: {e:#}"));

                if notice_only && pass == seal_pass {
                    let state = private.state.lock().unwrap();
                    let held = state.has_market_notice_after(second_instrument, 0);
                    let sealed = state.barrier.lock().unwrap().sealed(second_instrument);
                    let ready = private.ready.load(Ordering::Acquire);
                    let complete = matches!(outcome, RecoveryOutcome::Complete);
                    assert!(held && !sealed && !ready && !complete,
                        "pass={pass} held={held} sealed={sealed} ready={ready} complete={complete}");
                }
                if alias_error && pass == seal_pass {
                    let state = private.state.lock().unwrap();
                    let held = state.has_market_notice_after(second_instrument, 0);
                    let sealed = state.barrier.lock().unwrap().sealed(second_instrument);
                    let ready = private.ready.load(Ordering::Acquire);
                    let complete = matches!(outcome, RecoveryOutcome::Complete);
                    assert!(held && !sealed && !ready && !complete,
                        "pass={pass} held={held} sealed={sealed} ready={ready} complete={complete}");
                }


                if pass == 1 && external_notice {
                    let state = private.state.lock().unwrap();
                    assert!(!state.has_market_notice_after(first_instrument, 0));
                    assert!(state.has_market_notice_after(second_instrument, 0));
                }

                if fill_notice {
                    assert_eq!(
                        private.state.lock().unwrap().has_market_notice_after(second_instrument, 0),
                        pass < covering_pass || newer_notice && pass == covering_pass
                    );
                }

                if unbound && pass == 1 {
                    let requests = requests.lock().unwrap();
                    if settlement {
                        assert!(requests.iter().any(|target| {
                            target.starts_with("/portfolio/settlements?")
                                && target.contains(&ticker_query)
                        }));
                    }

                    if settled_lookup || no_opening {
                        assert!(requests.iter().any(|target| {
                            target.contains("settlement_status=settled")
                                && target.contains(&ticker_query)
                        }));
                    }
                    assert!(requests.iter().any(|target| {
                        target.split('?').next() == Some("/portfolio/orders/recovery-order-1")
                    }));
                    assert!(notice_only || alias_error || requests.iter().any(|target| {
                        target.starts_with("/historical/orders?")
                            && target.contains(&ticker_query)
                    }));
                }

                if pass == 1 && external_notice {
                    let requests = requests.lock().unwrap();
                    assert_eq!(requests.iter().filter(|target| {
                        target.split('?').next() == Some("/portfolio/orders/recovery-order-1")
                    }).count(), 2);
                    assert!(requests.iter().any(|target| {
                        target.starts_with("/historical/orders?")
                            && target.contains(&ticker_query)
                    }));
                }

                if pass < covering_pass {
                    let RecoveryOutcome::Incomplete(reason) = outcome else {
                        panic!("pass {pass} did not report incomplete evidence");
                    };
                    let expected = if behind {
                        GapReason::OrderBehind.description()
                    } else if missing_fills {
                        "missing fill evidence for recovery-order-1"
                    } else {
                        "missing order report for recovery-order-1"
                    };
                    assert!(reason.to_string().contains(expected), "{reason}");

                    if !independent_retry {
                        assert_eq!(
                            private
                                .state
                                .lock()
                                .unwrap()
                                .ledger
                                .reservation(client_ids[1]),
                            Some(reservation)
                        );
                    }
                    assert!(!private.ready.load(Ordering::Acquire));
                    assert!(private.state.lock().unwrap().start <= fill_ts);
                } else if notice_only || alias_error {
                    let RecoveryOutcome::Incomplete(reason) = outcome else {
                        panic!("uncovered notice did not defer the close on pass {pass}");
                    };
                    assert!(reason.to_string().contains("does not yet cover received fill identities"));
                    assert_eq!(gap_ages.pending().count(), 0, "only the notice can defer the close");
                    let state = private.state.lock().unwrap();
                    assert!(!state.provisional_openings.contains(&second_instrument));
                    assert!(!private.ready.load(Ordering::Acquire));
                } else if newer_notice && pass == covering_pass {
                    let RecoveryOutcome::Incomplete(reason) = outcome else {
                        panic!("an earlier REST observation covered a newer fill notice");
                    };
                    assert!(reason.to_string().contains("does not yet cover received fill identities"));
                    assert_eq!(gap_ages.pending().count(), 0);
                    assert!(!private.ready.load(Ordering::Acquire));
                } else if missing_counts && pass < seal_pass {
                    let RecoveryOutcome::Incomplete(reason) = outcome else {
                        panic!("readiness advanced before the settlement counts arrived");
                    };
                    assert!(reason.to_string().contains("missing settlement contract counts"));
                    assert_eq!(gap_ages.pending().count() == 0, !no_opening);
                    assert!(!private.ready.load(Ordering::Acquire));
                } else {
                    assert!(matches!(outcome, RecoveryOutcome::Complete));
                    assert!(private.ready.load(Ordering::Acquire));
                }

                if settlement {
                    let state = private.state.lock().unwrap();
                    assert_eq!(
                        state.barrier.lock().unwrap().sealed(second_instrument),
                        pass >= seal_pass && !alias_error && !notice_only
                    );

                    if counted_close && (1..seal_pass).contains(&pass) {
                        assert!(state.barrier.lock().unwrap().recovery_closes().deferred.contains(&(
                            second_instrument,
                            settled_value.as_decimal(),
                            settled_ts,
                            DeferredClose::Counts(Some(Decimal::new(75, 2))),
                        )));
                    }

                    if (1..=seal_pass).contains(&pass) {
                        let queried_counts = requests.lock().unwrap().iter().any(|target| {
                            target.starts_with("/portfolio/settlements?")
                                && target.contains(&ticker_query)
                        });
                        assert_eq!(queried_counts, !counted_close || pass == 1);
                    }
                }

                if pass == 2 {
                    let requests = requests.lock().unwrap();
                    let cutoff = u64::from(fill_ts) / 1_000_000_000;
                    assert!(requests.iter().any(|target| target.contains("/fills?")
                        && target.split(['?', '&']).any(|param| {
                            param
                                .strip_prefix("min_ts=")
                                .and_then(|value| value.parse::<u64>().ok())
                                .is_some_and(|start| start <= cutoff)
                        })));
                }

                let (accounts, order_events): (Vec<_>, Vec<_>) =
                    std::iter::from_fn(|| events.try_recv().ok())
                        .partition(|event| matches!(event, ExecutionEvent::Account(_)));
                let mut updated = false;
                let mut fill_ids = Vec::new();
                let mut terminal = false;

                for event in accounts.into_iter().chain(order_events) {
                    if let ExecutionEvent::Order(OrderEventAny::Updated(update)) = &event {
                        updated |= update.client_order_id == client_ids[0];
                    }

                    if let ExecutionEvent::Order(OrderEventAny::Filled(fill)) = &event {
                        fill_ids.push(fill.trade_id);
                        assert_eq!(fill.commission.unwrap().as_decimal(), Decimal::new(1, 6));
                    }

                    if let ExecutionEvent::Report(ExecutionReport::Fill(fill)) = &event {
                        assert!(external_notice || unbound);
                        fill_ids.push(fill.trade_id);
                        assert_eq!(fill.commission.as_decimal(), Decimal::new(1, 6));
                    }

                    if let ExecutionEvent::Order(OrderEventAny::Canceled(cancel)) = &event {
                        assert_eq!(cancel.client_order_id, client_ids[1]);
                        assert!(fill_ids.contains(&TradeId::from("recovered-fill-1")));
                        terminal = true;
                    }

                    if let ExecutionEvent::Report(ExecutionReport::Position(position)) = &event
                        && position.instrument_id == second_instrument
                    {
                        assert!(!missing_fills || pass >= covering_pass || later_fill_covered && pass == 1);
                        if settlement && position.signed_decimal_qty.is_zero() {
                            assert_eq!(pass, seal_pass);
                            flat_reports += 1;
                        }
                    }

                    AsyncRunner::handle_exec_event(event);
                }

                assert_eq!(terminal, stale_cancel && pass == 2);

                if terminal {
                    assert_eq!(
                        private
                            .state
                            .lock()
                            .unwrap()
                            .ledger
                            .reservation(client_ids[1]),
                        None
                    );
                }

                if pass == 0 {
                    assert!(updated);
                }
                let expected = match pass {
                    0 => vec![TradeId::from("recovered-fill-0")],
                    1 if notice_only || alias_error => vec![
                        TradeId::from("recovered-fill-1"),
                        TradeId::from("independent-retry-fill"),
                    ],
                    1 if independent_retry => vec![TradeId::from("independent-retry-fill")],
                    1 if later_fill_covered => vec![TradeId::from("later-fill")],
                    2 if later_fill_covered => Vec::new(),
                    3 if later_fill_covered => vec![TradeId::from("recovered-fill-1")],
                    2 if no_opening => vec![TradeId::from("independent-third-fill")],
                    2 if notice_only || alias_error => vec![TradeId::from("independent-third-fill")],
                    2 if counted_close => vec![
                        TradeId::from("recovered-fill-1"),
                        TradeId::from("independent-third-fill"),
                    ],
                    3 if no_opening => vec![TradeId::from("recovered-fill-1")],
                    2 if later_fill => vec![
                        TradeId::from("recovered-fill-1"),
                        TradeId::from("later-fill"),
                    ],
                    2 => vec![TradeId::from("recovered-fill-1")],
                    _ => Vec::new(),
                };
                assert_eq!(fill_ids, expected);
                fill_count += fill_ids.len();
                let cache = harness.cache().borrow();
                let first = cache.order(&client_ids[0]).unwrap();
                assert_eq!(
                    first.filled_qty(),
                    Quantity::from(if independent_retry && pass == 0 {
                        "0.50"
                    } else if (no_opening || counted_close) && pass >= 2 {
                        "1.00"
                    } else {
                        "0.75"
                    })
                );
                assert_eq!(first.price(), Some(Price::from("0.600000")));
                let second = cache.order(&client_ids[1]).unwrap();

                if stale_cancel {
                    let status = if pass < 2 {
                        OrderStatus::Accepted
                    } else {
                        OrderStatus::Canceled
                    };
                    assert_eq!(second.status(), status);
                }

                assert_eq!(
                    second.filled_qty(),
                    Quantity::from(if later_fill_covered && (1..covering_pass).contains(&pass) {
                        "0.50"
                    } else if pass < 2 && !((notice_only || alias_error) && pass == 1) || no_opening && pass == 2 {
                        "0.00"
                    } else if later_fill {
                        "1.00"
                    } else {
                        "0.75"
                    })
                );
            }
            assert_eq!(
                fill_count,
                if no_opening || counted_close { 4 } else if independent_retry || later_fill { 3 } else { 2 }
            );
            assert_eq!(flat_reports, usize::from(settlement && !alias_error && !notice_only));

            ws_client.stop().await.unwrap();
            http.abort();
            sockets.abort();
        })
        .await
        .unwrap();
    }

    #[cfg(not(all(feature = "simulation", madsim)))]
    #[rstest]
    #[case::empty_counts(true, true, false)]
    #[case::late_orphan_404(false, true, false)]
    #[case::malformed_counts(true, false, false)]
    #[case::unrecognized_late_404(false, false, false)]
    #[case::stalled_counts(true, true, true)]
    #[tokio::test]
    async fn completed_retained_market_lookups_advance_deadline(
        #[case] counts: bool,
        #[case] recognized: bool,
        #[case] stall: bool,
    ) {
        use std::sync::atomic::AtomicUsize;

        use serde_json::{Value, json};

        tokio::time::timeout(Duration::from_secs(10), async {
            let mut fixtures: Value =
                serde_json::from_str(include_str!("../../test_data/rest_responses.json")).unwrap();
            fixtures["balance"]["balance_dollars"] = "123.4500".into();
            let definitions: Value =
                serde_json::from_str(include_str!("../../test_data/instruments.json")).unwrap();
            let closed = &definitions["definitions"]["settled"];
            let instrument = crate::http::parse::parse_instrument(
                &serde_json::from_value(closed["market"].clone()).unwrap(),
                &serde_json::from_value(closed["event"].clone()).unwrap(),
                UnixNanos::from(1),
            )
            .unwrap();
            let id = instrument.id;
            let mut raw: crate::http::models::Fill =
                serde_json::from_value(fixtures["fills"]["fills"][0].clone()).unwrap();
            raw.ticker = id.symbol.to_string();
            raw.market_ticker.clone_from(&raw.ticker);
            raw.order_id = "deadline-orphan".into();
            raw.outcome_side = crate::http::models::OutcomeSide::Yes;
            let settled_at = timestamp(&Field::Value(
                closed["market"]["settlement_ts"]
                    .as_str()
                    .unwrap()
                    .parse()
                    .unwrap(),
            ))
            .unwrap();

            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let transport = KalshiDataClientConfig {
                api_key_id: Some("recovery-test".into()),
                private_key: Some(keys::rsa_pkcs8().into()),
                base_url_http: Some(format!("http://{}", listener.local_addr().unwrap()).into()),
                ..Default::default()
            };
            let mut private = stream(&transport);
            private.config.exchange_index = 3;
            private.http = KalshiHttpClient::new_authenticated(&transport).unwrap();
            private.invalidate();
            let query = private.config.account_query();
            let mut gaps = GapAges::default();

            let fill = reports::recovery_fill_evidence(
                &raw,
                &instrument,
                private.emitter.account_id(),
                settled_at,
            )
            .unwrap();
            let venue = fill.venue_order_id;
            if !counts && recognized {
                gaps.remember(vec![FillGap {
                    venue_order_id: venue,
                    instrument_id: id,
                    reported: None,
                    reason: GapReason::MissingOrder,
                    retry_from: fill.ts_event,
                    required: Coverage {
                        through: fill.ts_event,
                        filled: fill.last_qty.as_decimal(),
                    },
                    quantity: fill.last_qty.as_decimal(),
                    missing_qty: Decimal::ZERO,
                    fills: vec![fill],
                }])
                .unwrap();
            }

            let barrier = Arc::clone(&private.state.lock().unwrap().barrier);
            if counts {
                barrier
                    .lock()
                    .unwrap()
                    .defer_close(id, Decimal::ONE, settled_at, DeferredClose::Counts(None))
                    .unwrap();
            } else {
                let mut order = fixtures["order"]["order"].clone();
                order["order_id"] = venue.as_str().into();
                order["ticker"] = id.symbol.as_str().into();
                let notice = serde_json::from_value(json!({
                    "type": "user_order", "sid": 1, "msg": order,
                }))
                .unwrap();
                let mut state = private.state.lock().unwrap();
                state
                    .ledger
                    .refresh(
                        Decimal::from(100),
                        HashMap::from([(ReservationId::Venue(venue), Decimal::ONE)]),
                    )
                    .unwrap();
                state.notice(&notice, false).unwrap();
                assert_eq!(state.external_order_notices(), vec![venue]);
            }

            let snapshot = KalshiExecutionSnapshot {
                orders: Vec::new(),
                fills: Vec::new(),
                positions: Vec::new(),
                positions_settled: Vec::new(),
                cutoff: serde_json::from_value(fixtures["cutoff"].clone()).unwrap(),
                lookback_start: None,
                ts_init: settled_at,
            };
            let ticks = Arc::new(AtomicUsize::new(0));
            let request_ticks = Arc::new(Mutex::new(Vec::new()));
            let requests = Arc::new(Mutex::new(Vec::new()));
            let reached = Arc::new(tokio::sync::Notify::new());
            let peer_ticks = Arc::clone(&ticks);
            let peer_request_ticks = Arc::clone(&request_ticks);
            let peer_reached = Arc::clone(&reached);
            let server = serve_recovery_with(listener, Arc::clone(&requests), move |target| {
                let path = target.split('?').next().unwrap();
                peer_request_ticks
                    .lock()
                    .unwrap()
                    .push((path.to_owned(), peer_ticks.load(Ordering::SeqCst)));
                let hold = stall && path == "/portfolio/settlements";
                let (status, body) = match path {
                    "/account/limits" => (200, fixtures["limits"].clone()),
                    "/account/endpoint_costs" => (200, fixtures["costs"].clone()),
                    "/historical/cutoff" => (200, fixtures["cutoff"].clone()),
                    "/portfolio/orders" | "/historical/orders" => {
                        (200, fixtures["empty_orders"].clone())
                    }
                    "/portfolio/fills" | "/historical/fills" => {
                        (200, fixtures["empty_fills"].clone())
                    }
                    "/portfolio/positions" | "/historical/positions" => {
                        (200, fixtures["empty_positions"].clone())
                    }
                    "/portfolio/balance" => (200, fixtures["balance"].clone()),
                    "/portfolio/orders/deadline-orphan" => (404, json!({})),
                    "/portfolio/settlements" => {
                        assert!(target.contains(&format!("ticker={}", id.symbol)));
                        peer_reached.notify_one();
                        if recognized {
                            (200, json!({"settlements": [], "cursor": ""}))
                        } else {
                            (
                                200,
                                json!({"settlements": [], "cursor": "invalid-empty-page"}),
                            )
                        }
                    }
                    _ => panic!("unexpected request {target}"),
                };
                async move {
                    if hold {
                        std::future::pending::<()>().await;
                    }
                    (status, body)
                }
            });
            let server = tokio::spawn(server); // tokio-import-ok
            let advance = || {
                ticks.fetch_add(1, Ordering::SeqCst);
            };
            let (_sender, mut receiver) = tokio::sync::mpsc::unbounded_channel();
            let mut notices = RecoveryNotices::default();
            let passes = if recognized && !stall { 2 } else { 1 };
            for _ in 0..passes {
                request_ticks.lock().unwrap().clear();
                if counts {
                    let closes = barrier.lock().unwrap().recovery_closes();
                    let work = private.receive_during(
                        &mut receiver,
                        &mut notices,
                        private.prepare_settlements(&snapshot, &gaps, &closes, Some(&advance)),
                    );
                    if stall {
                        tokio::select! {
                            _ = reached.notified() => {},
                            _ = work => panic!("stalled count read completed"),
                        }
                    } else {
                        let result = work.await;
                        if recognized {
                            let prepared = result.unwrap();
                            assert!(prepared.missing_counts.contains(&id));
                            assert_eq!(prepared.settlements[0].net, None);
                        } else {
                            assert!(result.is_err());
                        }
                    }
                    let seen = request_ticks.lock().unwrap();
                    let before = seen
                        .iter()
                        .find(|(path, _)| path == "/portfolio/settlements")
                        .unwrap()
                        .1;
                    assert_eq!(
                        ticks.load(Ordering::SeqCst) - before,
                        usize::from(recognized && !stall)
                    );
                    assert!(!barrier.lock().unwrap().sealed(id));
                } else {
                    let result = private
                        .collect(&mut receiver, &query, &mut notices, Some(&advance), &gaps)
                        .await;
                    let seen = request_ticks.lock().unwrap();
                    let lookup = "/portfolio/orders/deadline-orphan";
                    let lookups: Vec<_> = seen.iter().filter(|(path, _)| path == lookup).collect();
                    if recognized {
                        let recovered = result.unwrap();
                        assert!(
                            recovered.snapshot.orders.is_empty()
                                && recovered.snapshot.fills.is_empty()
                        );
                        assert_eq!(
                            lookups.len(),
                            2,
                            "snapshot direct miss then late orphan miss"
                        );
                        let before = lookups[1].1;
                        let next = seen
                            .iter()
                            .find(|(path, _)| path == "/portfolio/balance")
                            .unwrap()
                            .1;
                        assert_eq!(next - before, 1, "the late 404 itself must advance");
                        assert_eq!(gaps.pending().next().unwrap().venue_order_id, venue);
                    } else {
                        assert!(result.is_err());
                        assert_eq!(lookups.len(), 1);
                        assert_eq!(ticks.load(Ordering::SeqCst), lookups[0].1);
                    }
                }
                assert!(!private.ready.load(Ordering::Acquire));
            }
            server.abort();
        })
        .await
        .unwrap();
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
                state.ledger.refresh(Decimal::new(10001, 4), HashMap::new()).unwrap();
                state.barrier.lock().unwrap().prepare(id, Decimal::ZERO, settled_at, Decimal::ONE).unwrap();
            }

            let (output, mut events) = tokio::sync::mpsc::unbounded_channel();
            private.emitter.set_sender(output);
            let (_pending, mut receiver) = tokio::sync::mpsc::unbounded_channel();
            let mut gap_ages = GapAges::default();
            let mut recovery = Box::pin(private.recover(&mut receiver, None, &mut gap_ages));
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
                "private connection changed during recovery".to_owned()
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
    #[case::covered_notice(true, false, false, false)]
    #[case::uncovered_notice(false, false, false, false)]
    #[case::report_admitted_during_pass(true, true, false, false)]
    #[case::notice_during_settlement_read(false, false, true, false)]
    #[case::unrelated_pending_notice(true, false, false, true)]
    #[tokio::test]
    async fn settlement_waits_for_rest_to_cover_notices_and_reports(
        #[case] covered: bool,
        #[case] admitted: bool,
        #[case] during_settlement: bool,
        #[case] unrelated_notice: bool,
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
            let unrelated_id = InstrumentId::from("OTHER-MARKET.KALSHI");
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
            let preparation_notice = Mutex::new(during_settlement.then(|| notice.clone()));
            let (pending, mut receiver) = tokio::sync::mpsc::unbounded_channel();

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
                    _ if path.starts_with("/markets/") => {
                        if let Some(notice) = preparation_notice.lock().unwrap().take() {
                            pending.send(KalshiWsEvent::Message {
                                generation: 0,
                                message: serde_json::from_value(notice).unwrap(),
                            }).unwrap();
                        }
                        &market_reply
                    }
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

            {
                let mut state = private.state.lock().unwrap();
                state.positions.insert(id, Decimal::ZERO);

                if during_settlement {
                    // The prior flat notice makes the settlement market a collection target
                    notice["msg"]["position_fp"] = "0.00".into();
                }
                state.notice(&serde_json::from_value(notice).unwrap(), false).unwrap();
                if unrelated_notice {
                    let message = serde_json::json!({
                        "type": "user_order",
                        "sid": 1,
                        "msg": {
                            "order_id": "uncovered-order",
                            "ticker": unrelated_id.symbol.as_str(),
                            "fill_count_fp": "0.50",
                        }
                    });
                    state.notice(&serde_json::from_value(message).unwrap(), false).unwrap();
                }
                // Reports admitted before the pass begins its REST reads fall inside its window
                state.reports_admitted = true;
            }

            let (output, _events) = tokio::sync::mpsc::unbounded_channel();
            private.emitter.set_sender(output);
            let mut gap_ages = GapAges::default();
            let outcome = private.recover(&mut receiver, None, &mut gap_ages).await;
            let settles = covered && !admitted;

            {
                let state = private.state.lock().unwrap();
                assert_eq!(
                    outcome.as_ref().err().map(ToString::to_string),
                    admitted.then(|| "execution reports were admitted during recovery".to_owned())
                );
                assert_eq!(
                    matches!(outcome, Ok(RecoveryOutcome::Complete)),
                    settles && !unrelated_notice
                );
                assert_eq!(state.barrier.lock().unwrap().sealed(id), settles);
                assert_eq!(state.notices_positions.contains_key(&id), !settles);
                if unrelated_notice {
                    assert!(state.has_market_notice_after(unrelated_id, 0));
                    assert!(!private.ready.load(Ordering::Acquire));
                }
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
                .observe(&cache, stream.emitter.account_id());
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
                batches.push(
                    stream
                        .prepare_settlements(
                            &snapshot,
                            &GapAges::default(),
                            &RecoveryCloses::default(),
                            None,
                        )
                        .await
                        .unwrap(),
                );
            }

            server.abort();
            assert_eq!(reads.load(Ordering::SeqCst), 0);
            assert!(
                batches
                    .iter()
                    .all(|batch| batch.settlements.is_empty() && batch.requires_flat.is_empty())
            );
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
        let private = stream(&KalshiDataClientConfig::default());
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
        let fill_notice = serde_json::from_value(fill_notice).unwrap();
        assert!(private.notice(&fill_notice, 0, None).unwrap());

        let mut position_notice = serde_json::from_str::<serde_json::Value>(include_str!(
            "../../test_data/websocket_messages.json"
        ))
        .unwrap()["position_small"]
            .clone();
        position_notice["msg"]["market_ticker"] = serde_json::json!(id.symbol.as_str());
        let position_notice = serde_json::from_value(position_notice).unwrap();
        assert!(private.notice(&position_notice, 0, None).unwrap());

        private.scope_position_notices(None).await.unwrap();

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
        let notice = serde_json::from_value(notice).unwrap();

        assert!(stream.notice(&notice, 0, None).unwrap());
        assert_eq!(
            stream.state.lock().unwrap().start,
            start,
            "unscoped position notice must not rewind history"
        );
        stream.scope_position_notices(None).await.unwrap();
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
            let snapshot = collect_recovery_snapshot(
                &stream.http,
                &stream.config.account_query(),
                recovery_start,
                &[],
                &[],
                &GapAges::default(),
                &RecoveryCloses::default(),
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
        assert!(!stream.ready.load(Ordering::Acquire));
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

    // NEW SPEC TESTS — direct OrderUpdated delivery from WS UserOrders (#276).
    // A reportable UserOrder reaches `PrivateStream::notice` today but only the
    // Fill branch emits directly; the order terms are recorded for a later full
    // REST reconciliation pass. These tests pin the required behavior: the WS
    // frame emits an OrderUpdated immediately (reconciliation=false) with the
    // venue timestamp, only strictly newer venue versions emit, a foreign
    // subaccount emits nothing, and a repeated frame emits once. The tests assume
    // UserOrder emission is governed by subaccount/shard relevance plus venue
    // timestamp ordering (rule 2), not by the connection-epoch gate used for
    // fills — the venue timestamp rule is the staleness protection for orders.

    fn direct_update_stream() -> (
        PrivateStream,
        tokio::sync::mpsc::UnboundedReceiver<nautilus_common::messages::ExecutionEvent>,
        BinaryOption,
        serde_json::Value,
    ) {
        let mut private = stream(&KalshiDataClientConfig::default());
        private.config.exchange_index = 3;

        let definitions: serde_json::Value =
            serde_json::from_str(include_str!("../../test_data/instruments.json")).unwrap();
        let market =
            serde_json::from_value(definitions["definitions"]["live"]["market"].clone()).unwrap();
        let event =
            serde_json::from_value(definitions["definitions"]["live"]["event"].clone()).unwrap();
        let instrument =
            crate::http::parse::parse_instrument(&market, &event, UnixNanos::from(1)).unwrap();

        let rest: serde_json::Value =
            serde_json::from_str(include_str!("../../test_data/rest_responses.json")).unwrap();
        let mut venue: crate::http::models::Order =
            serde_json::from_value(rest["order"]["order"].clone()).unwrap();
        venue.ticker = instrument.id.symbol.to_string();
        venue.book_side = crate::http::models::BookSide::Bid;
        venue.outcome_side = crate::http::models::OutcomeSide::Yes;
        venue.yes_price_dollars = crate::http::models::FixedPoint(Decimal::new(6001, 4));
        venue.no_price_dollars = crate::http::models::FixedPoint(Decimal::new(3999, 4));
        venue.fill_count_fp = crate::http::models::FixedPoint(Decimal::new(75, 2));
        venue.remaining_count_fp = crate::http::models::FixedPoint(Decimal::new(125, 2));
        venue.initial_count_fp = crate::http::models::FixedPoint(Decimal::from(2));
        venue.expiration_time = crate::http::models::Field::Null;
        venue.created_time =
            crate::http::models::Field::Value(jiff::Timestamp::from_nanosecond(2).unwrap());
        venue.last_update_time =
            crate::http::models::Field::Value(jiff::Timestamp::from_nanosecond(4).unwrap());

        let mut order = nautilus_model::orders::builder::OrderTestBuilder::new(
            nautilus_model::enums::OrderType::Limit,
        )
        .instrument_id(instrument.id)
        .client_order_id(nautilus_model::identifiers::ClientOrderId::from(
            venue.client_order_id.as_str(),
        ))
        .side(nautilus_model::enums::OrderSide::Buy)
        .quantity(nautilus_model::types::Quantity::from("2.00"))
        .price(nautilus_model::types::Price::from("0.600000"))
        .time_in_force(nautilus_model::enums::TimeInForce::Gtc)
        .build();
        order
            .apply(nautilus_model::events::OrderEventAny::Submitted(
                nautilus_model::events::OrderSubmitted::new(
                    order.trader_id(),
                    order.strategy_id(),
                    instrument.id,
                    order.client_order_id(),
                    nautilus_model::identifiers::AccountId::from("KALSHI-001"),
                    UUID4::new(),
                    UnixNanos::from(1),
                    UnixNanos::from(2),
                ),
            ))
            .unwrap();
        order
            .apply(nautilus_model::events::OrderEventAny::Accepted(
                nautilus_model::events::OrderAccepted::new(
                    order.trader_id(),
                    order.strategy_id(),
                    instrument.id,
                    order.client_order_id(),
                    nautilus_model::identifiers::VenueOrderId::from(venue.order_id.as_str()),
                    nautilus_model::identifiers::AccountId::from("KALSHI-001"),
                    UUID4::new(),
                    UnixNanos::from(2),
                    UnixNanos::from(2),
                    false,
                ),
            ))
            .unwrap();

        {
            let mut state = private.state.lock().unwrap();
            state.restore(order);
            state.positions.insert(instrument.id, Decimal::ZERO);
            state
                .ledger
                .refresh(Decimal::new(1_000_001, 4), std::collections::HashMap::new())
                .unwrap();
        }
        private
            .definitions
            .write()
            .unwrap()
            .insert(instrument.id, instrument.clone());

        let (sender, output) = tokio::sync::mpsc::unbounded_channel();
        private.emitter.set_sender(sender);

        (
            private,
            output,
            instrument,
            serde_json::to_value(&venue).unwrap(),
        )
    }

    fn user_order_message(mut msg: serde_json::Value, ts_ms: u64, price: &str) -> KalshiWsMessage {
        msg["subaccount"] = serde_json::json!(0);
        msg["exchange_index"] = serde_json::json!(3);
        msg["last_updated_ts_ms"] = serde_json::json!(ts_ms);
        msg["yes_price_dollars"] = serde_json::json!(price);
        serde_json::from_value(serde_json::json!({"type": "user_order", "sid": 1, "msg": msg}))
            .unwrap()
    }

    fn drain_order_updates(
        output: &mut tokio::sync::mpsc::UnboundedReceiver<
            nautilus_common::messages::ExecutionEvent,
        >,
    ) -> Vec<nautilus_model::events::OrderUpdated> {
        let mut updates = Vec::new();
        while let Ok(event) = output.try_recv() {
            if let nautilus_common::messages::ExecutionEvent::Order(
                nautilus_model::events::OrderEventAny::Updated(event),
            ) = event
            {
                updates.push(event);
            }
        }
        updates
    }

    #[test]
    fn direct_276_ws_order_emits_update() {
        let (private, mut output, _instrument, msg) = direct_update_stream();
        let message = user_order_message(msg, 100, "0.510000");
        assert!(private.notice(&message, 0, None).unwrap());

        let updates = drain_order_updates(&mut output);
        assert_eq!(
            updates.len(),
            1,
            "one direct update must reach the event stream"
        );
        let update = &updates[0];
        assert!(
            !update.reconciliation,
            "a direct WS update is not a reconciliation"
        );
        assert_eq!(update.ts_event, UnixNanos::from(100_000_000));
        assert_eq!(
            update.price,
            Some(nautilus_model::types::Price::from("0.510000"))
        );
        assert_eq!(
            update.quantity,
            nautilus_model::types::Quantity::from("2.00")
        );
        assert_eq!(
            update.venue_order_id,
            Some(nautilus_model::identifiers::VenueOrderId::from("order-a"))
        );
        let bound = private.state.lock().unwrap().orders
            [&nautilus_model::identifiers::ClientOrderId::from("client-a")]
            .order
            .clone();
        assert_eq!(
            bound.price(),
            Some(nautilus_model::types::Price::from("0.510000")),
            "the confirmed terms must be readable from the cache"
        );
    }

    #[test]
    fn direct_276_foreign_subaccount_emits_nothing() {
        let (private, mut output, _instrument, msg) = direct_update_stream();
        let mut foreign = msg.clone();
        foreign["subaccount"] = serde_json::json!(7);
        foreign["exchange_index"] = serde_json::json!(3);
        foreign["last_updated_ts_ms"] = serde_json::json!(100u64);
        let foreign: KalshiWsMessage = serde_json::from_value(
            serde_json::json!({"type": "user_order", "sid": 1, "msg": foreign}),
        )
        .unwrap();
        assert!(!private.notice(&foreign, 0, None).unwrap());
        assert!(output.try_recv().is_err());

        let local = user_order_message(msg, 100, "0.510000");
        assert!(private.notice(&local, 0, None).unwrap());
        assert_eq!(
            drain_order_updates(&mut output).len(),
            1,
            "a subsequent eligible local frame must still emit"
        );
    }

    #[test]
    fn direct_276_reordered_frames_keep_newer_terms() {
        let (private, mut output, _instrument, msg) = direct_update_stream();
        let newer = user_order_message(msg.clone(), 100, "0.510000");
        assert!(private.notice(&newer, 0, None).unwrap());
        let older = user_order_message(msg, 90, "0.550000");
        assert!(private.notice(&older, 0, None).unwrap());

        let updates = drain_order_updates(&mut output);
        assert_eq!(updates.len(), 1, "only the newer frame may emit");
        assert_eq!(
            updates[0].price,
            Some(nautilus_model::types::Price::from("0.510000"))
        );
        assert_eq!(updates[0].ts_event, UnixNanos::from(100_000_000));
        let bound = private.state.lock().unwrap().orders
            [&nautilus_model::identifiers::ClientOrderId::from("client-a")]
            .order
            .clone();
        assert_eq!(
            bound.price(),
            Some(nautilus_model::types::Price::from("0.510000")),
            "the older frame must not overwrite the newer cached terms"
        );
    }

    #[test]
    fn direct_276_duplicate_frame_emits_once() {
        let (private, mut output, _instrument, msg) = direct_update_stream();
        let frame = user_order_message(msg.clone(), 100, "0.510000");
        assert!(private.notice(&frame, 0, None).unwrap());
        let frame = user_order_message(msg, 100, "0.510000");
        assert!(private.notice(&frame, 0, None).unwrap());
        assert_eq!(
            drain_order_updates(&mut output).len(),
            1,
            "a repeated frame must not emit twice"
        );
    }
    // NEW SPEC TESTS — queue-position reset signal from WS confirmation
    // (#282). When the WS UserOrder frame is the first venue confirmation of
    // a price amend, the re-queue must be signalled on that path too, once,
    // alongside the direct OrderUpdated (#276); a duplicate frame must not
    // duplicate the record.

    #[tokio::test]
    async fn queue_282_ws_price_update_logs_queue_reset() {
        let _guard = crate::common::test_support::log_test_guard().await;
        let (private, mut output, _instrument, msg) = direct_update_stream();
        let mark = crate::common::test_support::log_mark();
        let message = user_order_message(msg, 282_000, "0.510000");
        assert!(private.notice(&message, 0, None).unwrap());
        assert_eq!(drain_order_updates(&mut output).len(), 1);

        let lines = crate::common::test_support::queue_reset_lines(
            &crate::common::test_support::logs_since(mark),
            &["client_order_id=client-a", "ts_event=282000000000"],
        );
        assert_eq!(
            lines.len(),
            1,
            "a WS-confirmed price amend must log exactly one queue reset: {lines:?}"
        );
        let line = &lines[0];
        assert!(line.contains("venue_order_id=order-a"), "{line}");
        assert!(line.contains("previous_price=0.6"), "{line}");
        assert!(line.contains("price=0.51"), "{line}");
        assert!(line.contains("source=ws_user_order"), "{line}");
    }

    #[tokio::test]
    async fn queue_282_ws_duplicate_frame_logs_one_queue_reset() {
        let _guard = crate::common::test_support::log_test_guard().await;
        let (private, mut output, _instrument, msg) = direct_update_stream();
        let mark = crate::common::test_support::log_mark();
        for _ in 0..2 {
            let message = user_order_message(msg.clone(), 282_000, "0.510000");
            assert!(private.notice(&message, 0, None).unwrap());
        }
        assert_eq!(drain_order_updates(&mut output).len(), 1);

        let lines = crate::common::test_support::queue_reset_lines(
            &crate::common::test_support::logs_since(mark),
            &["client_order_id=client-a", "ts_event=282000000000"],
        );
        assert_eq!(
            lines.len(),
            1,
            "a duplicate WS frame must not duplicate the queue reset record: {lines:?}"
        );
    }

    #[test]
    fn ws_fill_280_stale_or_inactive_epoch_and_foreign_scope_emit_nothing() {
        // Necessity gate: the epoch check is stale-connection protection.
        // Handler generation is fetch_add's old value, so the current
        // connection satisfies connection_epoch().0 == generation + 1.
        // An inactive/stale epoch, or a foreign subaccount, must not emit;
        // release is a current-epoch, in-scope frame (existing WebSocketFirst
        // recovery test covers current-epoch delivery before REST).
        let (private, mut output, instrument, msg) = direct_update_stream();
        let fill = serde_json::json!({
            "type": "fill", "sid": 1,
            "msg": {
                "trade_id": "fill-280-epoch", "order_id": msg["order_id"],
                "client_order_id": msg["client_order_id"],
                "market_ticker": instrument.id.symbol.as_str(),
                "exchange_index": 3, "subaccount": 0, "book_side": "bid",
                "outcome_side": "yes", "count_fp": "1.00",
                "yes_price_dollars": "0.50", "fee_cost": "0.01",
                "is_taker": true, "ts_ms": 100
            }
        });
        let message: KalshiWsMessage = serde_json::from_value(fill.clone()).unwrap();
        assert!(private.notice(&message, 0, None).unwrap());
        assert!(
            output.try_recv().is_err(),
            "inactive/stale epoch must not emit a fill"
        );

        let mut foreign = fill;
        foreign["msg"]["subaccount"] = serde_json::json!(7);
        foreign["msg"]["trade_id"] = serde_json::json!("fill-280-foreign-scope");
        let foreign: KalshiWsMessage = serde_json::from_value(foreign).unwrap();
        assert!(!private.notice(&foreign, 0, None).unwrap());
        assert!(
            output.try_recv().is_err(),
            "foreign subaccount fill must not emit"
        );
    }

    // #289 fill-latency spec: a WS fill is venue evidence delivered
    // immediately, live or during a recovery pass, with no recovery pass
    // after a successful emit and readiness/session preserved. A sparse
    // gap notice still requires recovery.
    #[cfg(not(all(feature = "simulation", madsim)))]
    async fn fill_latency_289_setup() -> (PeriodicSetup, BinaryOption, u64, KalshiWsMessage) {
        let setup = periodic_setup(true).await;
        let definitions: serde_json::Value =
            serde_json::from_str(include_str!("../../test_data/instruments.json")).unwrap();
        let market =
            serde_json::from_value(definitions["definitions"]["live"]["market"].clone()).unwrap();
        let event =
            serde_json::from_value(definitions["definitions"]["live"]["event"].clone()).unwrap();
        let instrument =
            crate::http::parse::parse_instrument(&market, &event, UnixNanos::from(1)).unwrap();
        let mut order = nautilus_model::orders::builder::OrderTestBuilder::new(
            nautilus_model::enums::OrderType::Limit,
        )
        .instrument_id(instrument.id)
        .client_order_id(nautilus_model::identifiers::ClientOrderId::from("client-a"))
        .side(nautilus_model::enums::OrderSide::Buy)
        .quantity(nautilus_model::types::Quantity::from("2.00"))
        .price(nautilus_model::types::Price::from("0.600000"))
        .time_in_force(nautilus_model::enums::TimeInForce::Gtc)
        .build();
        order
            .apply(nautilus_model::events::OrderEventAny::Submitted(
                nautilus_model::events::OrderSubmitted::new(
                    order.trader_id(),
                    order.strategy_id(),
                    instrument.id,
                    order.client_order_id(),
                    nautilus_model::identifiers::AccountId::from("KALSHI-001"),
                    UUID4::new(),
                    UnixNanos::from(1),
                    UnixNanos::from(2),
                ),
            ))
            .unwrap();
        order
            .apply(nautilus_model::events::OrderEventAny::Accepted(
                nautilus_model::events::OrderAccepted::new(
                    order.trader_id(),
                    order.strategy_id(),
                    instrument.id,
                    order.client_order_id(),
                    nautilus_model::identifiers::VenueOrderId::from("order-a"),
                    nautilus_model::identifiers::AccountId::from("KALSHI-001"),
                    UUID4::new(),
                    UnixNanos::from(2),
                    UnixNanos::from(2),
                    false,
                ),
            ))
            .unwrap();
        {
            let mut state = setup.private.state.lock().unwrap();
            state.restore(order);
            state.positions.insert(instrument.id, Decimal::ZERO);
            state
                .ledger
                .refresh(Decimal::new(1_000_001, 4), std::collections::HashMap::new())
                .unwrap();
            state.epoch = setup.ws_client.connection_epoch();
        }
        setup
            .private
            .definitions
            .write()
            .unwrap()
            .insert(instrument.id, instrument.clone());
        setup.private.ready.store(true, Ordering::Release);
        let generation = setup.ws_client.connection_epoch().unwrap().0 - 1;
        let fill: KalshiWsMessage = serde_json::from_value(serde_json::json!({
            "type": "fill", "sid": 1,
            "msg": {
                "trade_id": "fill-289", "order_id": "order-a",
                "client_order_id": "client-a",
                "market_ticker": instrument.id.symbol.as_str(),
                "exchange_index": 3, "subaccount": 0, "book_side": "bid",
                "outcome_side": "yes", "count_fp": "1.00",
                "yes_price_dollars": "0.50", "fee_cost": "0.01",
                "is_taker": true, "ts_ms": 100
            }
        }))
        .unwrap();
        (setup, instrument, generation, fill)
    }

    #[cfg(not(all(feature = "simulation", madsim)))]
    fn fill_latency_289_filled_count(
        output: &mut tokio::sync::mpsc::UnboundedReceiver<
            nautilus_common::messages::ExecutionEvent,
        >,
    ) -> usize {
        let mut count = 0;
        while let Ok(event) = output.try_recv() {
            if matches!(
                event,
                nautilus_common::messages::ExecutionEvent::Order(
                    nautilus_model::events::OrderEventAny::Filled(_)
                )
            ) {
                count += 1;
            }
        }
        count
    }

    #[cfg(not(all(feature = "simulation", madsim)))]
    #[tokio::test]
    async fn fill_latency_289_fill_during_recovery_emits_immediately() {
        let (mut setup, _instrument, generation, fill) = fill_latency_289_setup().await;
        let private = Arc::clone(&setup.private);
        let (sender, mut receiver) = tokio::sync::mpsc::unbounded_channel();
        sender
            .send(KalshiWsEvent::Message {
                generation,
                message: fill.clone(),
            })
            .unwrap();
        let (release, released) = tokio::sync::oneshot::channel::<()>();
        let task = nautilus_common::live::dst::task::spawn(async move {
            let mut notices = RecoveryNotices::default();
            private
                .receive_during(&mut receiver, &mut notices, async move {
                    let _ = released.await;
                    Ok::<(), anyhow::Error>(())
                })
                .await
        });
        // Bounded yield assertion (no wall clock): the fill must arrive
        // while the recovery work is still blocked.
        let mut filled = 0;
        for _ in 0..200 {
            tokio::task::yield_now().await;
            filled += fill_latency_289_filled_count(&mut setup._events_out);
            if filled > 0 {
                break;
            }
        }
        assert_eq!(
            filled, 1,
            "fill during a recovery pass must be delivered before the pass completes"
        );
        release.send(()).unwrap();
        task.await.unwrap().unwrap();
        // Duplicate after the pass: accounted, no second emit, no recovery.
        let (relevant, recovery_required) =
            setup.private.notice_inner(&fill, generation, None).unwrap();
        assert!(relevant && !recovery_required);
        assert_eq!(fill_latency_289_filled_count(&mut setup._events_out), 0);
        setup.server.abort();
        setup.sockets.abort();
        let _ = setup.ws_client.stop().await;
    }

    #[cfg(not(all(feature = "simulation", madsim)))]
    #[tokio::test]
    async fn fill_latency_289_ws_emit_needs_no_recovery_and_preserves_readiness() {
        let (mut setup, instrument, generation, fill) = fill_latency_289_setup().await;
        let session = setup.private.state.lock().unwrap().session.clone();
        let epoch = setup.private.state.lock().unwrap().epoch;
        let (relevant, recovery_required) =
            setup.private.notice_inner(&fill, generation, None).unwrap();
        assert!(relevant);
        assert!(
            !recovery_required,
            "a successful WS fill emit must not trigger a recovery pass"
        );
        assert_eq!(fill_latency_289_filled_count(&mut setup._events_out), 1);
        assert!(setup.private.ready.load(Ordering::Acquire));
        {
            let state = setup.private.state.lock().unwrap();
            assert_eq!(state.session, session);
            assert_eq!(state.epoch, epoch);
            assert_eq!(state.positions[&instrument.id], Decimal::ONE);
        }
        setup.server.abort();
        setup.sockets.abort();
        let _ = setup.ws_client.stop().await;
    }

    #[cfg(not(all(feature = "simulation", madsim)))]
    #[tokio::test]
    async fn fill_latency_289_fill_before_submit_ack_emits_immediately() {
        // A taker fill can arrive over WS before the REST submit ACK
        // binds the venue order id; the frame's client_order_id is
        // enough identity to deliver it without a recovery pass.
        let (mut setup, instrument, generation, _fill) = fill_latency_289_setup().await;
        let mut order = nautilus_model::orders::builder::OrderTestBuilder::new(
            nautilus_model::enums::OrderType::Limit,
        )
        .instrument_id(instrument.id)
        .client_order_id(nautilus_model::identifiers::ClientOrderId::from("client-b"))
        .side(nautilus_model::enums::OrderSide::Buy)
        .quantity(nautilus_model::types::Quantity::from("1.00"))
        .price(nautilus_model::types::Price::from("0.600000"))
        .time_in_force(nautilus_model::enums::TimeInForce::Gtc)
        .build();
        order
            .apply(nautilus_model::events::OrderEventAny::Submitted(
                nautilus_model::events::OrderSubmitted::new(
                    order.trader_id(),
                    order.strategy_id(),
                    instrument.id,
                    order.client_order_id(),
                    nautilus_model::identifiers::AccountId::from("KALSHI-001"),
                    UUID4::new(),
                    UnixNanos::from(1),
                    UnixNanos::from(2),
                ),
            ))
            .unwrap();
        setup.private.state.lock().unwrap().restore(order);
        let fill: KalshiWsMessage = serde_json::from_value(serde_json::json!({
            "type": "fill", "sid": 1,
            "msg": {
                "trade_id": "fill-289-preack", "order_id": "order-b",
                "client_order_id": "client-b",
                "market_ticker": instrument.id.symbol.as_str(),
                "exchange_index": 3, "subaccount": 0, "book_side": "bid",
                "outcome_side": "yes", "count_fp": "1.00",
                "yes_price_dollars": "0.50", "fee_cost": "0.01",
                "is_taker": true, "ts_ms": 100
            }
        }))
        .unwrap();
        let (relevant, recovery_required) =
            setup.private.notice_inner(&fill, generation, None).unwrap();
        assert!(relevant && !recovery_required);
        assert_eq!(fill_latency_289_filled_count(&mut setup._events_out), 1);
        assert!(setup.private.ready.load(Ordering::Acquire));
        setup.server.abort();
        setup.sockets.abort();
        let _ = setup.ws_client.stop().await;
    }

    #[cfg(not(all(feature = "simulation", madsim)))]
    #[tokio::test]
    async fn fill_latency_289_sparse_gap_fill_still_requires_recovery() {
        let (mut setup, instrument, generation, _fill) = fill_latency_289_setup().await;
        let gap: KalshiWsMessage = serde_json::from_value(serde_json::json!({
            "type": "fill", "sid": 1,
            "msg": {
                "trade_id": "fill-289-gap",
                "market_ticker": instrument.id.symbol.as_str(),
                "exchange_index": 3, "subaccount": 0, "ts_ms": 100
            }
        }))
        .unwrap();
        let (relevant, recovery_required) =
            setup.private.notice_inner(&gap, generation, None).unwrap();
        assert!(relevant && recovery_required);
        assert!(!setup.private.ready.load(Ordering::Acquire));
        assert_eq!(fill_latency_289_filled_count(&mut setup._events_out), 0);
        setup.server.abort();
        setup.sockets.abort();
        let _ = setup.ws_client.stop().await;
    }

    // #254: the private stream must not run a periodic full REST recovery
    // while the venue WebSocket is live. Today `receive()` arms a
    // 1-second interval and, while `ws_client.is_active()`, every tick
    // runs `recover()`, which pulls a full snapshot (balance + orders +
    // fills + positions) even when idle -- roughly 25k requests/hour
    // for no benefit. Polymarket runs no periodic full snapshot: a 5s
    // heartbeat posts one lightweight heartbeat, and reconciliation
    // runs only on startup, resync, or a detected gap
    // (`crates/adapters/polymarket/src/execution/lifecycle.rs`,
    // `run_heartbeats`; `reconciliation.rs`). These tests pin Kalshi to
    // the same shape: recovery only on a gap, reconnect, startup, or an
    // explicit refresh -- never on a timer -- and a short-circuit when
    // state is already valid. Time is paused, so ticks are driven
    // deterministically with `tokio::time::advance`.

    /// Routes that belong to one full recovery snapshot pass. Quota
    /// discovery (`/account/*`) is excluded: it is read once, not once
    /// per pass.
    fn snapshot_request(target: &str) -> bool {
        let path = target.split('?').next().unwrap_or(target);
        path.starts_with("/portfolio/") || path.starts_with("/historical/")
    }

    fn count_snapshot(observed: &[String]) -> usize {
        observed.iter().filter(|t| snapshot_request(t)).count()
    }

    fn count_balance(observed: &[String]) -> usize {
        observed
            .iter()
            .filter(|t| t.starts_with("/portfolio/balance"))
            .count()
    }

    struct PeriodicHarness {
        observed: Arc<Mutex<Vec<String>>>,
        events: tokio::sync::mpsc::UnboundedSender<KalshiWsEvent>,
        requests: tokio::sync::mpsc::UnboundedSender<PrivateStreamCommand>,
        cancel: Arc<CancellationToken>,
        startup: Option<tokio::sync::oneshot::Receiver<anyhow::Result<()>>>,
        handle: Option<tokio::task::JoinHandle<()>>,
        server: tokio::task::JoinHandle<()>,
        sockets: tokio::task::JoinHandle<()>,
        _events_out:
            tokio::sync::mpsc::UnboundedReceiver<nautilus_common::messages::ExecutionEvent>,
        ws_probe: KalshiWebSocketClient,
        // Kept alive: dropping the transport events receiver closes
        // `shared.events`, which stops the WS handler and disconnects.
        _transport_events: tokio::sync::mpsc::UnboundedReceiver<KalshiWsEvent>,
    }

    impl PeriodicHarness {
        fn snapshot_count(&self) -> usize {
            count_snapshot(&self.observed.lock().unwrap())
        }

        fn balance_count(&self) -> usize {
            count_balance(&self.observed.lock().unwrap())
        }

        fn ws_active(&self) -> bool {
            self.ws_probe.is_active()
        }

        async fn settle(&self, yields: usize) {
            for _ in 0..yields {
                tokio::task::yield_now().await;
            }
        }

        async fn wait_until<F: Fn() -> bool>(&self, cond: F, max_steps: usize) -> bool {
            for _ in 0..max_steps {
                if cond() {
                    return true;
                }
                // Advance a little so quota sleeps elapse; returns early as
                // soon as the condition holds, well before a 1s tick fires.
                tokio::time::advance(Duration::from_millis(100)).await;
                for _ in 0..5 {
                    tokio::task::yield_now().await;
                }
            }
            cond()
        }

        /// Advance time in small steps until two consecutive count readings
        /// agree (quiescence). The steps let an in-flight pass finish (quota
        /// sleeps elapse) without waiting a full second for a new tick.
        async fn settle_counts(&self) {
            for _ in 0..10 {
                let before = (self.snapshot_count(), self.balance_count());
                tokio::time::advance(Duration::from_millis(100)).await;
                self.settle(50).await;
                if before == (self.snapshot_count(), self.balance_count()) {
                    return;
                }
            }
        }

        /// Advance paused time one second at a time so each 1s tick fires.
        async fn advance_seconds(&self, secs: u64) {
            for _ in 0..secs {
                tokio::time::advance(Duration::from_secs(1)).await;
                self.settle(50).await;
            }
        }

        async fn wait_startup(&mut self) -> anyhow::Result<()> {
            let mut receiver = self.startup.take().expect("startup receiver");
            for _ in 0..1000 {
                match receiver.try_recv() {
                    Ok(result) => return result,
                    Err(tokio::sync::oneshot::error::TryRecvError::Empty) => {
                        tokio::time::advance(Duration::from_millis(100)).await;
                        tokio::task::yield_now().await;
                    }
                    Err(tokio::sync::oneshot::error::TryRecvError::Closed) => {
                        anyhow::bail!("startup sender dropped before signalling")
                    }
                }
            }
            anyhow::bail!("startup recovery did not complete")
        }

        async fn shutdown(mut self) {
            self.cancel.cancel();
            self.settle(20).await;
            if let Some(handle) = self.handle.take() {
                let _ = handle.await;
            }
            self.server.abort();
            self.sockets.abort();
        }
    }

    /// Live transport + HTTP fixture server + connected WS client, without
    /// spawning the `receive()` loop (so no 1s interval ticks). Used by the
    /// direct-`recover()` test, where the interval would confound the count.
    struct PeriodicSetup {
        private: Arc<PrivateStream>,
        observed: Arc<Mutex<Vec<String>>>,
        server: tokio::task::JoinHandle<()>,
        sockets: tokio::task::JoinHandle<()>,
        transport_events: tokio::sync::mpsc::UnboundedReceiver<KalshiWsEvent>,
        ws_client: KalshiWebSocketClient,
        _events_out:
            tokio::sync::mpsc::UnboundedReceiver<nautilus_common::messages::ExecutionEvent>,
    }

    #[cfg(not(all(feature = "simulation", madsim)))]
    async fn periodic_setup(connect_ws: bool) -> PeriodicSetup {
        periodic_setup_with_exchange(connect_ws, 3).await
    }

    #[cfg(not(all(feature = "simulation", madsim)))]
    async fn periodic_setup_with_exchange(connect_ws: bool, exchange_index: u32) -> PeriodicSetup {
        use futures_util::StreamExt;
        use nautilus_common::messages::ExecutionEvent;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let websocket = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let transport = KalshiDataClientConfig {
            api_key_id: Some("periodic-recovery-test".into()),
            private_key: Some(keys::rsa_pkcs8().into()),
            base_url_http: Some(format!("http://{}", listener.local_addr().unwrap()).into()),
            base_url_ws: Some(format!("ws://{}/ws", websocket.local_addr().unwrap()).into()),
            ..Default::default()
        };

        let sockets = tokio::spawn(async move {
            // tokio-import-ok
            let (socket, _) = websocket.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(socket).await.unwrap();
            while ws.next().await.is_some() {}
        });

        let mut fixtures: serde_json::Value =
            serde_json::from_str(include_str!("../../test_data/rest_responses.json")).unwrap();
        fixtures["balance"]["balance_dollars"] = serde_json::Value::String("123.4500".to_string());
        let observed = Arc::new(Mutex::new(Vec::new()));
        let server = nautilus_common::live::dst::task::spawn(serve_recovery(
            listener,
            Arc::clone(&observed),
            move |target| {
                let route = target.split('?').next().unwrap();
                let key = match route {
                    "/account/limits" => "limits",
                    "/account/endpoint_costs" => "costs",
                    "/portfolio/balance" => "balance",
                    "/historical/cutoff" => "cutoff",
                    "/portfolio/orders" | "/historical/orders" => "empty_orders",
                    "/portfolio/fills" | "/historical/fills" => "empty_fills",
                    "/portfolio/positions" | "/historical/positions" => "empty_positions",
                    "/portfolio/settlements" => "empty_settlements",
                    _ if route.starts_with("/portfolio/orders/") => {
                        return (404, serde_json::json!({}));
                    }
                    _ => panic!("unexpected request {target}"),
                };
                (200, fixtures[key].clone())
            },
        ));

        let mut private = stream(&transport);
        private.config.exchange_index = exchange_index;
        private.http = KalshiHttpClient::new_authenticated(&transport).unwrap();
        let (ws_client, transport_events) = KalshiWebSocketClient::new(transport).unwrap();
        private.ws_client = ws_client.clone();
        if connect_ws {
            ws_client.connect().await.unwrap();
            assert!(
                private.ws_client.is_active(),
                "the harness WS client must be active"
            );
        }

        let (output, events_out) = tokio::sync::mpsc::unbounded_channel::<ExecutionEvent>();
        private.emitter.set_sender(output);

        PeriodicSetup {
            private: Arc::new(private),
            observed,
            server,
            sockets,
            transport_events,
            ws_client,
            _events_out: events_out,
        }
    }

    #[cfg(not(all(feature = "simulation", madsim)))]
    async fn periodic_harness(connect_ws: bool) -> PeriodicHarness {
        periodic_harness_with_exchange(connect_ws, 3).await
    }

    #[cfg(not(all(feature = "simulation", madsim)))]
    async fn periodic_harness_with_exchange(
        connect_ws: bool,
        exchange_index: u32,
    ) -> PeriodicHarness {
        let setup = periodic_setup_with_exchange(connect_ws, exchange_index).await;
        let PeriodicSetup {
            private,
            observed,
            server,
            sockets,
            transport_events,
            ws_client,
            _events_out: events_out,
        } = setup;

        let (event_sender, event_receiver) = tokio::sync::mpsc::unbounded_channel();
        let (request_sender, request_receiver) = tokio::sync::mpsc::unbounded_channel();
        let cancel = Arc::new(CancellationToken::new());
        let (startup_sender, startup_receiver) = tokio::sync::oneshot::channel();
        let runner = Arc::clone(&private);
        let runner_cancel = Arc::clone(&cancel);
        let handle = tokio::spawn(async move {
            runner
                .receive(
                    event_receiver,
                    request_receiver,
                    &runner_cancel,
                    startup_sender,
                )
                .await;
        });

        PeriodicHarness {
            observed,
            events: event_sender,
            requests: request_sender,
            cancel,
            startup: Some(startup_receiver),
            handle: Some(handle),
            server,
            sockets,
            _events_out: events_out,
            ws_probe: ws_client,
            _transport_events: transport_events,
        }
    }

    /// Drive one direct `recover()` call while advancing paused time so the
    /// quota sleeps elapse. No `receive()` loop runs, so no interval tick
    /// can fire during the call.
    #[cfg(not(all(feature = "simulation", madsim)))]
    async fn drive_recover(
        private: &Arc<PrivateStream>,
        receiver: &mut tokio::sync::mpsc::UnboundedReceiver<KalshiWsEvent>,
        gap_ages: &mut GapAges,
    ) -> anyhow::Result<RecoveryOutcome> {
        let driver = tokio::spawn(async {
            for _ in 0..200 {
                tokio::time::advance(Duration::from_millis(100)).await;
                tokio::task::yield_now().await;
            }
        });
        let result = private.recover(receiver, None, gap_ages).await;
        driver.abort();
        result
    }

    fn user_order_notice() -> KalshiWsMessage {
        let msg = serde_json::json!({
            "order_id": "order-a",
            "ticker": "TEST-MARKET",
            "fill_count_fp": "0.5",
            "last_updated_ts_ms": 1000u64,
            "subaccount": 0u64,
            "exchange_index": 3u64,
        });
        serde_json::from_value(serde_json::json!({"type": "user_order", "sid": 1, "msg": msg}))
            .unwrap()
    }

    fn gap_fill_notice() -> KalshiWsMessage {
        // A fill without a stable identity cannot be applied locally, so
        // it forces authoritative recovery: this is a detected gap.
        let msg = serde_json::json!({
            "market_ticker": "TEST-MARKET",
            "ts_ms": 1000u64,
            "subaccount": 0u64,
            "exchange_index": 3u64,
        });
        serde_json::from_value(serde_json::json!({"type": "fill", "sid": 1, "msg": msg})).unwrap()
    }

    #[cfg(not(all(feature = "simulation", madsim)))]
    #[tokio::test(start_paused = true)]
    async fn periodic_tick_with_active_ws_issues_no_snapshot_when_idle() {
        let mut harness = periodic_harness(true).await;
        harness.wait_startup().await.unwrap();
        let (snapshots, balances) = (harness.snapshot_count(), harness.balance_count());
        assert!(snapshots >= 1, "startup must run one snapshot pass");
        harness.advance_seconds(10).await;
        harness.settle_counts().await;
        assert!(
            harness.ws_active(),
            "the WS client must stay active for the idle window to be meaningful"
        );
        assert_eq!(
            harness.snapshot_count(),
            snapshots,
            "no periodic snapshot may run while WS is live and idle"
        );
        assert_eq!(
            harness.balance_count(),
            balances,
            "no periodic balance read may run while WS is live and idle"
        );
        harness.shutdown().await;
    }

    #[cfg(not(all(feature = "simulation", madsim)))]
    #[tokio::test(start_paused = true)]
    async fn periodic_tick_with_inactive_ws_issues_no_snapshot() {
        let harness = periodic_harness(false).await;
        harness.advance_seconds(10).await;
        harness.settle_counts().await;
        assert_eq!(
            harness.snapshot_count(),
            0,
            "an inactive transport must not recover"
        );
        assert_eq!(harness.balance_count(), 0);
        harness.shutdown().await;
    }

    #[cfg(not(all(feature = "simulation", madsim)))]
    #[tokio::test(start_paused = true)]
    async fn refresh_command_still_triggers_recovery() {
        let mut harness = periodic_harness(true).await;
        harness.wait_startup().await.unwrap();
        let (snapshots, balances) = (harness.snapshot_count(), harness.balance_count());
        harness
            .requests
            .send(PrivateStreamCommand::Refresh)
            .unwrap();
        assert!(
            harness
                .wait_until(|| harness.balance_count() >= balances + 1, 500)
                .await,
            "one refresh must run a recovery pass"
        );
        harness.settle_counts().await;
        assert_eq!(
            harness.balance_count(),
            balances + 1,
            "one refresh must run exactly one recovery pass"
        );
        assert!(
            harness.snapshot_count() > snapshots,
            "the refresh pass must read a snapshot"
        );
        harness.shutdown().await;
    }

    #[cfg(not(all(feature = "simulation", madsim)))]
    #[tokio::test(start_paused = true)]
    async fn ws_ready_event_still_triggers_recovery() {
        let mut harness = periodic_harness(true).await;
        harness.wait_startup().await.unwrap();
        let balances = harness.balance_count();
        harness
            .events
            .send(KalshiWsEvent::Ready { generation: 0 })
            .unwrap();
        assert!(
            harness
                .wait_until(|| harness.balance_count() >= balances + 1, 500)
                .await,
            "a reconnect ready event must run a recovery pass"
        );
        harness.settle_counts().await;
        assert_eq!(
            harness.balance_count(),
            balances + 1,
            "one ready event must run exactly one recovery pass"
        );
        harness.shutdown().await;
    }

    #[cfg(not(all(feature = "simulation", madsim)))]
    #[tokio::test(start_paused = true)]
    async fn second_refresh_with_no_changes_issues_no_snapshot() {
        // Call `recover()` directly (no `receive()` loop, so no 1s interval
        // tick can fire and confound the count): a second recovery with no
        // changes must short-circuit instead of re-reading the snapshot.
        let setup = periodic_setup(true).await;
        let PeriodicSetup {
            private,
            observed,
            server,
            sockets,
            transport_events,
            ws_client,
            _events_out: events_out,
        } = setup;
        // Keep the transport events receiver and the WS client alive:
        // dropping the receiver stops the WS handler and disconnects.
        let _transport_events = transport_events;
        let _ws_client = ws_client;
        let _events_out = events_out;
        let (tx, mut receiver) = tokio::sync::mpsc::unbounded_channel::<KalshiWsEvent>();
        let _tx = tx;
        let mut gap_ages = GapAges::default();
        let outcome = drive_recover(&private, &mut receiver, &mut gap_ages)
            .await
            .unwrap();
        assert!(
            matches!(outcome, RecoveryOutcome::Complete),
            "the first direct recovery must complete"
        );
        let snapshots = count_snapshot(&observed.lock().unwrap());
        assert!(
            snapshots >= 1,
            "the first direct recovery must read the snapshot"
        );
        let outcome = drive_recover(&private, &mut receiver, &mut gap_ages)
            .await
            .unwrap();
        assert!(
            matches!(outcome, RecoveryOutcome::Complete),
            "the second direct recovery must complete"
        );
        assert_eq!(
            count_snapshot(&observed.lock().unwrap()),
            snapshots,
            "a recovery with no changes must short-circuit instead of re-reading the snapshot"
        );
        server.abort();
        sockets.abort();
    }

    #[cfg(not(all(feature = "simulation", madsim)))]
    #[tokio::test(start_paused = true)]
    async fn ws_user_order_applies_without_a_rest_snapshot() {
        let mut harness = periodic_harness(true).await;
        harness.wait_startup().await.unwrap();
        let (snapshots, balances) = (harness.snapshot_count(), harness.balance_count());
        harness
            .events
            .send(KalshiWsEvent::Message {
                generation: 0,
                message: user_order_notice(),
            })
            .unwrap();
        harness.settle_counts().await;
        assert_eq!(
            harness.snapshot_count(),
            snapshots,
            "a cleanly applied WS order update is not a gap and must not trigger a REST snapshot"
        );
        assert_eq!(harness.balance_count(), balances);
        harness.shutdown().await;
    }

    #[cfg(not(all(feature = "simulation", madsim)))]
    #[tokio::test(start_paused = true)]
    async fn gap_notice_still_triggers_recovery() {
        let mut harness = periodic_harness(true).await;
        harness.wait_startup().await.unwrap();
        let balances = harness.balance_count();
        harness
            .events
            .send(KalshiWsEvent::Message {
                generation: 0,
                message: gap_fill_notice(),
            })
            .unwrap();
        assert!(
            harness
                .wait_until(|| harness.balance_count() >= balances + 1, 500)
                .await,
            "a notice that cannot be applied locally must run one recovery pass"
        );
        harness.settle_counts().await;
        assert_eq!(
            harness.balance_count(),
            balances + 1,
            "one gap notice must run exactly one recovery pass"
        );
        harness.shutdown().await;
    }

    #[cfg(not(all(feature = "simulation", madsim)))]
    #[tokio::test(start_paused = true)]
    async fn sparse_fill_notice_triggers_recovery() {
        // A sparse fill notice carries identity only (no count/price/side),
        // so it cannot be emitted directly; it is a recorded gap and must
        // trigger one authoritative recovery pass (#254 event-driven gap
        // recovery), not wait for a periodic tick that no longer exists.
        let mut harness = periodic_harness(true).await;
        harness.wait_startup().await.unwrap();
        let balances = harness.balance_count();
        let msg = serde_json::json!({
            "order_id": "order-a",
            "market_ticker": "TEST-MARKET",
            "fill_id": "trade-sparse",
            "trade_id": "trade-sparse",
            "ts_ms": 1000u64,
            "subaccount": 0u64,
            "exchange_index": 3u64,
        });
        let message: KalshiWsMessage =
            serde_json::from_value(serde_json::json!({"type": "fill", "sid": 1, "msg": msg}))
                .unwrap();
        harness
            .events
            .send(KalshiWsEvent::Message {
                generation: 0,
                message,
            })
            .unwrap();
        assert!(
            harness
                .wait_until(|| harness.balance_count() >= balances + 1, 500)
                .await,
            "a sparse fill notice is a gap and must run one recovery pass"
        );
        harness.settle_counts().await;
        assert_eq!(
            harness.balance_count(),
            balances + 1,
            "one sparse fill notice must run exactly one recovery pass"
        );
        harness.shutdown().await;
    }

    #[cfg(not(all(feature = "simulation", madsim)))]
    #[tokio::test(start_paused = true)]
    async fn startup_recovery_runs_before_readiness() {
        let mut harness = periodic_harness(true).await;
        harness.wait_startup().await.unwrap();
        assert!(
            harness.snapshot_count() >= 1,
            "startup must reconcile with one snapshot pass"
        );
        assert!(
            harness.balance_count() >= 1,
            "startup must read the balance"
        );
        harness.shutdown().await;
    }

    // #278: recovery passes must be readable from INFO logs. Today a
    // complete pass logs nothing and an incomplete pass logs only a
    // warning, with no start/end/duration or per-mutation decision.
    fn assert_recovery_pass_logs(logs: &[String], exchange_index: u32, outcome: &str) {
        let marker = format!("exchange_index={exchange_index}");
        let relevant: Vec<String> = logs
            .iter()
            .map(|line| line.to_ascii_lowercase())
            .filter(|line| {
                line.contains(&marker) && line.contains("recovery") && line.contains("pass")
            })
            .collect();
        let start = relevant
            .iter()
            .find(|line| {
                line.starts_with("info ")
                    && line.contains("started")
                    && line.contains("pass_id=")
                    && line.contains("ts_ns=")
            })
            .unwrap_or_else(|| {
                panic!("missing INFO recovery pass started log for {marker}; logs: {logs:?}")
            });
        let pass_id = start
            .split_whitespace()
            .find_map(|field| field.strip_prefix("pass_id="))
            .expect("started log carries pass_id");
        assert!(
            relevant.iter().any(|line| {
                line.starts_with("info ")
                    && line.contains("completed")
                    && line.contains(&format!("pass_id={pass_id}"))
                    && line.contains(&format!("outcome={outcome}"))
                    && line.contains("ts_ns=")
                    && (line.contains("duration_ms=")
                        || line.contains("duration_us=")
                        || line.contains("duration_ns="))
            }),
            "missing INFO recovery pass completed log outcome={outcome} pass_id={pass_id} for {marker}; logs: {logs:?}"
        );
    }

    #[cfg(not(all(feature = "simulation", madsim)))]
    #[tokio::test(start_paused = true)]
    async fn logging_278_complete_recovery_pass_start_end_duration_logged() {
        let _guard = crate::common::test_support::log_test_guard().await;
        let mark = crate::common::test_support::log_mark();
        let mut harness = periodic_harness_with_exchange(true, 27801).await;
        harness.wait_startup().await.unwrap();
        harness.settle_counts().await;
        let logs = crate::common::test_support::logs_since(mark);
        harness.shutdown().await;
        assert_recovery_pass_logs(&logs, 27801, "complete");
    }

    #[cfg(not(all(feature = "simulation", madsim)))]
    #[tokio::test(start_paused = true)]
    async fn logging_278_incomplete_recovery_pass_start_end_duration_logged() {
        let _guard = crate::common::test_support::log_test_guard().await;
        let mut harness = periodic_harness_with_exchange(true, 27802).await;
        harness.wait_startup().await.unwrap();
        let balances = harness.balance_count();
        let mark = crate::common::test_support::log_mark();
        let gap: KalshiWsMessage = serde_json::from_value(serde_json::json!({
            "type": "fill",
            "sid": 1,
            "msg": {
                "market_ticker": "TEST-MARKET",
                "ts_ms": 1000u64,
                "subaccount": 0u64,
                "exchange_index": 27802u64,
            },
        }))
        .unwrap();
        harness
            .events
            .send(KalshiWsEvent::Message {
                generation: 0,
                message: gap,
            })
            .unwrap();
        assert!(
            harness
                .wait_until(|| harness.balance_count() >= balances + 1, 500)
                .await,
            "a gap notice must run one recovery pass"
        );
        harness.settle_counts().await;
        let logs = crate::common::test_support::logs_since(mark);
        harness.shutdown().await;
        assert_recovery_pass_logs(&logs, 27802, "incomplete");
    }

    #[cfg(not(all(feature = "simulation", madsim)))]
    #[tokio::test(start_paused = true)]
    async fn logging_278_recovery_per_mutation_decision_logged() {
        let _guard = crate::common::test_support::log_test_guard().await;
        let setup = periodic_setup_with_exchange(true, 27803).await;
        let PeriodicSetup {
            private,
            observed: _observed,
            server,
            sockets,
            transport_events,
            ws_client,
            _events_out: events_out,
        } = setup;
        let _transport_events = transport_events;
        let _ws_client = ws_client;
        let _events_out = events_out;
        let client_id = "logging-278-uncovered-mutation";
        private.state.lock().unwrap().mutations.insert(
            ClientOrderId::from(client_id),
            super::super::mutation::PendingMutation {
                command_id: UUID4::new(),
                started: UnixNanos::from(1),
                dispatched: true,
                acknowledgement: None,
                terms: None,
            },
        );
        let (tx, mut receiver) = tokio::sync::mpsc::unbounded_channel::<KalshiWsEvent>();
        let _tx = tx;
        let mut gap_ages = GapAges::default();
        let mark = crate::common::test_support::log_mark();
        let outcome = drive_recover(&private, &mut receiver, &mut gap_ages)
            .await
            .unwrap();
        server.abort();
        sockets.abort();
        assert!(matches!(outcome, RecoveryOutcome::Complete));
        let logs = crate::common::test_support::logs_since(mark);
        assert!(
            logs.iter().any(|line| {
                let line = line.to_ascii_lowercase();
                line.starts_with("info ")
                    && line.contains("recovery")
                    && line.contains("decision")
                    && line.contains(client_id)
                    && line.contains("exchange_index=27803")
                    && line.contains("pass_id=")
                    && (line.contains("decision=uncovered")
                        || line.contains("covered=false")
                        || line.contains("outcome=uncovered"))
            }),
            "missing INFO per-mutation recovery decision for {client_id}; logs: {logs:?}"
        );
    }

    #[cfg(not(all(feature = "simulation", madsim)))]
    #[tokio::test(start_paused = true)]
    async fn logging_278_clean_ws_notice_starts_no_recovery_pass() {
        // Behavior guard: logging must not change delivery/reconciliation.
        // A cleanly applied WS order update still triggers no REST
        // snapshot and no recovery pass (#254/#276 behavior preserved).
        let _guard = crate::common::test_support::log_test_guard().await;
        let mut harness = periodic_harness_with_exchange(true, 27804).await;
        harness.wait_startup().await.unwrap();
        let (snapshots, balances) = (harness.snapshot_count(), harness.balance_count());
        let mark = crate::common::test_support::log_mark();
        let notice: KalshiWsMessage = serde_json::from_value(serde_json::json!({
            "type": "user_order",
            "sid": 1,
            "msg": {
                "order_id": "order-a",
                "ticker": "TEST-MARKET",
                "fill_count_fp": "0.5",
                "last_updated_ts_ms": 1000u64,
                "subaccount": 0u64,
                "exchange_index": 27804u64,
            },
        }))
        .unwrap();
        harness
            .events
            .send(KalshiWsEvent::Message {
                generation: 0,
                message: notice,
            })
            .unwrap();
        harness.settle_counts().await;
        let logs = crate::common::test_support::logs_since(mark);
        assert_eq!(harness.snapshot_count(), snapshots);
        assert_eq!(harness.balance_count(), balances);
        harness.shutdown().await;
        assert!(
            !logs.iter().any(|line| {
                let line = line.to_ascii_lowercase();
                line.contains("exchange_index=27804")
                    && line.contains("recovery")
                    && line.contains("pass")
                    && line.contains("started")
            }),
            "a clean WS notice must not start a recovery pass; logs: {logs:?}"
        );
    }
}
