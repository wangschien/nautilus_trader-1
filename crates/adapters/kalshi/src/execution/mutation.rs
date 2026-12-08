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
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use anyhow::Context;
use nautilus_common::messages::execution::{CancelOrder, ModifyOrder};
use nautilus_core::{
    UUID4, UnixNanos, datetime::NANOSECONDS_IN_MILLISECOND, time::get_atomic_clock_realtime,
};
use nautilus_live::{ExecutionEventEmitter, execution::failure::CommandFailure};
use nautilus_model::{
    enums::OrderType,
    events::{
        OrderCancelDenied, OrderCancelRejected, OrderCanceled, OrderDeniedReason, OrderEventAny,
        OrderModifyDenied, OrderModifyRejected, OrderUpdated,
    },
    identifiers::ClientOrderId,
    instruments::BinaryOption,
    orders::{Order, OrderAny},
    types::{Price, Quantity},
};
use nautilus_network::dst::time::Instant;
use rust_decimal::Decimal;
use tokio_util::sync::CancellationToken;

use super::{context::PrivateState, reports, stream::PrivateStreamCommand, submit};
use crate::{
    http::{
        client::KalshiHttpClient,
        error::KalshiHttpError,
        models::{Field, FixedPoint},
        query::{AccountQuery, AmendOrderRequest, CreateOrderRequest, DecreaseOrderRequest},
    },
    websocket::client::KalshiWebSocketClient,
};

pub(super) const ADMISSION_TIMEOUT: Duration = Duration::from_secs(15);
const ADMISSION_TIMEOUT_REASON: &str = "Kalshi change admission timed out before dispatch";

pub(super) struct Mutation {
    pub(super) command: Command,
    pub(super) order: OrderAny,
    pub(super) definition: BinaryOption,
    pub(super) shard: u32,
    pub(super) subaccount: u32,
    pub(super) http: KalshiHttpClient,
    pub(super) state: Arc<Mutex<PrivateState>>,
    pub(super) emitter: ExecutionEventEmitter,
    pub(super) ready: Arc<AtomicBool>,
    pub(super) ws_client: KalshiWebSocketClient,
    pub(super) epoch: (u64, u64),
    pub(super) deadline: Instant,
    pub(super) refresh: tokio::sync::mpsc::UnboundedSender<PrivateStreamCommand>,
    pub(super) cancellation: CancellationToken,
}

impl Mutation {
    pub(super) async fn run(mut self) {
        let prepared = if self.cancellation.is_cancelled() {
            Err(anyhow::anyhow!("Kalshi change canceled before dispatch"))
        } else {
            self.admit()
        };

        let prepared = match prepared {
            Ok(value) => value,
            Err(e) => {
                self.reject_validation(&e.to_string());
                return;
            }
        };

        self.http = submit::transport(
            &self.http,
            &self.state,
            &self.ws_client,
            &self.cancellation,
            Some(self.epoch),
            None,
        );
        let result = self.send(&prepared).await;

        // Only ambiguous outcomes require a recovery pass (#289); a
        // definitive ACK/rejection/not-sent outcome restores readiness
        // with no Refresh, like Polymarket.
        let recovery_required = match result {
            Ok((order_id, client_id, ts_ms, remaining)) => {
                match self.acknowledge(&order_id, &client_id, ts_ms, remaining) {
                    Ok(recovery_required) => {
                        if !recovery_required {
                            self.restore_ready_if_idle();
                        }
                        recovery_required
                    }
                    Err(e) => {
                        log::warn!("Kalshi change requires recovery: {e}");
                        true
                    }
                }
            }
            Err(e) => match submit::classify_failure(&e) {
                CommandFailure::NotSent(_) => {
                    self.reject_validation(&submit::rejection_reason(&e));
                    false
                }
                CommandFailure::VenueRejected(_) => {
                    self.reject(&submit::rejection_reason(&e));
                    false
                }
                CommandFailure::Ambiguous(_) => {
                    log::warn!("Kalshi change requires recovery: {e}");
                    true
                }
            },
        };

        if recovery_required
            && !self.cancellation.is_cancelled()
            && self.refresh.send(PrivateStreamCommand::Refresh).is_err()
        {
            log::warn!("Kalshi change recovery stopped");
        }
    }

    /// Restores readiness after a definitive outcome when no other
    /// dispatched mutation is still unresolved and the session epoch
    /// is intact (#289).
    pub(super) fn restore_ready_if_idle(&self) {
        let state = self
            .state
            .lock()
            .expect("private state lock is not poisoned");
        if state.epoch.is_some() && state.mutations.values().all(|pending| !pending.dispatched) {
            self.ready.store(true, Ordering::Release);
        }
    }

    fn admit(&self) -> anyhow::Result<Prepared> {
        let prepared = self.prepare()?;
        let mut state = self
            .state
            .lock()
            .expect("private state lock is not poisoned");

        anyhow::ensure!(Instant::now() < self.deadline, ADMISSION_TIMEOUT_REASON);
        self.check_admission(&state)?;
        let current = &state
            .orders
            .get(&self.order.client_order_id())
            .context("Kalshi change context missing")?
            .order;
        anyhow::ensure!(
            current.instrument_id() == self.order.instrument_id()
                && (current.strategy_id() == self.order.strategy_id()
                    || current.strategy_id().is_external())
                && current.order_side() == self.order.order_side()
                && current.venue_order_id() == self.order.venue_order_id()
                && (matches!(&self.command, Command::Cancel(_))
                    || current.quantity() == self.order.quantity()
                        && current.price() == self.order.price()
                        && current.filled_qty() == self.order.filled_qty()),
            "Kalshi order changed before admission"
        );

        self.mark_dispatched(&mut state, prepared.terms())?;
        Ok(prepared)
    }

    pub(super) fn mark_dispatched(
        &self,
        state: &mut PrivateState,
        terms: Option<(Quantity, Price)>,
    ) -> anyhow::Result<()> {
        let started = state
            .orders
            .get(&self.order.client_order_id())
            .context("Kalshi change context missing")?
            .order
            .ts_last();
        let pending = state
            .mutations
            .get_mut(&self.order.client_order_id())
            .context("Kalshi change claim is missing")?;
        anyhow::ensure!(
            pending.command_id == self.command.id(),
            "Kalshi change claim was replaced"
        );
        pending.started = started;
        pending.terms = terms;
        pending.dispatched = true;
        state.mutations_dispatched.insert(self.command.id());
        self.ready.store(false, Ordering::Release);
        Ok(())
    }

    pub(super) fn acknowledge(
        &self,
        order_id: &str,
        client_id: &Field<String>,
        ts_ms: i64,
        remaining: Option<FixedPoint>,
    ) -> anyhow::Result<bool> {
        anyhow::ensure!(
            Some(order_id) == self.order.venue_order_id().as_ref().map(|id| id.as_str()),
            "Kalshi change acknowledgement venue identity mismatch"
        );
        anyhow::ensure!(
            matches!(client_id, Field::Missing)
                || client_id == &Field::Value(self.order.client_order_id().to_string()),
            "Kalshi change acknowledgement client identity mismatch"
        );
        let nanos = u64::try_from(ts_ms)?
            .checked_mul(NANOSECONDS_IN_MILLISECOND)
            .context("Kalshi change timestamp overflow")?;
        let remaining = remaining
            .map(|qty| reports::quantity(qty, self.definition.size_precision))
            .transpose()?;
        let ts_event = UnixNanos::from(nanos);
        let id = self.order.client_order_id();
        let mut state = self
            .state
            .lock()
            .expect("private state lock is not poisoned");

        // Record the acknowledgement whenever the pending mutation matches
        // this command; recording is coverage, not delivery, so it is not
        // gated on ordering. The old staleness check compared the venue
        // timestamp against the runner dispatch time (`pending.started`),
        // which rejected a valid ACK whenever the venue clock ran behind the
        // runner clock (#276). The only ordering that governs delivery is
        // the venue timestamp against the last emitted venue timestamp for
        // the order.
        let mut terms = None;
        let mut matched = false;
        if let Some(pending) = state
            .mutations
            .get_mut(&id)
            .filter(|pending| pending.command_id == self.command.id())
        {
            pending.acknowledgement = Some(Acknowledgement {
                timestamp: ts_event,
                remaining,
            });
            terms = pending.terms;
            matched = true;
        }

        // Detected gap (#289 regression): the ACK's remaining count
        // implies a fill the adapter has not accounted yet (the WS
        // notice is still in flight or sparse). That fill evidence is
        // only in REST, so one recovery pass is required; a clean ACK
        // whose remaining matches accounted fills needs none.
        let recovery_required = match (terms, remaining) {
            (Some((quantity, _)), Some(remaining)) => {
                state.orders.get(&id).is_some_and(|context| {
                    quantity.as_decimal() - remaining.as_decimal()
                        > context.order.filled_qty().as_decimal()
                })
            }
            _ => false,
        };

        // A definitive ACK resolves this command (#289): the pending
        // mutation no longer blocks the next change or readiness while
        // waiting for a recovery pass to cover it. A superseded
        // command's ACK leaves the newer pending mutation untouched.
        let resolve_pending = |state: &mut PrivateState| {
            if matched {
                state.mutations.remove(&id);
            }
        };

        // A Cancel ACK carries no new terms; it is itself the venue
        // confirmation, so emit OrderCanceled directly instead of
        // waiting for a recovery pass to discover it (#289).
        let Some((quantity, price)) = terms else {
            if matched
                && let Some(mut next) = state.orders.get(&id).map(|context| context.order.clone())
                && !next.is_closed()
            {
                let mut canceled = OrderCanceled::new(
                    next.trader_id(),
                    next.strategy_id(),
                    next.instrument_id(),
                    id,
                    UUID4::new(),
                    ts_event,
                    get_atomic_clock_realtime().get_time_ns(),
                    false,
                    next.venue_order_id(),
                    next.account_id(),
                    None,
                );
                canceled.causation_id = Some(self.command.id());
                let event = OrderEventAny::Canceled(canceled);
                next.apply(event.clone())?;
                self.emitter.try_send_order_event(event)?;
                let context = state.orders.get_mut(&id).expect("bound order exists");
                context.order = next;
                context.emitted_venue_ts = Some(ts_event);
            }
            resolve_pending(&mut state);
            return Ok(recovery_required);
        };

        // Deliver only a strictly newer venue version than the last emitted
        // one for the order.
        let emitted = state
            .orders
            .get(&id)
            .and_then(|context| context.emitted_venue_ts);
        if emitted.is_some_and(|emitted| ts_event <= emitted) {
            resolve_pending(&mut state);
            return Ok(recovery_required);
        }

        let Some(mut next) = state.orders.get(&id).map(|context| context.order.clone()) else {
            resolve_pending(&mut state);
            return Ok(recovery_required);
        };
        if next.quantity() == quantity && next.price() == Some(price) {
            // Terms already known: record the version, emit nothing.
            state
                .orders
                .get_mut(&id)
                .expect("bound order exists")
                .emitted_venue_ts = Some(ts_event);
            resolve_pending(&mut state);
            return Ok(recovery_required);
        }

        // The venue confirmed the amend; the strategy reads the new terms
        // now, via the standard event path, instead of after a later full
        // REST reconciliation pass. `reconciliation=false`, venue timestamp,
        // and the command as the causation.
        let mut update = OrderUpdated::new(
            next.trader_id(),
            next.strategy_id(),
            next.instrument_id(),
            id,
            quantity,
            UUID4::new(),
            ts_event,
            get_atomic_clock_realtime().get_time_ns(),
            false,
            next.venue_order_id(),
            next.account_id(),
            Some(price),
            None,
            None,
            false,
        );
        update.causation_id = Some(self.command.id());
        let event = OrderEventAny::Updated(update);
        let previous_price = next.price();
        let previous_quantity = next.quantity();
        next.apply(event.clone())?;
        self.emitter.try_send_order_event(event)?;
        // A venue-confirmed price change or quantity increase re-queues the
        // order at the back of its price level (#282). Nautilus has no queue
        // field, so record the reset explicitly alongside the standard
        // OrderUpdated; the emitted_venue_ts gate above makes it exactly
        // once per re-queue. A same-price decrease keeps queue position.
        if previous_price != Some(price) || quantity > previous_quantity {
            let previous_price = previous_price
                .map(|price| price.to_string())
                .unwrap_or_else(|| "none".to_string());
            log::info!(
                "Kalshi queue position reset client_order_id={id} venue_order_id={order_id} previous_price={previous_price} price={price} previous_quantity={previous_quantity} quantity={quantity} causation_id={} ts_event={} source=rest_ack",
                self.command.id(),
                ts_event.as_u64()
            );
        }
        let context = state.orders.get_mut(&id).expect("bound order exists");
        context.order = next;
        context.emitted_venue_ts = Some(ts_event);
        resolve_pending(&mut state);
        Ok(recovery_required)
    }

    fn check_admission(&self, state: &PrivateState) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.ws_client.connection_epoch() == Some(self.epoch),
            "Kalshi change connection generation changed before admission"
        );
        let current = state
            .orders
            .get(&self.order.client_order_id())
            .context("Kalshi change context missing")?;
        anyhow::ensure!(!current.order.is_closed(), "Kalshi order is already closed");
        anyhow::ensure!(
            !state
                .barrier
                .lock()
                .expect("settlement barrier lock")
                .is_blocked(),
            "Kalshi change is blocked by settlement authority"
        );
        Ok(())
    }

    fn prepare(&self) -> anyhow::Result<Prepared> {
        let prepared = prepare(
            &self.command,
            &self.order,
            self.shard,
            self.subaccount,
            &self.definition,
        )?;

        if let Prepared::Amend { target, request } = &prepared {
            submit::prepare(target, &self.definition, request)?;
        }

        Ok(prepared)
    }

    async fn send(
        &self,
        prepared: &Prepared,
    ) -> Result<(String, Field<String>, i64, Option<FixedPoint>), KalshiHttpError> {
        let venue_id = self
            .order
            .venue_order_id()
            .expect("preparation requires a venue identity");
        let kind = match prepared {
            Prepared::Amend { .. } => "amend",
            Prepared::Decrease { .. } => "decrease",
            Prepared::Cancel => "cancel",
        };
        let client_order_id = self.order.client_order_id();
        log::info!(
            "Kalshi mutation REST sent kind={kind} client_order_id={client_order_id} ts_ns={}",
            get_atomic_clock_realtime().get_time_ns()
        );
        let sent_at = Instant::now();
        let result = match prepared {
            Prepared::Amend { request, .. } => {
                let amendment = AmendOrderRequest {
                    ticker: request.ticker.clone(),
                    side: request.side,
                    price: request.price,
                    count: request.count,
                    exchange_index: request.exchange_index,
                    client_order_id: request.client_order_id.clone(),
                    updated_client_order_id: None,
                    expiration_time: None,
                };

                let ack = self
                    .http
                    .amend_order(venue_id.as_str(), self.subaccount, &amendment)
                    .await?;

                let remaining = match ack.remaining_count {
                    Field::Value(value) => Some(value),
                    Field::Missing | Field::Null => None,
                };

                Ok((ack.order_id, ack.client_order_id, ack.ts_ms, remaining))
            }
            Prepared::Decrease { request, .. } => {
                let ack = self
                    .http
                    .decrease_order(venue_id.as_str(), self.subaccount, request)
                    .await?;

                if ack.remaining_count.0 < Decimal::ZERO
                    || ack.remaining_count.0.normalize().scale() > 2
                {
                    return Err(KalshiHttpError::Parse(
                        "invalid decrease acknowledgement count".into(),
                    ));
                }

                Ok((
                    ack.order_id,
                    ack.client_order_id,
                    ack.ts_ms,
                    Some(ack.remaining_count),
                ))
            }
            Prepared::Cancel => {
                let query = AccountQuery {
                    subaccount: self.subaccount,
                    exchange_index: self.shard,
                };

                let ticker = self.order.instrument_id().symbol.to_string();
                let ack = self
                    .http
                    .cancel_order_for_market(venue_id.as_str(), &query, Some(&ticker))
                    .await?;

                if ack.reduced_by.0 < Decimal::ZERO || ack.reduced_by.0.normalize().scale() > 2 {
                    return Err(KalshiHttpError::Parse(
                        "invalid cancel acknowledgement count".into(),
                    ));
                }

                Ok((ack.order_id, ack.client_order_id, ack.ts_ms, None))
            }
        };
        log::info!(
            "Kalshi mutation REST received kind={kind} client_order_id={client_order_id} ts_ns={} duration_ms={}",
            get_atomic_clock_realtime().get_time_ns(),
            sent_at.elapsed().as_millis()
        );
        result
    }

    pub(super) fn reject_validation(&self, reason: &str) {
        self.resolve_failure(&format!("VALIDATION_FAILED: {reason}"), true);
    }

    pub(super) fn reject(&self, reason: &str) {
        self.resolve_failure(reason, false);
    }

    fn resolve_failure(&self, reason: &str, denied: bool) {
        if let Err(e) = self
            .state
            .lock()
            .expect("private state lock is not poisoned")
            .resolve_mutation(&self.command, &self.order, reason, denied, &self.emitter)
        {
            log::warn!("Kalshi change rejection could not be routed: {e}");
        }

        // Definitive rejection/validation needs no recovery pass (#289).
        self.restore_ready_if_idle();
    }
}

impl Drop for Mutation {
    fn drop(&mut self) {
        let unsent = self
            .state
            .lock()
            .expect("private state lock is not poisoned")
            .mutations
            .get(&self.order.client_order_id())
            .is_some_and(|pending| pending.command_id == self.command.id() && !pending.dispatched);

        if unsent {
            self.reject_validation("Kalshi change canceled before dispatch");
        }
    }
}

#[derive(Clone, Debug)]
pub(super) enum Command {
    Modify(ModifyOrder),
    Cancel(CancelOrder),
}

impl Command {
    pub(super) fn id(&self) -> UUID4 {
        match self {
            Self::Modify(cmd) => cmd.command_id,
            Self::Cancel(cmd) => cmd.command_id,
        }
    }

    pub(super) fn client_order_id(&self) -> ClientOrderId {
        match self {
            Self::Modify(cmd) => cmd.client_order_id,
            Self::Cancel(cmd) => cmd.client_order_id,
        }
    }

    pub(super) fn outcome(
        &self,
        order: &OrderAny,
        reason: &str,
        denied: bool,
        emitter: &ExecutionEventEmitter,
    ) -> OrderEventAny {
        let ts_event = order
            .events()
            .into_iter()
            .rev()
            .find(|event| {
                !matches!(
                    event,
                    OrderEventAny::PendingUpdate(_)
                        | OrderEventAny::PendingCancel(_)
                        | OrderEventAny::ModifyRejected(_)
                        | OrderEventAny::CancelRejected(_)
                )
            })
            .expect("order has an initialization event")
            .ts_event();

        self.outcome_at(order, ts_event, reason, denied, emitter)
    }

    pub(super) fn outcome_at(
        &self,
        order: &OrderAny,
        ts_event: UnixNanos,
        reason: &str,
        denied: bool,
        emitter: &ExecutionEventEmitter,
    ) -> OrderEventAny {
        let now = get_atomic_clock_realtime().get_time_ns();

        match self {
            Self::Modify(cmd) => {
                let mut event = OrderModifyRejected::new(
                    order.trader_id(),
                    order.strategy_id(),
                    order.instrument_id(),
                    order.client_order_id(),
                    reason.into(),
                    UUID4::new(),
                    ts_event,
                    now,
                    false,
                    order.venue_order_id(),
                    Some(emitter.account_id()),
                );

                event.causation_id = Some(cmd.command_id);

                if denied {
                    OrderEventAny::ModifyDenied(OrderModifyDenied {
                        trader_id: event.trader_id,
                        strategy_id: event.strategy_id,
                        instrument_id: event.instrument_id,
                        client_order_id: event.client_order_id,
                        reason: event.reason,
                        event_id: event.event_id,
                        ts_event: event.ts_event,
                        ts_init: event.ts_init,
                        venue_order_id: event.venue_order_id,
                        account_id: event.account_id,
                        causation_id: event.causation_id,
                    })
                } else {
                    OrderEventAny::ModifyRejected(event)
                }
            }
            Self::Cancel(cmd) => {
                let mut event = OrderCancelRejected::new(
                    order.trader_id(),
                    order.strategy_id(),
                    order.instrument_id(),
                    order.client_order_id(),
                    reason.into(),
                    UUID4::new(),
                    ts_event,
                    now,
                    false,
                    order.venue_order_id(),
                    Some(emitter.account_id()),
                );

                event.causation_id = Some(cmd.command_id);

                if denied {
                    OrderEventAny::CancelDenied(OrderCancelDenied {
                        trader_id: event.trader_id,
                        strategy_id: event.strategy_id,
                        instrument_id: event.instrument_id,
                        client_order_id: event.client_order_id,
                        reason: event.reason,
                        event_id: event.event_id,
                        ts_event: event.ts_event,
                        ts_init: event.ts_init,
                        venue_order_id: event.venue_order_id,
                        account_id: event.account_id,
                        causation_id: event.causation_id,
                    })
                } else {
                    OrderEventAny::CancelRejected(event)
                }
            }
        }
    }
}

#[derive(Debug)]
pub(super) struct PendingMutation {
    pub(super) command_id: UUID4,
    pub(super) started: UnixNanos,
    pub(super) dispatched: bool,
    pub(super) acknowledgement: Option<Acknowledgement>,
    pub(super) terms: Option<(Quantity, Price)>,
}

impl PendingMutation {
    pub(super) fn covered(&self, order: &OrderAny, source_ts: UnixNanos) -> bool {
        if order.is_closed() {
            return true;
        }

        let Some(ack) = &self.acknowledgement else {
            return false;
        };

        source_ts >= self.started.max(ack.timestamp)
            && ack
                .remaining
                .is_none_or(|remaining| order.leaves_qty() <= remaining)
            && self.terms.is_some_and(|(qty, price)| {
                order.price() == Some(price)
                    && (order.quantity() == qty
                        || ack.remaining.is_some() && order.quantity() >= qty)
            })
    }
}

#[derive(Debug)]
pub(super) struct Acknowledgement {
    timestamp: UnixNanos,
    remaining: Option<Quantity>,
}

enum Prepared {
    Amend {
        target: Box<OrderAny>,
        request: CreateOrderRequest,
    },
    Decrease {
        request: DecreaseOrderRequest,
        quantity: Quantity,
        price: Price,
    },
    Cancel,
}

impl Prepared {
    fn terms(&self) -> Option<(Quantity, Price)> {
        match self {
            Self::Amend { target, .. } => {
                Some((target.quantity(), target.price().expect("limit price")))
            }
            Self::Decrease {
                quantity, price, ..
            } => Some((*quantity, *price)),
            Self::Cancel => None,
        }
    }
}

fn prepare(
    command: &Command,
    order: &OrderAny,
    shard: u32,
    subaccount: u32,
    definition: &BinaryOption,
) -> anyhow::Result<Prepared> {
    anyhow::ensure!(
        order.order_type() == OrderType::Limit
            && order.venue_order_id().is_some()
            && !order.is_closed(),
        "Kalshi change requires an open venue limit order"
    );

    let Command::Modify(cmd) = command else {
        let Command::Cancel(cmd) = command else {
            unreachable!()
        };

        anyhow::ensure!(
            cmd.params.as_ref().is_none_or(|params| params.is_empty()),
            "unsupported Kalshi cancel parameters"
        );
        return Ok(Prepared::Cancel);
    };

    anyhow::ensure!(
        cmd.params.as_ref().is_none_or(|params| params.is_empty()) && cmd.trigger_price.is_none(),
        "unsupported Kalshi modification parameters"
    );
    let quantity = cmd.quantity.unwrap_or(order.quantity());
    let price = cmd
        .price
        .or(order.price())
        .context("Kalshi limit price missing")?;
    let qty = quantity.as_decimal();
    anyhow::ensure!(
        qty >= order.filled_qty().as_decimal()
            && qty.normalize().scale() <= 2
            && qty % definition.size_increment.as_decimal() == Decimal::ZERO
            && definition.max_quantity.is_none_or(|max| quantity <= max),
        "invalid Kalshi amendment quantity"
    );
    anyhow::ensure!(
        quantity != order.quantity() || Some(price) != order.price(),
        "Kalshi amendment does not change order terms"
    );

    if Some(price) == order.price() && quantity < order.quantity() {
        return Ok(Prepared::Decrease {
            request: DecreaseOrderRequest {
                exchange_index: shard,
                reduce_by: Some(FixedPoint(order.quantity().as_decimal() - qty)),
                reduce_to: None,
                market_ticker: Some(order.instrument_id().symbol.to_string()),
            },
            quantity,
            price,
        });
    }

    let mut target = order.clone();
    let now = get_atomic_clock_realtime().get_time_ns();

    let event = OrderUpdated::new(
        order.trader_id(),
        order.strategy_id(),
        order.instrument_id(),
        order.client_order_id(),
        quantity,
        UUID4::new(),
        now,
        now,
        false,
        order.venue_order_id(),
        order.account_id(),
        Some(price),
        None,
        None,
        false,
    );

    target.apply(OrderEventAny::Updated(event))?;

    let create =
        submit::request(&target, None, shard, subaccount).map_err(|reason| match reason {
            OrderDeniedReason::ValidationFailed { detail } => anyhow::anyhow!(detail),
            reason => anyhow::anyhow!(reason.to_string()),
        })?;

    Ok(Prepared::Amend {
        target: Box::new(target),
        request: create,
    })
}

#[cfg(test)]
mod tests {
    use nautilus_common::messages::ExecutionEvent;
    use nautilus_core::Params;
    use nautilus_model::{
        enums::{LiquiditySide, OrderSide, OrderStatus, TimeInForce},
        events::{OrderAccepted, OrderFilled, OrderSubmitted},
        identifiers::VenueOrderId,
        orders::builder::OrderTestBuilder,
        types::{Currency, Money},
    };
    use rstest::rstest;

    use super::*;

    #[rstest]
    #[case("filled", "invalid Kalshi amendment quantity")]
    #[case("precision", "invalid Kalshi amendment quantity")]
    #[case("maximum", "invalid Kalshi amendment quantity")]
    #[case("trigger", "unsupported Kalshi modification parameters")]
    #[case("expiry", "unsupported Kalshi modification parameters")]
    #[case("unchanged", "Kalshi amendment does not change order terms")]
    #[case("remaining", "")]
    #[case("price", "invalid exact Kalshi quantity or price")]
    fn local_modification_boundaries(#[case] mode: &str, #[case] reason: &str) {
        let fixture: serde_json::Value =
            serde_json::from_str(include_str!("../../test_data/instruments.json")).unwrap();
        let market =
            serde_json::from_value(fixture["definitions"]["live"]["market"].clone()).unwrap();
        let event =
            serde_json::from_value(fixture["definitions"]["live"]["event"].clone()).unwrap();
        let mut definition =
            crate::http::parse::parse_instrument(&market, &event, UnixNanos::from(1)).unwrap();
        definition.max_quantity = Some(Quantity::from("2.00"));
        let mut order = OrderTestBuilder::new(OrderType::Limit)
            .instrument_id(definition.id)
            .quantity(Quantity::from("2.00"))
            .price(Price::from("0.600000"))
            .time_in_force(TimeInForce::Gtc)
            .build();
        order
            .apply(OrderEventAny::Accepted(OrderAccepted::new(
                order.trader_id(),
                order.strategy_id(),
                order.instrument_id(),
                order.client_order_id(),
                VenueOrderId::from("venue-order"),
                "KALSHI-007".into(),
                UUID4::new(),
                UnixNanos::from(2),
                UnixNanos::from(2),
                false,
            )))
            .unwrap();
        order
            .apply(OrderEventAny::Filled(OrderFilled::new(
                order.trader_id(),
                order.strategy_id(),
                order.instrument_id(),
                order.client_order_id(),
                VenueOrderId::from("venue-order"),
                "KALSHI-007".into(),
                "fill-a".into(),
                OrderSide::Buy,
                OrderType::Limit,
                Quantity::from("0.25"),
                Price::from("0.600000"),
                Currency::USD(),
                LiquiditySide::Taker,
                UUID4::new(),
                UnixNanos::from(3),
                UnixNanos::from(3),
                false,
                None,
                Some(Money::zero(Currency::USD())),
                None,
            )))
            .unwrap();

        let mut command = ModifyOrder::new(
            order.trader_id(),
            None,
            order.strategy_id(),
            order.instrument_id(),
            order.client_order_id(),
            order.venue_order_id(),
            None,
            None,
            None,
            UUID4::new(),
            UnixNanos::from(4),
            None,
            None,
        );

        match mode {
            "filled" => command.quantity = Some(Quantity::from("0.24")),
            "precision" => command.quantity = Some(Quantity::from("0.251")),
            "maximum" => command.quantity = Some(Quantity::from("2.01")),
            "trigger" => command.trigger_price = Some(Price::from("0.500000")),
            "expiry" => {
                command.params = Some(Params::new([("expiration_time".into(), 0.into())].into()));
            }
            "remaining" => command.quantity = Some(Quantity::from("0.50")),
            "price" => command.price = Some(Price::from("0.000000")),
            "unchanged" => {}
            _ => unreachable!(),
        }

        let result = prepare(&Command::Modify(command), &order, 3, 0, &definition);

        if reason.is_empty() {
            let Ok(Prepared::Decrease {
                request,
                quantity,
                price,
            }) = result
            else {
                panic!("expected an exact decrease")
            };

            assert_eq!(request.reduce_by, Some(FixedPoint(Decimal::new(150, 2))));
            assert_eq!(request.reduce_to, None);
            assert_eq!(
                request.market_ticker.as_deref(),
                Some(definition.id.symbol.as_str())
            );
            assert_eq!(request.exchange_index, 3);
            assert_eq!(quantity, Quantity::from("0.50"));
            assert_eq!(price, Price::from("0.600000"));
        } else {
            assert_eq!(result.err().unwrap().to_string(), reason);
        }
    }

    #[rstest]
    #[case(None, 200, "1.00", Some("1.00"), "0.600000", false)]
    #[case(Some(150), 149, "1.00", Some("1.00"), "0.600000", false)]
    #[case(Some(150), 150, "1.50", Some("0.00"), "0.600000", false)]
    #[case(Some(150), 150, "1.00", Some("1.00"), "0.600000", true)]
    #[case(Some(150), 149, "0.50", Some("0.50"), "0.600000", false)]
    #[case(None, 100, "0.50", Some("0.50"), "0.600000", false)]
    #[case(None, 99, "0.50", Some("0.50"), "0.600000", false)]
    #[case(Some(150), 150, "1.00", Some("1.00"), "0.500000", false)]
    #[case(Some(150), 149, "0.50", None, "0.600000", false)]
    #[case(Some(150), 150, "0.50", None, "0.600000", true)]
    #[case(Some(150), 150, "1.00", None, "0.600000", false)]
    #[case(Some(150), 150, "0.50", Some("0.00"), "0.600000", false)]
    fn partial_terms_need_acknowledgement_and_fresh_progress(
        #[case] acknowledged: Option<u64>,
        #[case] timestamp: u64,
        #[case] qty: &str,
        #[case] remaining: Option<&str>,
        #[case] price: &str,
        #[case] expected: bool,
    ) {
        let result = OrderTestBuilder::new(OrderType::Limit)
            .instrument_id("TEST.KALSHI".into())
            .quantity(Quantity::from(qty))
            .price(Price::from(price))
            .build();

        let pending = PendingMutation {
            command_id: UUID4::new(),
            started: UnixNanos::from(100),
            dispatched: true,
            acknowledgement: acknowledged.map(|ts| Acknowledgement {
                timestamp: UnixNanos::from(ts),
                remaining: remaining.map(Quantity::from),
            }),
            terms: Some((Quantity::from("0.50"), Price::from("0.600000"))),
        };

        assert_eq!(
            pending.covered(&result, UnixNanos::from(timestamp)),
            expected
        );
    }

    #[tokio::test]
    async fn change_canceled_before_dispatch_is_denied_without_a_write() {
        let (mut submission, mut output, _) = submit::tests::pending();
        let order = &mut submission.order;

        let submitted = OrderSubmitted::new(
            order.trader_id(),
            order.strategy_id(),
            order.instrument_id(),
            order.client_order_id(),
            "KALSHI-007".into(),
            UUID4::new(),
            UnixNanos::from(1),
            UnixNanos::from(1),
        );

        order.apply(OrderEventAny::Submitted(submitted)).unwrap();

        let accepted = OrderAccepted::new(
            order.trader_id(),
            order.strategy_id(),
            order.instrument_id(),
            order.client_order_id(),
            VenueOrderId::from("venue-order"),
            "KALSHI-007".into(),
            UUID4::new(),
            UnixNanos::from(2),
            UnixNanos::from(2),
            false,
        );

        order.apply(OrderEventAny::Accepted(accepted)).unwrap();
        let order = submission.order.clone();
        let id = order.client_order_id();

        let command = ModifyOrder::new(
            order.trader_id(),
            None,
            order.strategy_id(),
            order.instrument_id(),
            id,
            order.venue_order_id(),
            None,
            Some(Price::from("0.500000")),
            None,
            UUID4::new(),
            UnixNanos::from(3),
            None,
            None,
        );

        {
            let mut state = submission.state.lock().unwrap();
            state.restore(order.clone());
            state.mutations.insert(
                id,
                PendingMutation {
                    command_id: command.command_id,
                    started: UnixNanos::from(3),
                    dispatched: false,
                    acknowledgement: None,
                    terms: None,
                },
            );
        }

        let (refresh, _refreshes) = tokio::sync::mpsc::unbounded_channel();
        let cancellation = CancellationToken::new();
        cancellation.cancel();

        let mutation = Mutation {
            command: Command::Modify(command),
            order: order.clone(),
            definition: submission.definition.clone(),
            shard: 3,
            subaccount: 0,
            http: submission.http.clone(),
            state: Arc::clone(&submission.state),
            emitter: submission.emitter.clone(),
            ready: Arc::clone(&submission.ready),
            ws_client: submission.ws_client.clone(),
            epoch: (0, 0),
            deadline: Instant::now() + ADMISSION_TIMEOUT,
            refresh,
            cancellation,
        };

        mutation.run().await;

        let Ok(ExecutionEvent::Order(OrderEventAny::ModifyDenied(denied))) = output.try_recv()
        else {
            panic!("expected ModifyDenied");
        };

        assert_eq!(denied.client_order_id, id);
        assert_eq!(denied.venue_order_id, order.venue_order_id());
        assert_eq!(
            denied.reason.as_str(),
            "VALIDATION_FAILED: Kalshi change canceled before dispatch"
        );
        assert!(output.try_recv().is_err());
        let state = submission.state.lock().unwrap();
        assert_eq!(state.orders[&id].order.status(), OrderStatus::Accepted);
        assert!(state.mutations.is_empty());
    }

    // NEW SPEC TESTS — direct OrderUpdated delivery from the REST amend acknowledgement (#276).
    // The acknowledgement is validated and recorded privately today; no OrderUpdated
    // is emitted and a venue timestamp behind the runner dispatch is rejected as
    // "stale". These tests pin the required behavior: a valid clock-skewed ACK is
    // accepted (venue time is compared only against the last emitted venue time,
    // never against the runner wall clock) and the ACK emits an OrderUpdated with
    // its own command causation immediately.

    fn ack_mutation(
        started: UnixNanos,
    ) -> (
        Mutation,
        tokio::sync::mpsc::UnboundedReceiver<ExecutionEvent>,
        UUID4,
    ) {
        let (mut submission, output, _) = submit::tests::pending();
        let order = &mut submission.order;

        let submitted = OrderSubmitted::new(
            order.trader_id(),
            order.strategy_id(),
            order.instrument_id(),
            order.client_order_id(),
            "KALSHI-007".into(),
            UUID4::new(),
            UnixNanos::from(1),
            UnixNanos::from(1),
        );
        order.apply(OrderEventAny::Submitted(submitted)).unwrap();

        let accepted = OrderAccepted::new(
            order.trader_id(),
            order.strategy_id(),
            order.instrument_id(),
            order.client_order_id(),
            VenueOrderId::from("venue-order"),
            "KALSHI-007".into(),
            UUID4::new(),
            UnixNanos::from(2),
            UnixNanos::from(2),
            false,
        );
        order.apply(OrderEventAny::Accepted(accepted)).unwrap();
        let order = submission.order.clone();
        let id = order.client_order_id();

        let command = ModifyOrder::new(
            order.trader_id(),
            None,
            order.strategy_id(),
            order.instrument_id(),
            id,
            order.venue_order_id(),
            None,
            Some(Price::from("0.500000")),
            None,
            UUID4::new(),
            UnixNanos::from(3),
            None,
            None,
        );
        let command_id = command.command_id;

        {
            let mut state = submission.state.lock().unwrap();
            state.restore(order.clone());
            state.mutations.insert(
                id,
                PendingMutation {
                    command_id,
                    started,
                    dispatched: true,
                    acknowledgement: None,
                    terms: Some((Quantity::from("1.25"), Price::from("0.500000"))),
                },
            );
        }

        let (refresh, _) = tokio::sync::mpsc::unbounded_channel();
        let mutation = Mutation {
            command: Command::Modify(command),
            order: order.clone(),
            definition: submission.definition.clone(),
            shard: 3,
            subaccount: 0,
            http: submission.http.clone(),
            state: Arc::clone(&submission.state),
            emitter: submission.emitter.clone(),
            ready: Arc::clone(&submission.ready),
            ws_client: submission.ws_client.clone(),
            epoch: (0, 0),
            deadline: Instant::now() + ADMISSION_TIMEOUT,
            refresh,
            cancellation: CancellationToken::new(),
        };

        (mutation, output, command_id)
    }

    #[rstest]
    fn direct_276_clock_skewed_ack_accepted() {
        // Probe 4: runner dispatch stamped 1010 ms, last emitted venue version
        // 999 ms, ACK venue time 1000 ms. The venue clock runs ~10 ms behind
        // the runner; the ACK must be accepted, not rejected as stale.
        let (mutation, _output, _command_id) = ack_mutation(UnixNanos::from(1_010_000_000));
        let result = mutation.acknowledge(
            "venue-order",
            &Field::Value("drop-before-send".to_string()),
            1000,
            None,
        );
        assert!(
            result.is_ok(),
            "a valid ACK behind the runner wall clock must not be rejected as stale: {result:?}"
        );
    }

    #[rstest]
    fn direct_276_ack_emits_update_with_causation() {
        let (mutation, mut output, command_id) = ack_mutation(UnixNanos::from(999_000_000));
        mutation
            .acknowledge(
                "venue-order",
                &Field::Value("drop-before-send".to_string()),
                1000,
                None,
            )
            .unwrap();

        let ExecutionEvent::Order(OrderEventAny::Updated(event)) = output.try_recv().unwrap()
        else {
            panic!("the amend acknowledgement must emit an OrderUpdated immediately");
        };
        assert_eq!(event.ts_event, UnixNanos::from(1_000_000_000));
        assert!(
            !event.reconciliation,
            "a direct ACK update is not a reconciliation"
        );
        assert_eq!(event.causation_id, Some(command_id));
        assert_eq!(event.price, Some(Price::from("0.500000")));
        assert_eq!(event.quantity, Quantity::from("1.25"));
        assert_eq!(
            event.venue_order_id,
            Some(VenueOrderId::from("venue-order"))
        );
        assert!(
            output.try_recv().is_err(),
            "exactly one update per acknowledgement"
        );
    }

    // #278: mutation REST timing must be readable from INFO logs. Today
    // `Mutation::send` logs nothing on success, so the amend/cancel
    // round-trip cannot be measured from a live window's logs.
    #[allow(
        dead_code,
        reason = "shared key fixtures also serve authentication tests"
    )]
    mod keys_278 {
        include!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/integration/keys.rs"
        ));
    }

    async fn mutation_fixture_http(
        client_id: &str,
    ) -> (KalshiHttpClient, tokio::task::JoinHandle<()>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let mut fixtures: serde_json::Value =
            serde_json::from_str(include_str!("../../test_data/rest_responses.json")).unwrap();
        fixtures["amend"]["order_id"] = "venue-order".into();
        fixtures["amend"]["client_order_id"] = client_id.into();
        fixtures["cancel"]["order_id"] = "venue-order".into();
        fixtures["cancel"]["client_order_id"] = client_id.into();
        let server = crate::common::test_support::serve_json(listener, move |target| {
            let route = target.split('?').next().unwrap();
            match route {
                "/account/limits" => fixtures["limits"].clone(),
                "/account/endpoint_costs" => fixtures["costs"].clone(),
                _ if route.ends_with("/amend") => fixtures["amend"].clone(),
                _ => fixtures["cancel"].clone(),
            }
        });
        let transport = crate::config::KalshiDataClientConfig {
            api_key_id: Some("logging-278-test".into()),
            private_key: Some(keys_278::rsa_pkcs8().into()),
            base_url_http: Some(format!("http://{address}").into()),
            ..Default::default()
        };
        (
            KalshiHttpClient::new_authenticated(&transport).unwrap(),
            server,
        )
    }

    #[tokio::test]
    async fn logging_278_amend_rest_sent_and_received_are_logged() {
        use crate::http::models::{BookSide, SelfTradePrevention, TimeInForce as VenueTimeInForce};

        let _guard = crate::common::test_support::log_test_guard().await;
        let client_id = "logging-278-amend";
        let (mut mutation, _output, _command_id) = ack_mutation(UnixNanos::from(999_000_000));
        let (http, server) = mutation_fixture_http(client_id).await;
        mutation.http = http;
        let prepared = Prepared::Amend {
            target: Box::new(mutation.order.clone()),
            request: CreateOrderRequest {
                ticker: mutation.definition.id.symbol.to_string(),
                side: BookSide::Bid,
                count: FixedPoint(Decimal::new(125, 2)),
                price: FixedPoint(Decimal::new(50, 2)),
                time_in_force: VenueTimeInForce::GoodTillCanceled,
                self_trade_prevention_type: SelfTradePrevention::TakerAtCross,
                subaccount: 0,
                exchange_index: 3,
                client_order_id: Some(client_id.into()),
                expiration_time: None,
                post_only: Some(true),
                cancel_order_on_pause: None,
                reduce_only: None,
            },
        };
        let mark = crate::common::test_support::log_mark();
        let result = mutation.send(&prepared).await.unwrap();
        server.abort();
        assert_eq!(result.0, "venue-order");
        crate::common::test_support::assert_mutation_rest_logs(
            &crate::common::test_support::logs_since(mark),
            "amend",
            &[client_id, "drop-before-send"],
        );
    }

    #[tokio::test]
    async fn logging_278_cancel_rest_sent_and_received_are_logged() {
        let _guard = crate::common::test_support::log_test_guard().await;
        let client_id = "logging-278-cancel";
        let (mut mutation, _output, _command_id) = ack_mutation(UnixNanos::from(999_000_000));
        let (http, server) = mutation_fixture_http(client_id).await;
        mutation.http = http;
        let mark = crate::common::test_support::log_mark();
        let result = mutation.send(&Prepared::Cancel).await.unwrap();
        server.abort();
        assert_eq!(result.0, "venue-order");
        crate::common::test_support::assert_mutation_rest_logs(
            &crate::common::test_support::logs_since(mark),
            "cancel",
            &[client_id, "drop-before-send"],
        );
    }

    // NEW SPEC TESTS — queue-position reset signal on in-place amend (#282).
    // A confirmed price amend re-queues the order at the back of its price
    // level, but nothing records or surfaces that loss: the OrderUpdated
    // carries only the new terms, with no queue field anywhere in the
    // Nautilus model. These tests pin the smallest explicit signal: one
    // INFO record per venue-confirmed re-queue, emitted with the standard
    // OrderUpdated delivery, naming the order, the previous and new terms,
    // and the amend command causation. No record on a failed confirmation,
    // none for a same-price decrease (which keeps queue position), and a
    // duplicate acknowledgement must not duplicate the record.

    #[tokio::test]
    async fn queue_282_rest_ack_price_amend_logs_queue_reset() {
        let _guard = crate::common::test_support::log_test_guard().await;
        let (mutation, mut output, command_id) = ack_mutation(UnixNanos::from(999_000_000));
        let mark = crate::common::test_support::log_mark();
        mutation
            .acknowledge(
                "venue-order",
                &Field::Value("drop-before-send".to_string()),
                1000,
                None,
            )
            .unwrap();

        // The standard event path still delivers the confirmed terms (#276).
        let ExecutionEvent::Order(OrderEventAny::Updated(event)) = output.try_recv().unwrap()
        else {
            panic!("the amend acknowledgement must emit an OrderUpdated immediately");
        };
        assert_eq!(event.price, Some(Price::from("0.500000")));
        assert_eq!(event.causation_id, Some(command_id));

        let causation = format!("causation_id={command_id}");
        let lines = crate::common::test_support::queue_reset_lines(
            &crate::common::test_support::logs_since(mark),
            &["client_order_id=drop-before-send", &causation],
        );
        assert_eq!(
            lines.len(),
            1,
            "a confirmed price amend must log exactly one queue reset: {lines:?}"
        );
        let line = &lines[0];
        assert!(line.contains("venue_order_id=venue-order"), "{line}");
        assert!(line.contains("previous_price=0.6"), "{line}");
        assert!(line.contains("price=0.5"), "{line}");
        assert!(line.contains("source=rest_ack"), "{line}");
    }

    #[tokio::test]
    async fn queue_282_duplicate_ack_logs_one_queue_reset() {
        let _guard = crate::common::test_support::log_test_guard().await;
        let (mutation, mut output, command_id) = ack_mutation(UnixNanos::from(999_000_000));
        let mark = crate::common::test_support::log_mark();
        for _ in 0..2 {
            mutation
                .acknowledge(
                    "venue-order",
                    &Field::Value("drop-before-send".to_string()),
                    1000,
                    None,
                )
                .unwrap();
        }

        let mut updates = 0;
        while let Ok(ExecutionEvent::Order(OrderEventAny::Updated(_))) = output.try_recv() {
            updates += 1;
        }
        assert_eq!(updates, 1, "a duplicate ACK must not re-emit the update");

        let causation = format!("causation_id={command_id}");
        let lines = crate::common::test_support::queue_reset_lines(
            &crate::common::test_support::logs_since(mark),
            &["client_order_id=drop-before-send", &causation],
        );
        assert_eq!(
            lines.len(),
            1,
            "a duplicate ACK must not duplicate the queue reset record: {lines:?}"
        );
    }

    #[tokio::test]
    async fn queue_282_failed_ack_logs_no_queue_reset() {
        let _guard = crate::common::test_support::log_test_guard().await;
        let (mutation, mut output, command_id) = ack_mutation(UnixNanos::from(999_000_000));
        let mark = crate::common::test_support::log_mark();
        // Venue confirmation for a different order: the amend is not
        // confirmed, so no re-queue may be signalled.
        let result = mutation.acknowledge(
            "someone-elses-order",
            &Field::Value("drop-before-send".to_string()),
            1000,
            None,
        );
        assert!(result.is_err(), "a mismatched ACK must not be accepted");
        assert!(output.try_recv().is_err(), "no update without confirmation");

        let causation = format!("causation_id={command_id}");
        let lines = crate::common::test_support::queue_reset_lines(
            &crate::common::test_support::logs_since(mark),
            &[&causation],
        );
        assert!(
            lines.is_empty(),
            "no queue reset record before venue confirmation: {lines:?}"
        );
    }

    #[tokio::test]
    async fn queue_282_decrease_same_price_logs_no_queue_reset() {
        let _guard = crate::common::test_support::log_test_guard().await;
        let (mutation, mut output, command_id) = ack_mutation(UnixNanos::from(999_000_000));
        // Same price, smaller quantity: a decrease keeps queue position.
        {
            let id = mutation.order.client_order_id();
            let mut state = mutation.state.lock().unwrap();
            state.mutations.get_mut(&id).unwrap().terms =
                Some((Quantity::from("0.50"), Price::from("0.600000")));
        }
        let mark = crate::common::test_support::log_mark();
        mutation
            .acknowledge(
                "venue-order",
                &Field::Value("drop-before-send".to_string()),
                1000,
                None,
            )
            .unwrap();

        let ExecutionEvent::Order(OrderEventAny::Updated(event)) = output.try_recv().unwrap()
        else {
            panic!("the decrease acknowledgement must emit an OrderUpdated");
        };
        assert_eq!(event.quantity, Quantity::from("0.50"));
        assert_eq!(event.price, Some(Price::from("0.600000")));

        let causation = format!("causation_id={command_id}");
        let lines = crate::common::test_support::queue_reset_lines(
            &crate::common::test_support::logs_since(mark),
            &[&causation],
        );
        assert!(
            lines.is_empty(),
            "a same-price decrease keeps queue position and must not log a reset: {lines:?}"
        );
    }

    #[rstest]
    fn ack_before_sparse_fill_289_regression_requires_recovery() {
        // Amend ACK arrives before the fill notice: remaining 1.00 of
        // 1.25 implies 0.25 filled, none accounted yet. The ACK is
        // definitive for the amend but the fill is a detected gap, so
        // one recovery pass must run to deliver it from REST.
        let (mutation, mut output, _command_id) = ack_mutation(UnixNanos::from(999_000_000));
        let recovery_required = mutation
            .acknowledge(
                "venue-order",
                &Field::Value("drop-before-send".to_string()),
                1000,
                Some(FixedPoint(Decimal::ONE)),
            )
            .unwrap();
        assert!(
            recovery_required,
            "ACK implying an unaccounted fill must require recovery"
        );
        assert!(matches!(
            output.try_recv(),
            Ok(ExecutionEvent::Order(OrderEventAny::Updated(_)))
        ));
    }

    #[rstest]
    fn clean_ack_289_regression_needs_no_recovery() {
        // Remaining equals the full amended quantity: no fill implied,
        // no recovery pass (#289 acceptance preserved).
        let (mutation, _output, _command_id) = ack_mutation(UnixNanos::from(999_000_000));
        let recovery_required = mutation
            .acknowledge(
                "venue-order",
                &Field::Value("drop-before-send".to_string()),
                1000,
                Some(FixedPoint(Decimal::new(125, 2))),
            )
            .unwrap();
        assert!(!recovery_required);
    }

    #[rstest]
    fn cancel_ack_289_regression_emits_canceled() {
        let (mut mutation, mut output, _command_id) = ack_mutation(UnixNanos::from(999_000_000));
        let order = mutation.order.clone();
        let id = order.client_order_id();
        let cancel = CancelOrder::new(
            order.trader_id(),
            None,
            order.strategy_id(),
            order.instrument_id(),
            id,
            order.venue_order_id(),
            UUID4::new(),
            UnixNanos::from(3),
            None,
            None,
        );
        let command_id = cancel.command_id;
        mutation.command = Command::Cancel(cancel);
        {
            let mut state = mutation.state.lock().unwrap();
            let pending = state.mutations.get_mut(&id).unwrap();
            pending.command_id = command_id;
            pending.terms = None;
        }
        let recovery_required = mutation
            .acknowledge(
                "venue-order",
                &Field::Value("drop-before-send".to_string()),
                1000,
                None,
            )
            .unwrap();
        assert!(!recovery_required);
        let ExecutionEvent::Order(OrderEventAny::Canceled(event)) = output.try_recv().unwrap()
        else {
            panic!("a definitive cancel ACK must emit OrderCanceled immediately");
        };
        assert_eq!(event.causation_id, Some(command_id));
        assert!(mutation.state.lock().unwrap().orders[&id].order.is_closed());
    }

    #[tokio::test]
    async fn fill_latency_289_definitive_amend_ack_no_recovery_ready_restored() {
        use futures_util::StreamExt;

        let (mut mutation, mut output, _command_id) = ack_mutation(UnixNanos::from(999_000_000));
        let (http, server) = mutation_fixture_http("drop-before-send").await;
        mutation.http = http;
        let (refresh, mut refresh_rx) = tokio::sync::mpsc::unbounded_channel();
        mutation.refresh = refresh;
        let ws_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let ws_address = ws_listener.local_addr().unwrap();
        let peer = nautilus_common::live::dst::task::spawn(async move {
            let (socket, _) = ws_listener.accept().await.unwrap();
            let mut websocket = tokio_tungstenite::accept_async(socket).await.unwrap();
            while websocket.next().await.is_some() {}
        });
        let transport = crate::config::KalshiDataClientConfig {
            api_key_id: Some("fill-latency-289-test".into()),
            private_key: Some(keys_278::rsa_pkcs8().into()),
            base_url_ws: Some(format!("ws://{ws_address}/ws").into()),
            ..Default::default()
        };
        let (socket, _events) = KalshiWebSocketClient::new(transport).unwrap();
        socket.connect().await.unwrap();
        mutation.epoch = socket.connection_epoch().unwrap();
        mutation.ws_client = socket.clone();
        mutation.state.lock().unwrap().epoch = Some(mutation.epoch);
        mutation.ready.store(true, Ordering::Release);
        let state = Arc::clone(&mutation.state);
        let ready = Arc::clone(&mutation.ready);

        mutation.run().await;
        server.abort();
        peer.abort();

        assert!(
            refresh_rx.try_recv().is_err(),
            "a definitive amend ACK must not start a recovery pass (#289)"
        );
        assert!(ready.load(Ordering::Acquire));
        assert!(state.lock().unwrap().mutations.is_empty());
        assert!(matches!(
            output.try_recv(),
            Ok(ExecutionEvent::Order(OrderEventAny::Updated(_)))
        ));
        let _ = socket.stop().await;
    }
}
