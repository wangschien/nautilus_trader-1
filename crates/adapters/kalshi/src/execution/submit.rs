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

use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, Ordering},
};

use anyhow::Context;
use nautilus_core::{Params, UUID4, UnixNanos};
use nautilus_live::{ExecutionEventEmitter, execution::failure::CommandFailure};
use nautilus_model::{
    enums::{OrderSide, OrderStatus, OrderType, TimeInForce},
    events::OrderDeniedReason,
    identifiers::{ClientOrderId, VenueOrderId},
    instruments::BinaryOption,
    orders::{Order, OrderAny},
};
use nautilus_network::dst::time::Instant;
use rust_decimal::Decimal;
use tokio_util::sync::CancellationToken;

use super::{account, context::PrivateState, stream::PrivateStreamCommand};
use crate::{
    common::parse::KalshiPriceGrid,
    http::{
        client::KalshiHttpClient,
        error::KalshiHttpError,
        models::{
            BookSide, CreateOrderResponse, Field, FixedPoint, PriceRange, SelfTradePrevention,
            TimeInForce as VenueTimeInForce, VenueError,
        },
        query::CreateOrderRequest,
    },
    websocket::client::KalshiWebSocketClient,
};

const KALSHI_SUPPORTED_ORDER_TYPES: &[OrderType] = &[OrderType::Limit];
pub(super) const SESSION_PARAM: &str = "kalshi_session";
pub(super) const SESSION_NOT_READY: &str = "Kalshi submission requires current-session readiness";
pub(super) const SESSION_NOT_SENT: &str =
    "VALIDATION_FAILED: Kalshi submission requires current-session readiness";

pub(super) struct Submission {
    pub(super) order: OrderAny,
    pub(super) position_qty: Option<Decimal>,
    pub(super) definition: BinaryOption,
    pub(super) request: CreateOrderRequest,
    pub(super) http: KalshiHttpClient,
    pub(super) state: Arc<Mutex<PrivateState>>,
    pub(super) emitter: ExecutionEventEmitter,
    pub(super) ready: Arc<AtomicBool>,
    pub(super) ws_client: KalshiWebSocketClient,
    pub(super) epoch: (u64, u64),
    pub(super) refresh: tokio::sync::mpsc::UnboundedSender<PrivateStreamCommand>,
    pub(super) session: String,
    pub(super) session_bound: bool,
    pub(super) cancellation: CancellationToken,
}

impl Submission {
    pub(super) async fn run(mut self) {
        let state = Arc::clone(&self.state);
        let admission = (|| {
            anyhow::ensure!(
                !self.cancellation.is_cancelled(),
                self.cancellation_reason()
            );
            let hold = prepare(&self.order, &self.definition, &self.request)?;
            let mut state = state.lock().expect("private state lock is not poisoned");
            self.admit(&mut state, hold)
        })();

        if let Err(e) = admission {
            let reason = OrderDeniedReason::ValidationFailed {
                detail: e.to_string(),
            };

            self.deny(&reason.to_string());
            return;
        }

        let guard = (self.session_bound || self.order.is_reduce_only()).then(|| {
            SubmissionDispatch::Single {
                session: self.session.clone(),
                ready: Arc::clone(&self.ready),
                session_bound: self.session_bound,
                reduction: self
                    .order
                    .is_reduce_only()
                    .then(|| (self.order.client_order_id(), self.position_qty)),
            }
        });
        self.http = transport(
            &self.http,
            &self.state,
            &self.ws_client,
            &self.cancellation,
            Some(self.epoch),
            guard,
        );
        let client_order_id = self.order.client_order_id();
        log::info!(
            "Kalshi mutation REST sent kind=submit client_order_id={client_order_id} ts_ns={}",
            nautilus_core::time::get_atomic_clock_realtime().get_time_ns()
        );
        let sent_at = Instant::now();
        let result = self.http.submit_order(&self.request).await;
        log::info!(
            "Kalshi mutation REST received kind=submit client_order_id={client_order_id} ts_ns={} duration_ms={}",
            nautilus_core::time::get_atomic_clock_realtime().get_time_ns(),
            sent_at.elapsed().as_millis()
        );

        self.resolve(result);
    }

    pub(super) fn admit(&mut self, state: &mut PrivateState, hold: Decimal) -> anyhow::Result<()> {
        let epoch = self.ws_client.connection_epoch();
        anyhow::ensure!(
            !self.session_bound
                || epoch == Some(self.epoch)
                    && session_ready(state, &self.ready, &self.session, epoch),
            SESSION_NOT_READY
        );
        anyhow::ensure!(
            epoch == Some(self.epoch),
            "Kalshi submission requires an active execution connection"
        );
        anyhow::ensure!(
            !state
                .barrier
                .lock()
                .expect("settlement barrier lock")
                .is_blocked(),
            "Kalshi submission is blocked by settlement authority"
        );
        // Reduce-only capacity reads recovered positions and the cached strategy position
        anyhow::ensure!(
            !self.order.is_reduce_only()
                || self.ready.load(Ordering::Acquire)
                    && state.session == self.session
                    && state.epoch == Some(self.epoch)
                    && (state.uncertain_quotes.is_empty() || state.mutations.is_empty()),
            SESSION_NOT_READY
        );
        expiry(
            &self.order,
            nautilus_core::time::get_atomic_clock_realtime().get_time_ns(),
        )?;
        state.submit(&mut self.order, hold, self.position_qty, &self.emitter)
    }

    fn cancellation_reason(&self) -> &'static str {
        if self.session_bound {
            let state = self
                .state
                .lock()
                .expect("private state lock is not poisoned");
            let epoch = self.ws_client.connection_epoch();
            if epoch != Some(self.epoch)
                || !session_ready(&state, &self.ready, &self.session, epoch)
            {
                return SESSION_NOT_READY;
            }
        }

        "Kalshi submission canceled before dispatch"
    }

    pub(super) fn resolve(&self, result: Result<CreateOrderResponse, KalshiHttpError>) -> bool {
        self.resolve_outcome(result, true).0
    }

    /// Returns `(resolved, recovery_required)`. Only ambiguous outcomes
    /// and ACKs reporting unaccounted fills require a recovery pass; a
    /// definitive ACK/rejection/not-sent outcome while the WS is healthy
    /// requests no Refresh (#289). Batch callers aggregate the second
    /// flag and send at most one Refresh themselves.
    pub(super) fn resolve_outcome(
        &self,
        result: Result<CreateOrderResponse, KalshiHttpError>,
        send_refresh: bool,
    ) -> (bool, bool) {
        if let Err(e) = &result
            && is_headered_429(e)
        {
            // A definitive (Retry-After) 429 rejection releases the hold at
            // once; skip the immediate recovery refresh for this response.
            // A headerless 429 stays ambiguous and goes through recovery.
            self.reject("rate limited (HTTP 429)", false);
            return (true, false);
        }

        self.apply_outcome(result, send_refresh)
    }

    fn apply_outcome(
        &self,
        result: Result<CreateOrderResponse, KalshiHttpError>,
        send_refresh: bool,
    ) -> (bool, bool) {
        let reason = result.as_ref().err().map(|e| match e {
            KalshiHttpError::Canceled { dispatched: false }
                if self.cancellation_reason() == SESSION_NOT_READY =>
            {
                SESSION_NOT_SENT.into()
            }
            _ => rejection_reason(e),
        });
        let transient = result.as_ref().is_err_and(KalshiHttpError::is_retryable);

        let (outcome, due_post_only) = match result {
            Ok(ack) => (
                self.acknowledge(&ack)
                    .map_err(|e| CommandFailure::ambiguous(e.to_string())),
                false,
            ),
            Err(e) => {
                let due_post_only = post_only_rejection(&e);
                (Err(classify_failure(&e)), due_post_only)
            }
        };

        let resolved = !matches!(&outcome, Err(CommandFailure::Ambiguous(_)));
        let uncovered_fill = matches!(&outcome, Ok(true));
        let recovery_required = !resolved || uncovered_fill;
        if uncovered_fill {
            self.ready.store(false, Ordering::Release);
        }

        if let Err(failure) = outcome {
            match failure {
                CommandFailure::NotSent(_) | CommandFailure::VenueRejected(_) => {
                    self.reject(reason.as_deref().unwrap_or("Order rejected"), due_post_only);
                }
                CommandFailure::Ambiguous(reason) => {
                    if !transient || !self.retain_uncertain_quote() {
                        self.invalidate();
                    }
                    log::warn!("Kalshi submission requires recovery: {reason}");
                }
            }
        }

        if recovery_required
            && send_refresh
            && !self.cancellation.is_cancelled()
            && self.refresh.send(PrivateStreamCommand::Refresh).is_err()
        {
            log::warn!("Kalshi submission recovery stopped");
        }

        (resolved, recovery_required)
    }

    fn retain_uncertain_quote(&self) -> bool {
        if self.order.is_reduce_only() || self.cancellation.is_cancelled() {
            return false;
        }

        let mut state = self
            .state
            .lock()
            .expect("private state lock is not poisoned");
        let id = self.order.client_order_id();

        // Every possible fill is still covered by this order's original leaves and reservation
        let retain = self.ready.load(Ordering::Acquire)
            && state.session == self.session
            && state.epoch == Some(self.epoch)
            && self.ws_client.connection_epoch() == Some(self.epoch)
            && !state.reports_admitted
            && state.mutations.is_empty()
            && !state
                .barrier
                .lock()
                .expect("settlement barrier lock")
                .is_blocked()
            && state.ledger.has_client(id)
            && state.orders.get(&id).is_some_and(|current| {
                current.order.status() == OrderStatus::Submitted
                    && current.order.ts_last() == self.order.ts_last()
                    && current.order.quantity() == self.order.quantity()
            });

        if retain {
            state.uncertain_quotes.insert(id);
        }
        retain
    }

    pub(super) fn invalidate(&self) {
        self.ready.store(false, Ordering::Release);
        self.state
            .lock()
            .expect("private state lock is not poisoned")
            .invalidate();
    }

    pub(super) fn reject(&self, reason: &str, due_post_only: bool) {
        let result = self
            .state
            .lock()
            .expect("private state lock is not poisoned")
            .reject_submission(
                self.order.client_order_id(),
                reason,
                due_post_only,
                &self.emitter,
            );

        if let Err(e) = result {
            log::warn!("Kalshi submission retains venue evidence: {e}");
        }
    }

    pub(super) fn deny(&mut self, reason: &str) {
        let result = self
            .state
            .lock()
            .expect("private state lock is not poisoned")
            .deny_submission(&mut self.order, reason, &self.emitter);

        if let Err(e) = result {
            log::warn!("Kalshi submission denial could not be routed: {e}");
        }
    }

    fn acknowledge(&self, ack: &CreateOrderResponse) -> anyhow::Result<bool> {
        anyhow::ensure!(
            ack.client_order_id == Field::Value(self.order.client_order_id().to_string()),
            "Kalshi acknowledgement client identity mismatch"
        );
        let venue_id = VenueOrderId::new_checked(&ack.order_id)?;
        anyhow::ensure!(
            ack.fill_count.0 >= Decimal::ZERO
                && ack.remaining_count.0 >= Decimal::ZERO
                && ack.fill_count.0.normalize().scale() <= 2
                && ack.remaining_count.0.normalize().scale() <= 2
                && ack
                    .fill_count
                    .0
                    .checked_add(ack.remaining_count.0)
                    .is_some_and(|qty| qty <= self.request.count.0),
            "Kalshi acknowledgement counts are invalid"
        );
        let nanos = u64::try_from(ack.ts_ms)?
            .checked_mul(1_000_000)
            .context("Kalshi acknowledgement timestamp overflow")?;
        let ts_event = UnixNanos::from(nanos);

        self.state
            .lock()
            .expect("private state lock is not poisoned")
            .acknowledge(
                self.order.client_order_id(),
                venue_id,
                ts_event,
                ack.fill_count.0,
                &self.emitter,
            )
    }
}

impl Drop for Submission {
    fn drop(&mut self) {
        if self.order.status() == OrderStatus::Initialized {
            let reason = OrderDeniedReason::ValidationFailed {
                detail: self.cancellation_reason().into(),
            };

            self.deny(&reason.to_string());
        }
    }
}

pub(super) enum SubmissionDispatch {
    Single {
        session: String,
        ready: Arc<AtomicBool>,
        session_bound: bool,
        reduction: Option<(ClientOrderId, Option<Decimal>)>,
    },
    BatchReduction {
        session: String,
    },
}

impl SubmissionDispatch {
    fn check(
        &self,
        state: &PrivateState,
        epoch: Option<(u64, u64)>,
        active: bool,
    ) -> Result<(), KalshiHttpError> {
        let current = match self {
            Self::Single {
                session,
                ready,
                session_bound,
                reduction,
            } => {
                if *session_bound && (!active || !session_ready(state, ready, session, epoch)) {
                    return Err(KalshiHttpError::Validation(SESSION_NOT_READY));
                }

                reduction.is_none_or(|(id, position_qty)| {
                    ready.load(Ordering::Acquire)
                        && state.session == *session
                        && state.epoch == epoch
                        && !state.reports_admitted
                        && (state.uncertain_quotes.is_empty() || state.mutations.is_empty())
                        && state.ledger.has_client(id)
                        && state.orders.get(&id).is_some_and(|context| {
                            let order = &context.order;
                            order.status() == OrderStatus::Submitted
                                && state.check_reduction(order, position_qty).is_ok()
                        })
                })
            }
            Self::BatchReduction { session } => {
                state.session == *session
                    && state.epoch == epoch
                    && state.uncertain_quotes.is_empty()
            }
        };

        current
            .then_some(())
            .ok_or(KalshiHttpError::Canceled { dispatched: false })
    }
}

pub(super) fn session_ready(
    state: &PrivateState,
    ready: &AtomicBool,
    session: &str,
    epoch: Option<(u64, u64)>,
) -> bool {
    ready.load(Ordering::Acquire)
        && epoch.is_some()
        && state.epoch == epoch
        && state.session == session
        && !state.reports_admitted
        && state.uncertain_quotes.is_empty()
        && state.mutations.values().all(|pending| !pending.dispatched)
}

pub(super) fn transport(
    http: &KalshiHttpClient,
    state: &Arc<Mutex<PrivateState>>,
    ws_client: &KalshiWebSocketClient,
    cancellation: &CancellationToken,
    epoch: Option<(u64, u64)>,
    guard: Option<SubmissionDispatch>,
) -> KalshiHttpClient {
    let state = Arc::clone(state);
    let ws_client = ws_client.clone();
    let cancellation = cancellation.clone();
    http.clone()
        .with_dispatch_check(cancellation.clone(), move || {
            let state = state.lock().expect("private state lock is not poisoned");
            let settlement_blocked = state
                .barrier
                .lock()
                .expect("settlement barrier lock")
                .is_blocked();
            let active = epoch.is_some() && ws_client.connection_epoch() == epoch;
            if let Some(guard) = &guard {
                guard.check(&state, epoch, active)?;
            }

            if cancellation.is_cancelled() || !active || settlement_blocked {
                return Err(KalshiHttpError::Canceled { dispatched: false });
            }

            Ok(())
        })
}

// Checks only cached instrument terms; Kalshi validates market and exchange state on receipt
pub(super) fn prepare(
    order: &OrderAny,
    definition: &BinaryOption,
    request: &CreateOrderRequest,
) -> anyhow::Result<Decimal> {
    let qty = order.quantity();
    anyhow::ensure!(
        qty.as_decimal() % definition.size_increment.as_decimal() == Decimal::ZERO
            && definition.min_quantity.is_none_or(|min| qty >= min)
            && definition.max_quantity.is_none_or(|max| qty <= max),
        "Kalshi quantity violates instrument limits"
    );
    let ranges: Vec<PriceRange> = serde_json::from_value(
        definition
            .info
            .as_ref()
            .and_then(|info| info.get("market"))
            .and_then(|market| market.get("price_ranges"))
            .context("Kalshi market price grid missing")?
            .clone(),
    )?;
    anyhow::ensure!(
        KalshiPriceGrid::new(&ranges)?.contains(request.price.0),
        "Kalshi price is off the market grid"
    );

    account::hold(
        order.order_side(),
        order.leaves_qty().as_decimal(),
        request.price.0,
    )
}

/// Builds the V2 limit request the execution client sends for one order.
///
/// Prices use at most four decimal places and counts at most two. A GTD expiry must be a future
/// whole Unix second on the realtime clock. The returned request is not sent and does not reserve
/// funds.
///
/// # Errors
///
/// Returns an error if the order type, time in force, quantity mode, instruction combination,
/// expiry, ticker, submission parameter, or exact price or count is unsupported.
pub fn request(
    order: &OrderAny,
    params: Option<&Params>,
    shard: u32,
    subaccount: u32,
) -> Result<CreateOrderRequest, OrderDeniedReason> {
    submission_request(order, params, shard, subaccount).map(|(request, _)| request)
}

pub(super) fn submission_request<'a>(
    order: &OrderAny,
    params: Option<&'a Params>,
    shard: u32,
    subaccount: u32,
) -> Result<(CreateOrderRequest, Option<&'a str>), OrderDeniedReason> {
    if !KALSHI_SUPPORTED_ORDER_TYPES.contains(&order.order_type()) {
        return Err(OrderDeniedReason::UnsupportedOrderType {
            order_type: order.order_type(),
        });
    }

    if !matches!(
        order.time_in_force(),
        TimeInForce::Gtc | TimeInForce::Ioc | TimeInForce::Fok | TimeInForce::Gtd
    ) {
        return Err(OrderDeniedReason::UnsupportedTimeInForce(
            order.time_in_force(),
        ));
    }

    if order.is_reduce_only() && order.time_in_force() != TimeInForce::Ioc {
        return Err(OrderDeniedReason::UnsupportedReduceOnly);
    }

    if order.is_quote_quantity() {
        return Err(OrderDeniedReason::unsupported_quote_quantity());
    }

    let validated = (|| -> anyhow::Result<_> {
        anyhow::ensure!(
            order.display_qty().is_none()
                && !order.is_contingency()
                && order.linked_order_ids().is_none()
                && order.parent_order_id().is_none()
                && !order.is_emulated()
                && order.exec_algorithm_id().is_none(),
            "unsupported Kalshi limit instruction combination"
        );
        anyhow::ensure!(
            !order.is_post_only()
                || matches!(order.time_in_force(), TimeInForce::Gtc | TimeInForce::Gtd),
            "Kalshi post-only requires GTC or GTD"
        );
        let expiration_time = expiry(
            order,
            nautilus_core::time::get_atomic_clock_realtime().get_time_ns(),
        )?;
        let price = order
            .price()
            .context("Kalshi limit price missing")?
            .as_decimal()
            .normalize();
        let count = order.quantity().as_decimal().normalize();
        anyhow::ensure!(
            price > Decimal::ZERO
                && price < Decimal::ONE
                && price.scale() <= 4
                && count > Decimal::ZERO
                && count.scale() <= 2,
            "invalid exact Kalshi quantity or price"
        );
        let (stp, cancel_on_pause, session) = submission_params(params)?;

        let request = CreateOrderRequest {
            ticker: crate::common::parse::parse_ticker(order.instrument_id())?,
            side: if order.order_side() == OrderSide::Buy {
                BookSide::Bid
            } else {
                BookSide::Ask
            },
            count: FixedPoint(count),
            price: FixedPoint(price),
            time_in_force: match order.time_in_force() {
                TimeInForce::Ioc => VenueTimeInForce::ImmediateOrCancel,
                TimeInForce::Fok => VenueTimeInForce::FillOrKill,
                _ => VenueTimeInForce::GoodTillCanceled,
            },
            self_trade_prevention_type: stp,
            subaccount,
            exchange_index: shard,
            client_order_id: Some(order.client_order_id().to_string()),
            expiration_time,
            post_only: Some(order.is_post_only()),
            cancel_order_on_pause: Some(cancel_on_pause),
            reduce_only: Some(order.is_reduce_only()),
        };
        Ok((request, session))
    })();

    validated.map_err(|e| OrderDeniedReason::ValidationFailed {
        detail: e.to_string(),
    })
}

fn expiry(order: &OrderAny, now: UnixNanos) -> anyhow::Result<Option<i64>> {
    if order.time_in_force() != TimeInForce::Gtd {
        anyhow::ensure!(order.expire_time().is_none(), "Kalshi expiry requires GTD");
        return Ok(None);
    }

    let expires = order.expire_time().context("Kalshi GTD expiry missing")?;
    anyhow::ensure!(
        expires.as_u64().is_multiple_of(1_000_000_000),
        "Kalshi GTD expiry must use whole Unix seconds"
    );
    anyhow::ensure!(expires > now, "Kalshi GTD expiry must be in the future");
    Ok(Some(i64::try_from(expires.as_u64() / 1_000_000_000)?))
}

fn submission_params(
    params: Option<&Params>,
) -> anyhow::Result<(SelfTradePrevention, bool, Option<&str>)> {
    let mut stp = SelfTradePrevention::TakerAtCross;
    let mut cancel_on_pause = false;
    let mut session = None;

    if let Some(params) = params {
        for (key, value) in params {
            match key.as_str() {
                "self_trade_prevention_type" => {
                    stp = serde_json::from_value(value.clone())
                        .context("unsupported Kalshi self-trade prevention")?;
                }
                "cancel_order_on_pause" => {
                    cancel_on_pause = value.as_bool().context("invalid Kalshi cancel-on-pause")?;
                }
                SESSION_PARAM => {
                    const INVALID: &str = "kalshi_session must be a canonical UUIDv4 string";
                    let value = value.as_str().context(INVALID)?;
                    anyhow::ensure!(
                        value.parse::<UUID4>().is_ok_and(|id| id.as_str() == value),
                        INVALID
                    );
                    session = Some(value);
                }
                _ => anyhow::bail!("unsupported Kalshi submission parameter"),
            }
        }
    }

    Ok((stp, cancel_on_pause, session))
}

/// A 429 is definitive only with `Retry-After` response evidence; a
/// headerless 429 (including request-id-only evidence) stays ambiguous.
pub(super) fn is_headered_429(error: &KalshiHttpError) -> bool {
    matches!(
        error,
        KalshiHttpError::Http {
            status: 429,
            evidence,
        } | KalshiHttpError::Venue {
            status: 429,
            evidence,
        } if evidence.retry_after.is_some()
    )
}

pub(super) fn classify_failure(error: &KalshiHttpError) -> CommandFailure {
    let reason = error.to_string();
    if matches!(error, KalshiHttpError::Authentication(_))
        || is_headered_429(error)
        || matches!(
            error,
            KalshiHttpError::Http {
                status: 400 | 401 | 403,
                ..
            } | KalshiHttpError::Status(400 | 401 | 403)
        )
        || matches!(
            venue_code(error),
            // Kalshi answers operations on a closed or settled market with HTTP 409
            Some((400 | 401 | 403 | 409, code)) if rejection_code(code).is_some()
        )
    {
        CommandFailure::venue_rejected(reason)
    } else if error.is_definitely_not_sent() {
        CommandFailure::not_sent(reason)
    } else {
        CommandFailure::ambiguous(reason)
    }
}

fn venue_code(error: &KalshiHttpError) -> Option<(u16, &str)> {
    let KalshiHttpError::Venue { status, evidence } = error else {
        return None;
    };

    let Field::Value(code) = &evidence.venue.as_ref()?.code else {
        return None;
    };

    Some((*status, code))
}

// Recovery uses this reason to distinguish proven unsent submissions from venue rejections
pub(super) const NOT_SENT_REASON: &str = "Order was not sent";

fn post_only_rejection(error: &KalshiHttpError) -> bool {
    let KalshiHttpError::Venue {
        status: 400,
        evidence,
    } = error
    else {
        return false;
    };

    let Some(venue) = evidence.venue.as_ref() else {
        return false;
    };

    post_only_error(venue)
}

pub(super) fn post_only_error(error: &VenueError) -> bool {
    matches!(&error.code, Field::Value(code) if code == "post_only_cross")
        || matches!(&error.code, Field::Value(code) if code == "invalid_order")
            && matches!(&error.details, Field::Value(details) if details == "post only cross")
}

pub(super) fn rejection_reason(error: &KalshiHttpError) -> String {
    if matches!(error, KalshiHttpError::Validation(SESSION_NOT_READY)) {
        return SESSION_NOT_SENT.into();
    }

    if post_only_rejection(error) {
        return "Post-only order would cross".into();
    }

    if matches!(error, KalshiHttpError::Authentication(_)) {
        return "Authentication failed".into();
    }

    let Some((_, code)) = venue_code(error) else {
        return if matches!(classify_failure(error), CommandFailure::NotSent(_)) {
            NOT_SENT_REASON.into()
        } else {
            "Order rejected".into()
        };
    };

    rejection_code(code).unwrap_or("Order rejected").into()
}

pub(super) fn rejection_code(code: &str) -> Option<&'static str> {
    Some(match code {
        "invalid_order" => "Invalid order",
        "insufficient_balance" => "Insufficient balance",
        "market_closed" => "Market closed",
        "market_inactive" => "Market inactive",
        "invalid_parameters" => "Invalid parameters",
        "invalid_order_size" => "Invalid order size",
        "invalid_order_price" => "Invalid order price",
        "post_only_cross" => "Post-only order would cross",
        "authentication_error" => "Authentication failed",
        _ => return None,
    })
}

#[cfg(test)]
pub(super) mod tests {
    use std::collections::HashMap;

    use nautilus_common::messages::ExecutionEvent;
    use nautilus_live::task::TaskGroup;
    use nautilus_model::{
        enums::AccountType,
        events::OrderEventAny,
        orders::builder::OrderTestBuilder,
        types::{Currency, Price, Quantity},
    };
    use rstest::rstest;

    use super::*;
    use crate::http::error::ResponseEvidence;

    #[allow(dead_code, reason = "shared key fixtures serve several suites")]
    mod keys {
        include!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/integration/keys.rs"
        ));
    }

    #[rstest]
    #[case::null(serde_json::Value::Null)]
    #[case::boolean(serde_json::json!(true))]
    #[case::number(serde_json::json!(42))]
    #[case::empty(serde_json::json!(""))]
    #[case::opaque(serde_json::json!("session-1"))]
    #[case::whitespace(serde_json::json!(" 2d89666b-1a1e-4a75-b193-4eb3b454c757"))]
    #[case::uppercase(serde_json::json!("2D89666B-1A1E-4A75-B193-4EB3B454C757"))]
    #[case::wrong_version(serde_json::json!("2d89666b-1a1e-5a75-b193-4eb3b454c757"))]
    fn session_param_requires_a_canonical_uuid(#[case] value: serde_json::Value) {
        let (submission, _, _) = pending();
        let params = Params::new([("kalshi_session".into(), value)].into());
        let error = request(&submission.order, Some(&params), 3, 0).unwrap_err();
        assert_eq!(
            error.to_string(),
            "VALIDATION_FAILED: kalshi_session must be a canonical UUIDv4 string"
        );
    }

    pub(in crate::execution) fn pending() -> (
        Submission,
        tokio::sync::mpsc::UnboundedReceiver<ExecutionEvent>,
        tokio::sync::mpsc::UnboundedReceiver<PrivateStreamCommand>,
    ) {
        let fixtures: serde_json::Value =
            serde_json::from_str(include_str!("../../test_data/instruments.json")).unwrap();
        let market =
            serde_json::from_value(fixtures["definitions"]["live"]["market"].clone()).unwrap();
        let event =
            serde_json::from_value(fixtures["definitions"]["live"]["event"].clone()).unwrap();
        let definition =
            crate::http::parse::parse_instrument(&market, &event, UnixNanos::from(1)).unwrap();
        let order = OrderTestBuilder::new(OrderType::Limit)
            .instrument_id(definition.id)
            .client_order_id("drop-before-send".into())
            .quantity(Quantity::from("1.25"))
            .price(Price::from("0.600000"))
            .time_in_force(TimeInForce::Gtc)
            .build();
        let request = request(&order, None, 3, 0).unwrap();

        let transport = crate::config::KalshiDataClientConfig {
            api_key_id: Some("drop-test".into()),
            private_key: Some(keys::rsa_pkcs8().into()),
            ..Default::default()
        };

        let http = KalshiHttpClient::new_authenticated(&transport).unwrap();
        let (ws_client, _) = KalshiWebSocketClient::new(transport).unwrap();
        let (sender, output) = tokio::sync::mpsc::unbounded_channel();

        let mut emitter = ExecutionEventEmitter::new(
            nautilus_core::time::get_atomic_clock_realtime(),
            order.trader_id(),
            "KALSHI-007".into(),
            AccountType::Cash,
            Some(Currency::USD()),
        );

        emitter.set_sender(sender);
        let state = Arc::new(Mutex::new(PrivateState::new()));
        let session = state.lock().unwrap().session.clone();
        let (refresh, refresh_rx) = tokio::sync::mpsc::unbounded_channel();

        (
            Submission {
                order,
                position_qty: None,
                definition,
                request,
                http,
                state,
                emitter,
                ready: Arc::new(AtomicBool::new(false)),
                ws_client,
                epoch: (0, 0),
                refresh,
                session,
                session_bound: false,
                cancellation: CancellationToken::new(),
            },
            output,
            refresh_rx,
        )
    }

    #[rstest]
    #[case::ready(true, false, false, Some((3, 4)), true)]
    #[case::readiness_cleared(false, false, false, Some((3, 4)), false)]
    #[case::report_pending(true, true, false, Some((3, 4)), false)]
    #[case::uncertain_quote(true, false, true, Some((3, 4)), false)]
    #[case::epoch_changed(true, false, false, Some((3, 5)), false)]
    fn session_bound_dispatch_checks_recovery_evidence(
        #[case] ready: bool,
        #[case] report_pending: bool,
        #[case] uncertain_quote: bool,
        #[case] recovered_epoch: Option<(u64, u64)>,
        #[case] can_dispatch: bool,
    ) {
        let (submission, _, _) = pending();
        let mut state = submission.state.lock().unwrap();
        state.epoch = recovered_epoch;
        state.reports_admitted = report_pending;
        if uncertain_quote {
            state.uncertain_quotes.insert("uncertain-quote".into());
        }
        let guard = SubmissionDispatch::Single {
            session: submission.session.clone(),
            ready: Arc::new(AtomicBool::new(ready)),
            session_bound: true,
            reduction: None,
        };
        let result = guard.check(&state, Some((3, 4)), true);
        if can_dispatch {
            assert!(result.is_ok());
        } else {
            assert!(matches!(
                result,
                Err(KalshiHttpError::Validation(SESSION_NOT_READY))
            ));
        }
    }

    #[rstest]
    fn ambiguous_submission_invalidates_readiness_until_account_recovery() {
        let (submission, mut output, _) = pending();
        submission.ready.store(true, Ordering::Release);

        submission.state.lock().unwrap().epoch = Some((3, 4));

        let resolved = submission.resolve(Err(KalshiHttpError::Status(503)));

        assert!(!resolved);
        assert!(!submission.ready.load(Ordering::Acquire));
        assert_eq!(submission.state.lock().unwrap().epoch, None);
        assert!(output.try_recv().is_err());
    }

    #[cfg(not(all(feature = "simulation", madsim)))]
    #[rstest]
    #[case::service_unavailable(KalshiHttpError::Status(503), true)]
    #[case::sent_timeout(KalshiHttpError::Transport(nautilus_network::http::HttpClientError::TimeoutError("peer timed out".into())), true)]
    #[case::not_dispatched(KalshiHttpError::Canceled { dispatched: false }, false)]
    #[tokio::test]
    async fn transient_submission_retains_only_dispatched_unknown_orders(
        #[case] error: KalshiHttpError,
        #[case] uncertain: bool,
    ) {
        use futures_util::StreamExt;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let peer = nautilus_common::live::dst::task::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            let mut websocket = tokio_tungstenite::accept_async(socket).await.unwrap();
            while websocket.next().await.is_some() {}
        });
        let transport = crate::config::KalshiDataClientConfig {
            api_key_id: Some("scoped-submission-test".into()),
            private_key: Some(keys::rsa_pkcs8().into()),
            base_url_ws: Some(format!("ws://{address}/ws").into()),
            ..Default::default()
        };
        let (mut quote, _output, _) = pending();
        let (socket, _events) = KalshiWebSocketClient::new(transport).unwrap();
        socket.connect().await.unwrap();
        quote.epoch = socket.connection_epoch().unwrap();
        quote.ws_client = socket;

        {
            let mut state = quote.state.lock().unwrap();
            state.ledger.refresh(Decimal::ONE, HashMap::new()).unwrap();
            state.epoch = Some(quote.epoch);
            state
                .submit(&mut quote.order, Decimal::new(75, 2), None, &quote.emitter)
                .unwrap();
            quote.ready.store(true, Ordering::Release);
        }

        assert_eq!(quote.resolve(Err(error)), !uncertain);
        let id = quote.order.client_order_id();
        {
            let state = quote.state.lock().unwrap();
            assert!(quote.ready.load(Ordering::Acquire));
            assert_eq!(state.epoch, Some(quote.epoch));
            assert_eq!(state.session, quote.session);
            assert_eq!(state.uncertain_quotes.contains(&id), uncertain);
            assert_eq!(state.ledger.has_client(id), uncertain);
        }
        quote.ws_client.stop().await.unwrap();
        peer.abort();
    }

    #[rstest]
    fn reduction_dispatch_checks_retained_capacity_and_reservations() {
        let (mut quote, _output, _) = pending();
        let mut state = quote.state.lock().unwrap();
        let instrument_id = quote.order.instrument_id();
        state.positions.insert(instrument_id, Decimal::ONE);
        state.ledger.refresh(Decimal::ONE, HashMap::new()).unwrap();
        state.epoch = Some(quote.epoch);
        state
            .submit(&mut quote.order, Decimal::new(75, 2), None, &quote.emitter)
            .unwrap();
        state.uncertain_quotes.insert(quote.order.client_order_id());

        let mut close = OrderTestBuilder::new(OrderType::Limit)
            .instrument_id(instrument_id)
            .client_order_id("reserved-close".into())
            .strategy_id("CLOSE-001".into())
            .side(OrderSide::Sell)
            .quantity(Quantity::from("1.00"))
            .price(Price::from("0.600000"))
            .time_in_force(TimeInForce::Ioc)
            .reduce_only(true)
            .build();
        let position_qty = Some(Decimal::ONE);
        state
            .submit(&mut close, Decimal::new(4, 1), position_qty, &quote.emitter)
            .unwrap();
        let id = close.client_order_id();
        let guard = SubmissionDispatch::Single {
            session: quote.session.clone(),
            ready: Arc::new(AtomicBool::new(true)),
            session_bound: false,
            reduction: Some((id, position_qty)),
        };
        let batch = SubmissionDispatch::BatchReduction {
            session: quote.session.clone(),
        };

        assert!(guard.check(&state, Some(quote.epoch), true).is_ok());
        assert!(batch.check(&state, Some(quote.epoch), true).is_err());
        state
            .external_leaves
            .insert((instrument_id, OrderSide::Sell), Decimal::new(1, 2));
        assert!(guard.check(&state, Some(quote.epoch), true).is_err());
        state.external_leaves.clear();
        state.ledger.release(id);
        assert!(guard.check(&state, Some(quote.epoch), true).is_err());
    }

    #[rstest]
    fn headered_429_rejects_submission_and_releases_reservation() {
        let (mut submission, mut output, mut refresh_rx) = pending();
        let id = submission.order.client_order_id();
        {
            let mut state = submission.state.lock().unwrap();
            state.ledger.refresh(Decimal::ONE, HashMap::new()).unwrap();
            state
                .submit(
                    &mut submission.order,
                    Decimal::new(75, 2),
                    None,
                    &submission.emitter,
                )
                .unwrap();
            state.epoch = Some(submission.epoch);
        }
        submission.ready.store(true, Ordering::Release);

        assert!(submission.resolve(Err(KalshiHttpError::Http {
            status: 429,
            evidence: Box::new(ResponseEvidence {
                body: "redacted".into(),
                venue: None,
                retry_after: Some("1".into()),
                request_id: None,
            }),
        })));
        // A definitive 429 rejection skips the immediate recovery refresh.
        assert!(refresh_rx.try_recv().is_err());
        assert!(submission.ready.load(Ordering::Acquire));
        let state = submission.state.lock().unwrap();
        assert_eq!(state.epoch, Some(submission.epoch));
        assert_eq!(state.orders[&id].order.status(), OrderStatus::Rejected);
        assert_eq!(
            state.ledger.balance().unwrap().locked.as_decimal(),
            Decimal::ZERO
        );
        let rejected: Vec<_> = std::iter::from_fn(|| output.try_recv().ok())
            .filter_map(|event| match event {
                ExecutionEvent::Order(OrderEventAny::Rejected(event)) => Some(event),
                _ => None,
            })
            .collect();
        assert_eq!(rejected.len(), 1);
        assert_eq!(rejected[0].client_order_id, id);
        assert_eq!(rejected[0].reason.as_str(), "rate limited (HTTP 429)");
        assert!(!rejected[0].due_post_only);
    }

    #[rstest]
    #[case::unfilled(0, 125, false)]
    #[case::partially_filled(25, 100, true)]
    #[case::short_remaining(0, 100, false)]
    fn acknowledgement_invalidates_readiness_only_for_uncovered_fills(
        #[case] filled: i64,
        #[case] remaining: i64,
        #[case] invalidated: bool,
    ) {
        let (mut submission, mut output, _) = pending();
        let id = submission.order.client_order_id();

        {
            let mut state = submission.state.lock().unwrap();
            state.ledger.refresh(Decimal::ONE, HashMap::new()).unwrap();
            state
                .submit(
                    &mut submission.order,
                    Decimal::new(7845, 4),
                    None,
                    &submission.emitter,
                )
                .unwrap();
            state.epoch = Some((3, 4));
        }

        let ack = CreateOrderResponse {
            order_id: "ack-venue".into(),
            fill_count: FixedPoint(Decimal::new(filled, 2)),
            remaining_count: FixedPoint(Decimal::new(remaining, 2)),
            ts_ms: 1_792_800_001_000,
            client_order_id: Field::Value(id.to_string()),
            average_fill_price: Field::Missing,
            average_fee_paid: Field::Missing,
        };

        submission.acknowledge(&ack).unwrap();

        let state = submission.state.lock().unwrap();
        assert_eq!(state.epoch.is_none(), invalidated);
        assert_eq!(
            state.orders[&id].order.venue_order_id(),
            Some("ack-venue".into())
        );
        assert!(matches!(output.try_recv(), Ok(ExecutionEvent::Account(_))));
        assert!(matches!(
            output.try_recv(),
            Ok(ExecutionEvent::Order(OrderEventAny::Submitted(_)))
        ));
        assert!(matches!(
            output.try_recv(),
            Ok(ExecutionEvent::Order(OrderEventAny::Accepted(_)))
        ));
        assert!(output.is_empty());
    }

    #[rstest]
    #[cfg_attr(not(all(feature = "simulation", madsim)), tokio::test)]
    #[cfg_attr(all(feature = "simulation", madsim), madsim::test)]
    async fn pending_command_drop_delivers_one_denial(#[values(false, true)] forced: bool) {
        let (submission, mut output, _) = pending();
        let id = submission.order.client_order_id();
        let state = Arc::clone(&submission.state);
        let tasks = TaskGroup::new();

        if forced {
            let (started, ready) = tokio::sync::oneshot::channel();
            tasks
                .spawn(async move {
                    started.send(()).unwrap();
                    std::future::pending::<()>().await;
                    submission.run().await;
                })
                .unwrap();

            ready.await.unwrap();
            tasks.abort();
            tasks
                .finish_shutdown(
                    std::time::Duration::from_secs(1),
                    std::time::Duration::from_secs(1),
                )
                .await
                .unwrap();
        } else {
            tasks.begin_shutdown();
            assert!(tasks.spawn(submission.run()).is_err());
        }

        let event = output.try_recv().unwrap();

        let ExecutionEvent::Order(OrderEventAny::Denied(denied)) = event else {
            panic!("expected Denied");
        };

        assert_eq!(denied.client_order_id, id);
        assert_eq!(
            denied.reason.as_str(),
            "VALIDATION_FAILED: Kalshi submission canceled before dispatch"
        );
        assert!(output.try_recv().is_err());
        assert_eq!(
            state.lock().unwrap().orders[&id].order.status(),
            OrderStatus::Denied
        );
    }

    #[rstest]
    #[cfg_attr(not(all(feature = "simulation", madsim)), tokio::test)]
    #[cfg_attr(all(feature = "simulation", madsim), madsim::test)]
    async fn canceled_submission_is_denied_without_a_hold() {
        let (submission, mut output, _) = pending();
        let id = submission.order.client_order_id();
        let state = Arc::clone(&submission.state);
        state
            .lock()
            .unwrap()
            .ledger
            .refresh(Decimal::ONE, HashMap::new())
            .unwrap();
        submission.cancellation.cancel();

        submission.run().await;

        let ExecutionEvent::Order(OrderEventAny::Denied(denied)) = output.try_recv().unwrap()
        else {
            panic!("expected Denied");
        };

        let state = state.lock().unwrap();
        assert_eq!(denied.client_order_id, id);
        assert_eq!(
            denied.reason.as_str(),
            "VALIDATION_FAILED: Kalshi submission canceled before dispatch"
        );
        assert!(output.try_recv().is_err());
        assert_eq!(state.orders[&id].order.status(), OrderStatus::Denied);
        assert_eq!(
            state.ledger.balance().unwrap().locked.as_decimal(),
            Decimal::ZERO
        );
    }

    #[rstest]
    #[case(400, "insufficient_balance", true)]
    #[case(400, "post_only_cross", true)]
    #[case(403, "authentication_error", true)]
    #[case(409, "market_inactive", true)]
    #[case(400, "duplicate_client_order_id", false)]
    #[case(409, "duplicate_client_order_id", false)]
    #[case(400, "unrecognized_outcome", false)]
    #[case(429, "too_many_requests", false)]
    #[case(503, "invalid_order", false)]
    fn failure_classification_requires_definitive_rejection(
        #[case] status: u16,
        #[case] code: &str,
        #[case] rejected: bool,
    ) {
        let error = KalshiHttpError::Venue {
            status,
            evidence: Box::new(ResponseEvidence {
                body: "redacted".into(),
                venue: Some(VenueError {
                    code: Field::Value(code.into()),
                    message: Field::Missing,
                    details: Field::Missing,
                }),
                retry_after: None,
                request_id: None,
            }),
        };

        let reason = error.to_string();
        let expected = if rejected {
            CommandFailure::venue_rejected(reason)
        } else {
            CommandFailure::ambiguous(reason)
        };

        assert_eq!(classify_failure(&error), expected);
    }

    #[rstest]
    #[case(400, "post_only_cross", None, true)]
    #[case(400, "invalid_order", Some("post only cross"), true)]
    #[case(400, "invalid_order", Some("invalid quantity"), false)]
    #[case(400, "invalid_order", None, false)]
    #[case(400, "insufficient_balance", Some("post only cross"), false)]
    #[case(503, "invalid_order", Some("post only cross"), false)]
    #[case(503, "post_only_cross", None, false)]
    fn post_only_rejection_requires_specific_venue_evidence(
        #[case] status: u16,
        #[case] code: &str,
        #[case] details: Option<&str>,
        #[case] expected: bool,
    ) {
        let error = KalshiHttpError::Venue {
            status,
            evidence: Box::new(ResponseEvidence {
                body: "redacted".into(),
                venue: Some(VenueError {
                    code: Field::Value(code.into()),
                    message: Field::Missing,
                    details: details.map_or(Field::Missing, |value| Field::Value(value.into())),
                }),
                retry_after: None,
                request_id: None,
            }),
        };

        assert_eq!(post_only_rejection(&error), expected);

        if expected {
            assert_eq!(rejection_reason(&error), "Post-only order would cross");
        }
    }

    #[rstest]
    #[case(KalshiHttpError::Quota("local quota"), true)]
    #[case(KalshiHttpError::Validation("local validation"), true)]
    #[case(KalshiHttpError::Canceled { dispatched: false }, true)]
    #[case(KalshiHttpError::Canceled { dispatched: true }, false)]
    #[case(KalshiHttpError::Status(503), false)]
    fn local_failure_classification_preserves_dispatch_evidence(
        #[case] error: KalshiHttpError,
        #[case] not_sent: bool,
    ) {
        let reason = error.to_string();
        let expected = if not_sent {
            CommandFailure::not_sent(reason)
        } else {
            CommandFailure::ambiguous(reason)
        };

        assert_eq!(classify_failure(&error), expected);
    }

    fn issue_281_evidence(
        retry_after: Option<&str>,
        request_id: Option<&str>,
        code: Option<&str>,
    ) -> Box<ResponseEvidence> {
        Box::new(ResponseEvidence {
            body: "redacted".into(),
            venue: code.map(|code| VenueError {
                code: Field::Value(code.into()),
                message: Field::Missing,
                details: Field::Missing,
            }),
            retry_after: retry_after.map(Into::into),
            request_id: request_id.map(Into::into),
        })
    }

    #[rstest]
    #[case::bare_http_400(KalshiHttpError::Http {
        status: 400,
        evidence: issue_281_evidence(None, None, None),
    })]
    #[case::bare_http_401(KalshiHttpError::Http {
        status: 401,
        evidence: issue_281_evidence(None, None, None),
    })]
    #[case::bare_http_403(KalshiHttpError::Http {
        status: 403,
        evidence: issue_281_evidence(None, None, None),
    })]
    #[case::bare_status_400(KalshiHttpError::Status(400))]
    #[case::bare_status_401(KalshiHttpError::Status(401))]
    #[case::bare_status_403(KalshiHttpError::Status(403))]
    #[case::authentication(KalshiHttpError::Authentication(
        nautilus_common::config::ConfigError::invalid_value(
            "credentials",
            "authenticated client required",
        ),
    ))]
    fn issue_281_bare_4xx_and_authentication_are_venue_rejected(#[case] error: KalshiHttpError) {
        assert_eq!(
            classify_failure(&error),
            CommandFailure::venue_rejected(error.to_string())
        );
    }

    #[rstest]
    #[case::status_only(KalshiHttpError::Status(429))]
    #[case::http_without_headers(KalshiHttpError::Http {
        status: 429,
        evidence: issue_281_evidence(None, None, None),
    })]
    #[case::venue_code_without_headers(KalshiHttpError::Venue {
        status: 429,
        evidence: issue_281_evidence(None, None, Some("too_many_requests")),
    })]
    #[case::request_id_is_not_a_rate_limit_header(KalshiHttpError::Http {
        status: 429,
        evidence: issue_281_evidence(None, Some("request-281"), None),
    })]
    fn issue_281_headerless_429_is_ambiguous(#[case] error: KalshiHttpError) {
        assert_eq!(
            classify_failure(&error),
            CommandFailure::ambiguous(error.to_string())
        );
    }

    #[rstest]
    #[case::http_retry_after(KalshiHttpError::Http {
        status: 429,
        evidence: issue_281_evidence(Some("1"), None, None),
    })]
    #[case::venue_retry_after(KalshiHttpError::Venue {
        status: 429,
        evidence: issue_281_evidence(Some("1"), None, Some("too_many_requests")),
    })]
    fn issue_281_headered_429_is_venue_rejected(#[case] error: KalshiHttpError) {
        assert_eq!(
            classify_failure(&error),
            CommandFailure::venue_rejected(error.to_string())
        );
    }

    #[rstest]
    #[case::network(KalshiHttpError::Network("connection reset".into()), false)]
    #[case::transport_timeout(
        KalshiHttpError::Transport(
            nautilus_network::http::HttpClientError::TimeoutError("peer timed out".into()),
        ),
        false
    )]
    #[case::status_503(KalshiHttpError::Status(503), false)]
    #[case::canceled_after_dispatch(KalshiHttpError::Canceled { dispatched: true }, false)]
    #[case::quota(KalshiHttpError::Quota("local quota"), true)]
    #[case::validation(KalshiHttpError::Validation("local validation"), true)]
    #[case::canceled_before_dispatch(KalshiHttpError::Canceled { dispatched: false }, true)]
    fn issue_281_network_and_not_sent_classification_is_unchanged(
        #[case] error: KalshiHttpError,
        #[case] not_sent: bool,
    ) {
        let reason = error.to_string();
        let expected = if not_sent {
            CommandFailure::not_sent(reason)
        } else {
            CommandFailure::ambiguous(reason)
        };

        assert_eq!(classify_failure(&error), expected);
    }

    fn issue_281_admitted_submission() -> (
        Submission,
        tokio::sync::mpsc::UnboundedReceiver<ExecutionEvent>,
        tokio::sync::mpsc::UnboundedReceiver<PrivateStreamCommand>,
    ) {
        let (mut submission, mut output, refresh_rx) = pending();
        {
            let mut state = submission.state.lock().unwrap();
            state.ledger.refresh(Decimal::ONE, HashMap::new()).unwrap();
            state
                .submit(
                    &mut submission.order,
                    Decimal::new(75, 2),
                    None,
                    &submission.emitter,
                )
                .unwrap();
            state.epoch = Some(submission.epoch);
        }
        submission.ready.store(true, Ordering::Release);
        // Drain admission Submitted/balance events so assertions see only
        // events emitted by resolve.
        while output.try_recv().is_ok() {}
        (submission, output, refresh_rx)
    }

    #[rstest]
    fn issue_281_headerless_429_keeps_submission_uncertain_and_requests_recovery() {
        let (submission, mut output, mut refresh_rx) = issue_281_admitted_submission();
        let id = submission.order.client_order_id();

        assert!(!submission.resolve(Err(KalshiHttpError::Status(429))));
        assert!(matches!(
            refresh_rx.try_recv(),
            Ok(PrivateStreamCommand::Refresh)
        ));
        assert!(!submission.ready.load(Ordering::Acquire));
        let state = submission.state.lock().unwrap();
        assert_eq!(state.epoch, None);
        assert_ne!(state.orders[&id].order.status(), OrderStatus::Rejected);
        assert!(output.try_recv().is_err());
    }

    #[rstest]
    fn issue_281_headered_429_rejects_submission_and_skips_recovery() {
        let (submission, mut output, mut refresh_rx) = issue_281_admitted_submission();
        let id = submission.order.client_order_id();
        let error = KalshiHttpError::Http {
            status: 429,
            evidence: issue_281_evidence(Some("1"), None, None),
        };

        assert!(submission.resolve(Err(error)));
        assert!(refresh_rx.try_recv().is_err());
        assert!(submission.ready.load(Ordering::Acquire));
        let state = submission.state.lock().unwrap();
        assert_eq!(state.epoch, Some(submission.epoch));
        assert_eq!(state.orders[&id].order.status(), OrderStatus::Rejected);
        assert_eq!(
            state.ledger.balance().unwrap().locked.as_decimal(),
            Decimal::ZERO
        );
        let rejected: Vec<_> = std::iter::from_fn(|| output.try_recv().ok())
            .filter_map(|event| match event {
                ExecutionEvent::Order(OrderEventAny::Rejected(event)) => Some(event),
                _ => None,
            })
            .collect();
        assert_eq!(rejected.len(), 1);
        assert_eq!(rejected[0].reason.as_str(), "rate limited (HTTP 429)");
    }

    #[rstest]
    fn issue_281_bare_403_rejects_submission_without_recovery() {
        let (submission, mut output, mut refresh_rx) = issue_281_admitted_submission();
        let id = submission.order.client_order_id();
        let error = KalshiHttpError::Http {
            status: 403,
            evidence: issue_281_evidence(None, None, None),
        };

        assert!(submission.resolve(Err(error)));
        assert!(refresh_rx.try_recv().is_err());
        assert!(submission.ready.load(Ordering::Acquire));
        let state = submission.state.lock().unwrap();
        assert_eq!(state.epoch, Some(submission.epoch));
        assert_eq!(state.orders[&id].order.status(), OrderStatus::Rejected);
        assert_eq!(
            state.ledger.balance().unwrap().locked.as_decimal(),
            Decimal::ZERO
        );
        let rejected: Vec<_> = std::iter::from_fn(|| output.try_recv().ok())
            .filter_map(|event| match event {
                ExecutionEvent::Order(OrderEventAny::Rejected(event)) => Some(event),
                _ => None,
            })
            .collect();
        assert_eq!(rejected.len(), 1);
        assert_ne!(rejected[0].reason.as_str(), NOT_SENT_REASON);
    }

    #[rstest]
    fn fill_latency_289_definitive_submit_ack_requests_no_recovery() {
        let (submission, mut output, mut refresh_rx) = issue_281_admitted_submission();
        let id = submission.order.client_order_id();
        let ack = CreateOrderResponse {
            order_id: "venue-order".into(),
            fill_count: FixedPoint(Decimal::ZERO),
            remaining_count: FixedPoint(Decimal::new(125, 2)),
            ts_ms: 1_792_800_001_000,
            client_order_id: Field::Value(id.to_string()),
            average_fill_price: Field::Missing,
            average_fee_paid: Field::Missing,
        };
        assert!(submission.resolve(Ok(ack)));
        assert!(
            refresh_rx.try_recv().is_err(),
            "a definitive submit ACK must not start a recovery pass (#289)"
        );
        assert!(submission.ready.load(Ordering::Acquire));
        assert_eq!(
            submission.state.lock().unwrap().epoch,
            Some(submission.epoch)
        );
        assert!(matches!(
            output.try_recv(),
            Ok(ExecutionEvent::Order(OrderEventAny::Accepted(_)))
        ));
    }

    #[rstest]
    #[case(TimeInForce::Gtc, "good_till_canceled", None)]
    #[case(TimeInForce::Ioc, "immediate_or_cancel", None)]
    #[case(TimeInForce::Fok, "fill_or_kill", None)]
    #[case(TimeInForce::Gtd, "good_till_canceled", Some(4_102_444_800_i64))]
    fn limit_matrix_encodes_exact_instructions(
        #[case] tif: TimeInForce,
        #[case] wire_tif: &str,
        #[case] expires: Option<i64>,
        #[values(OrderSide::Buy, OrderSide::Sell)] side: OrderSide,
    ) {
        let mut builder = OrderTestBuilder::new(OrderType::Limit);
        builder
            .instrument_id("EVENT-MARKET.KALSHI".into())
            .client_order_id("matrix-order".into())
            .quantity(Quantity::from("1.25"))
            .price(Price::from("0.4321"))
            .side(side)
            .time_in_force(tif)
            .post_only(tif == TimeInForce::Gtd)
            .reduce_only(tif == TimeInForce::Ioc);

        if let Some(expires) = expires {
            builder.expire_time(UnixNanos::from(expires as u64 * 1_000_000_000));
        }

        let order = builder.build();
        let wire = serde_json::to_value(request(&order, None, 3, 0).unwrap()).unwrap();

        let mut expected = serde_json::from_str::<serde_json::Value>(include_str!(
            "../../test_data/rest_requests.json"
        ))
        .unwrap()["limit_matrix"]
            .clone();
        expected["side"] = serde_json::json!(if side == OrderSide::Buy { "bid" } else { "ask" });
        expected["time_in_force"] = serde_json::json!(wire_tif);
        expected["post_only"] = serde_json::json!(tif == TimeInForce::Gtd);
        expected["reduce_only"] = serde_json::json!(tif == TimeInForce::Ioc);
        if let Some(expires) = expires {
            expected["expiration_time"] = expires.into();
        }

        assert_eq!(wire, expected);
    }

    #[rstest]
    #[case(1_000_000_000, 999_999_999, Ok(Some(1)))]
    #[case(
        1_000_000_000,
        1_000_000_000,
        Err("Kalshi GTD expiry must be in the future")
    )]
    #[case(
        1_000_000_000,
        1_000_000_001,
        Err("Kalshi GTD expiry must be in the future")
    )]
    #[case(1_000_000_001, 0, Err("Kalshi GTD expiry must use whole Unix seconds"))]
    fn gtd_expiry_is_exact_and_future(
        #[case] expires: u64,
        #[case] now: u64,
        #[case] expected: Result<Option<i64>, &str>,
    ) {
        let order = OrderTestBuilder::new(OrderType::Limit)
            .instrument_id("EVENT-MARKET.KALSHI".into())
            .quantity(Quantity::from("1.25"))
            .price(Price::from("0.4321"))
            .time_in_force(TimeInForce::Gtd)
            .expire_time(UnixNanos::from(expires))
            .build();
        assert_eq!(
            expiry(&order, UnixNanos::from(now)).map_err(|e| e.to_string()),
            expected.map_err(str::to_owned)
        );
    }

    // #278: submit REST timing must be readable from INFO logs, like
    // amend/cancel. Today `Submission::run` logs nothing on success.
    #[cfg(not(all(feature = "simulation", madsim)))]
    #[tokio::test]
    async fn logging_278_submit_rest_sent_and_received_are_logged() {
        use futures_util::StreamExt;

        let _guard = crate::common::test_support::log_test_guard().await;
        let client_id = "logging-278-submit";
        let http_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let http_address = http_listener.local_addr().unwrap();
        let mut fixtures: serde_json::Value =
            serde_json::from_str(include_str!("../../test_data/rest_responses.json")).unwrap();
        fixtures["create"]["order_id"] = "venue-order".into();
        fixtures["create"]["client_order_id"] = "drop-before-send".into();
        fixtures["create"]["fill_count"] = "0.00".into();
        fixtures["create"]["remaining_count"] = "1.25".into();
        let server = crate::common::test_support::serve_json(http_listener, move |target| {
            let route = target.split('?').next().unwrap();
            match route {
                "/account/limits" => fixtures["limits"].clone(),
                "/account/endpoint_costs" => fixtures["costs"].clone(),
                _ => fixtures["create"].clone(),
            }
        });

        let ws_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let ws_address = ws_listener.local_addr().unwrap();
        let peer = nautilus_common::live::dst::task::spawn(async move {
            let (socket, _) = ws_listener.accept().await.unwrap();
            let mut websocket = tokio_tungstenite::accept_async(socket).await.unwrap();
            while websocket.next().await.is_some() {}
        });
        let transport = crate::config::KalshiDataClientConfig {
            api_key_id: Some("logging-278-submit-test".into()),
            private_key: Some(keys::rsa_pkcs8().into()),
            base_url_http: Some(format!("http://{http_address}").into()),
            base_url_ws: Some(format!("ws://{ws_address}/ws").into()),
            ..Default::default()
        };
        let (mut submission, _output, _refresh) = pending();
        submission.http = KalshiHttpClient::new_authenticated(&transport).unwrap();
        submission.request.client_order_id = Some(client_id.into());
        let (socket, _events) = KalshiWebSocketClient::new(transport).unwrap();
        socket.connect().await.unwrap();
        submission.epoch = socket.connection_epoch().unwrap();
        submission.ws_client = socket;
        {
            let mut state = submission.state.lock().unwrap();
            state.ledger.refresh(Decimal::ONE, HashMap::new()).unwrap();
            state.epoch = Some(submission.epoch);
        }
        submission.ready.store(true, Ordering::Release);

        let mark = crate::common::test_support::log_mark();
        submission.run().await;
        server.abort();
        peer.abort();
        crate::common::test_support::assert_mutation_rest_logs(
            &crate::common::test_support::logs_since(mark),
            "submit",
            &[client_id, "drop-before-send"],
        );
    }
}
