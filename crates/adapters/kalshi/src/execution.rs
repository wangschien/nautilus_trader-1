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

//! Live Kalshi execution client.

pub(crate) mod settlement;

mod account;
mod batch;
mod context;
mod fill_registry;
mod mutation;
mod reports;
mod snapshot;
mod stream;
mod submit;

use std::{
    collections::{HashMap, HashSet},
    num::NonZeroU64,
    rc::Rc,
    sync::{
        Arc, Mutex, RwLock,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use anyhow::Context;
use async_trait::async_trait;
use nautilus_common::{
    cache::{Cache, CacheView, OrderRef, external_netting_position_id},
    clients::ExecutionClient,
    live::{
        runner::{try_get_data_event_sender, try_get_exec_event_sender},
        sender::EventSender,
        timer::LiveTimer,
    },
    messages::{DataEvent, execution::*},
    msgbus::{InstrumentSubscription, TypedHandler, switchboard::get_instruments_pattern},
    runner::try_get_time_event_sender,
    timer::TimeEventCallback,
};
use nautilus_core::{
    DurationNanos, Params, UUID4, UnixNanos,
    time::{AtomicTime, get_atomic_clock_realtime},
};
use nautilus_execution::reconciliation::RECONCILIATION_ORDER_TAG;
use nautilus_live::{
    ExecutionClientCore, ExecutionEventEmitter,
    task::{TaskGroup, TaskGroupGuard},
};
use nautilus_model::{
    accounts::AccountAny,
    enums::{AccountType, LiquiditySide, OmsType, OrderStatus},
    events::{AccountState, OrderDeniedReason, OrderEventAny, OrderFilled, OrderInitialized},
    identifiers::{
        AccountId, ClientId, ClientOrderId, InstrumentId, PositionId, TradeId, Venue, VenueOrderId,
    },
    instruments::{BinaryOption, Instrument, InstrumentAny},
    orders::{Order, OrderAny},
    reports::{ExecutionMassStatus, FillReport, OrderStatusReport, PositionStatusReport},
    types::{AccountBalance, Currency, MarginBalance, Money, Price, Quantity},
};
use nautilus_network::dst::time::Instant;
use rust_decimal::Decimal;

use self::{
    account::AccountRefresh,
    context::{RecoveryContextError, StartupCash, VenueBindings},
    fill_registry::{CacheLookup, FillReceipt, FillRegistry, FillTerms},
    mutation::{ADMISSION_TIMEOUT, Command, Mutation, PendingMutation},
    settlement::Registration,
    snapshot::{
        FillPage, MissingParent, collect_fills_with, collect_orders, collect_orders_window,
        collect_positions_current, collect_recovery_snapshot, collect_resting_orders,
        collect_snapshot_at, load_definition, timestamp, validate_order_scope, validate_orphan,
    },
    stream::{PrivateStream, PrivateStreamCommand, ScopedIntake},
};
pub use self::{
    context::{OrderPlan, PrivateState},
    reports::{fill as fill_report, order as order_report},
    snapshot::{KalshiExecutionSnapshot, collect_snapshot},
    submit::request,
};
pub(crate) use self::{snapshot::validate_definition, stream::ExecutionNotice};
use crate::{
    common::{
        consts::KALSHI_VENUE,
        parse::{parse_instrument_id, parse_ticker},
    },
    config::{
        KalshiDataClientConfig, KalshiExecutionClientConfig, KalshiOpeningIdentity,
        ScopedKalshiExecutionClientConfig, position_excluded,
    },
    http::{
        client::KalshiHttpClient,
        error::KalshiHttpError,
        models::{
            Field, Fill, MarketPosition, Order as VenueOrder, OrderStatus as VenueOrderStatus,
        },
        query::FillsQuery,
    },
    websocket::{
        client::{ExecutionIntake, KalshiWebSocketClient},
        messages::{KalshiChannel, KalshiSubscription},
    },
};

const FILL_SHORTFALL: &str = "order fills are not yet completely visible";
type InstrumentDefinitions = RwLock<HashMap<InstrumentId, BinaryOption>>;

#[derive(Default)]
struct ReportIntake {
    recovery_start: Option<UnixNanos>,
    // An order stays ineligible for omission after this report treats any partial as local
    local_orders: HashSet<VenueOrderId>,
    deferred: HashMap<VenueOrderId, (VenueOrder, Vec<(Fill, UnixNanos)>)>,
    identity_error: Option<anyhow::Error>,
    refresh_due: bool,
    recovery_requested: bool,
    // Eligible conversions and whether they already reached the registry as owned evidence.
    checked_fills: HashMap<(VenueOrderId, TradeId), Option<ClientOrderId>>,
}

type ReportFillReceipts = HashMap<TradeId, Option<FillReceipt>>;
type ReportParentEvidence = (
    InstrumentId,
    Option<ClientOrderId>,
    bool,
    ReportFillReceipts,
);

#[derive(Default)]
struct ReportPageEvidence {
    parents: HashMap<VenueOrderId, anyhow::Result<ReportParentEvidence>>,
    orphans: HashMap<ClientOrderId, ReportFillReceipts>,
}

struct ResolvedReportOrder<'a> {
    venue: VenueOrderId,
    instrument: InstrumentId,
    client: Option<ClientOrderId>,
    cached: Option<OrderRef<'a>>,
    private: Option<&'a OrderAny>,
    local: bool,
    mapped: bool,
}

impl ResolvedReportOrder<'_> {
    fn evidence(&self, account: AccountId) -> ReportParentEvidence {
        let receipts = self
            .cached
            .as_deref()
            .map_or_else(HashMap::new, |order| order_fill_receipts(order, account));
        (self.instrument, self.client, self.local, receipts)
    }
}

fn active_fills(order: &OrderAny) -> impl Iterator<Item = &OrderFilled> {
    let active: HashSet<_> = order.trade_ids().into_iter().collect();
    order.events_ref().iter().filter_map(move |event| match event {
        OrderEventAny::Filled(fill) if active.contains(&fill.trade_id) => Some(fill),
        _ => None,
    })
}

enum ReportFillOwner {
    Owned(ClientOrderId),
    External(ClientOrderId),
}

enum ReportFill {
    Unresolved(Option<FillTerms>),
    PreviouslyApplied,
    ConflictingReceipt,
    NoLocalIndication,
}

type RecheckOmissions<'a> = dyn FnMut(&PrivateState, &mut FillRegistry) -> anyhow::Result<()> + 'a;

type ReportTrades = HashMap<(ClientOrderId, AccountId), ReportFillReceipts>;

fn order_fill_receipts(order: &OrderAny, account: AccountId) -> ReportFillReceipts {
    active_fills(order)
        .map(|fill| (fill.trade_id, scoped_fill_receipt(order, fill, account)))
        .collect()
}

fn scoped_fill_receipt(
    order: &OrderAny,
    fill: &OrderFilled,
    account: AccountId,
) -> Option<FillReceipt> {
    if fill.account_id != account
        || fill.client_order_id != order.client_order_id()
        || fill.instrument_id != order.instrument_id()
        || fill.order_side != order.order_side()
        || order.venue_order_id() != Some(fill.venue_order_id)
    {
        return None;
    }
    FillTerms::from_event(fill)
}

fn fill_receipt(
    registry: &FillRegistry,
    cache: &Cache,
    active: &mut ReportTrades,
    id: ClientOrderId,
    report: &FillReport,
) -> CacheLookup {
    let receipts = active.entry((id, report.account_id)).or_insert_with(|| {
        cache
            .order_ref(&id)
            .as_deref()
            .map_or_else(HashMap::new, |order| {
                order_fill_receipts(order, report.account_id)
            })
    });
    match receipts.get(&report.trade_id) {
        Some(Some(receipt))
            if registry.receipt_agrees(
                id,
                report.trade_id,
                *receipt,
                context::terms_of(report),
                false,
            ) =>
        {
            CacheLookup::Exact
        }
        Some(_) => CacheLookup::Conflict,
        None => CacheLookup::Missing,
    }
}

struct ReportOmissions<'a> {
    orders: &'a HashSet<VenueOrderId>,
    through: anyhow::Result<Option<UnixNanos>>,
    recheck: &'a mut RecheckOmissions<'a>,
    active: ReportTrades,
}

/// Owner-thread subscriptions for engine fill and decline publications.
struct FillWatch {
    filled: TypedHandler<OrderEventAny>,
    declined: TypedHandler<OrderEventAny>,
    identity: TypedHandler<OrderEventAny>,
}

/// Owner delivery of `AccountState`. It observes the barrier and does not hydrate fills.
///
/// Design:99, root 6.
struct AccountWatch {
    handler: TypedHandler<AccountState>,
}

impl std::fmt::Debug for FillWatch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("FillWatch")
    }
}

impl std::fmt::Debug for AccountWatch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("AccountWatch")
    }
}

/// Submits GTC, IOC, FOK, and GTD limits, amends and cancels orders, recovers Kalshi execution
/// and cash, and provides shard-scoped reports.
///
/// Aggregate reports omit validated unfilled external orders without command metadata and mark mass
/// coverage incomplete. Targeted reports remain strict. Report collection does not authorize
/// submission. Account bootstrap and reconciliation precede order flow.
#[derive(Debug)]
pub struct KalshiExecutionClient {
    core: ExecutionClientCore,
    /// Same handle the factory passed into [`ExecutionClientCore`].
    ///
    /// Owner paths call [`CacheView::try_borrow`] on this clone. A borrow conflict is
    /// unavailable evidence, never a missing order. Design:29, Design:45-46, Design:173.
    cache: CacheView,
    clock: &'static AtomicTime,
    config: KalshiExecutionClientConfig,
    instrument_ids: Arc<[InstrumentId]>,
    opening_window: Option<KalshiOpeningIdentity>,
    http: KalshiHttpClient,
    emitter: ExecutionEventEmitter,
    definitions: Arc<InstrumentDefinitions>,
    transport: KalshiDataClientConfig,
    disposed: bool,
    private: Arc<Mutex<PrivateState>>,
    ready: Arc<AtomicBool>,
    session_tasks: TaskGroup,
    command_tasks: TaskGroup,
    ws_client: Option<KalshiWebSocketClient>,
    instrument_subscription: Option<InstrumentSubscription>,
    refresh: Option<tokio::sync::mpsc::UnboundedSender<PrivateStreamCommand>>,
    settlement_registration: Option<Registration>,
    settlement_timer: Option<LiveTimer>,
    fill_watch: Option<FillWatch>,
    /// Design:99, root 6. Released with the fill watch on dispose.
    account_watch: Option<AccountWatch>,
}

impl KalshiExecutionClient {
    /// Creates a disconnected execution client for the configured subaccount and shard.
    ///
    /// # Errors
    ///
    /// Returns an error if identity/account/OMS settings or credentials are invalid, or transport
    /// setup fails.
    pub fn new(
        core: ExecutionClientCore,
        config: KalshiExecutionClientConfig,
        cache: CacheView,
    ) -> anyhow::Result<Self> {
        Self::new_with_instrument_ids(core, config, cache, &[])
    }

    pub(crate) fn new_with_instrument_ids(
        core: ExecutionClientCore,
        config: KalshiExecutionClientConfig,
        cache: CacheView,
        instrument_ids: &[InstrumentId],
    ) -> anyhow::Result<Self> {
        Self::new_scoped(
            core,
            config.with_instrument_ids(instrument_ids.to_vec()),
            cache,
        )
    }

    pub(crate) fn new_scoped(
        core: ExecutionClientCore,
        scoped: ScopedKalshiExecutionClientConfig,
        cache: CacheView,
    ) -> anyhow::Result<Self> {
        scoped.validate()?;
        let (config, instrument_ids, opening_window) = scoped.into_parts();
        anyhow::ensure!(
            core.venue == *KALSHI_VENUE && core.account_id == config.account_id,
            "Kalshi execution identity mismatch"
        );
        anyhow::ensure!(
            core.account_type == AccountType::Cash
                && core.oms_type == OmsType::Netting
                && core.base_currency == Some(Currency::USD()),
            "Kalshi requires a USD Cash account with netting OMS"
        );

        let transport = KalshiDataClientConfig {
            api_key_id: config.api_key_id.clone(),
            private_key: config.private_key.clone(),
            environment: config.environment,
            base_url_http: config.base_url_http.clone(),
            base_url_ws: config.base_url_ws.clone(),
            proxy_url: config.proxy_url.clone(),
            http_timeout_secs: config.http_timeout_secs,
            ws_timeout_secs: config.ws_timeout_secs,
            transport_backend: config.transport_backend,
            ..Default::default()
        };

        let http = KalshiHttpClient::new_authenticated_with_tier(
            &transport,
            config.quota_tier_override.as_ref(),
        )?;
        let clock = get_atomic_clock_realtime();

        let mut emitter = ExecutionEventEmitter::new(
            clock,
            core.trader_id,
            core.account_id,
            core.account_type,
            core.base_currency,
        );

        if let Some(sender) = try_get_exec_event_sender() {
            emitter.set_sender(sender);
        }

        core.set_disconnected();
        let ready = Arc::new(AtomicBool::new(false));
        let private = Arc::new(Mutex::new(PrivateState::new()));
        private.lock().expect("private state lock").client_id = core.client_id;
        private
            .lock()
            .expect("private state lock is not poisoned")
            .registry
            .lock()
            .expect("fill registry")
            .attach_ready(Arc::clone(&ready));
        Ok(Self {
            core,
            cache,
            clock,
            config,
            instrument_ids: Arc::from(instrument_ids),
            opening_window,
            http,
            emitter,
            definitions: Arc::default(),
            transport,
            disposed: false,
            private,
            ready,
            session_tasks: TaskGroup::new(),
            command_tasks: TaskGroup::new(),
            ws_client: None,
            instrument_subscription: None,
            refresh: None,
            settlement_registration: None,
            settlement_timer: None,
            fill_watch: None,
            account_watch: None,
        })
    }

    /// Returns the checked opening declaration for this client.
    #[must_use]
    pub const fn opening_window(&self) -> Option<&KalshiOpeningIdentity> {
        self.opening_window.as_ref()
    }

    fn install_fill_watch(&mut self) {
        if self.fill_watch.is_some() {
            return;
        }

        let (registry, bindings) = {
            let state = self.private.lock().expect("private state lock");
            (Arc::clone(&state.registry), state.bindings.clone())
        };
        let ready = Arc::clone(&self.ready);
        let core = self.core.clone();
        let account_id = self.core.account_id;
        let venue = self.core.venue;

        let filled_registry = Arc::clone(&registry);
        let filled_ready = Arc::clone(&ready);
        let filled_cache = self.cache.clone();
        let filled_account = account_id;
        let filled_venue = venue;
        let filled_client = self.core.client_id;
        let filled = TypedHandler::from(move |event: &OrderEventAny| {
            if event.account_id() != Some(filled_account)
                || event.instrument_id().venue != filled_venue
            {
                return;
            }
            let OrderEventAny::Filled(fill) = event else {
                return;
            };
            // Filter by routed client and instrument when the cache can be read.
            // An unavailable borrow does not drop a scoped publication. Design:45-46, root 6.
            // CacheView::try_borrow is the existing accessor. Design:29, Design:173.
            if let Ok(cache) = filled_cache.try_borrow() {
                if cache
                    .client_id(&fill.client_order_id)
                    .is_some_and(|id| *id != filled_client)
                {
                    return;
                }
                if cache
                    .order_ref(&fill.client_order_id)
                    .is_some_and(|order| order.instrument_id() != fill.instrument_id)
                {
                    return;
                }
            }
            let mut registry = filled_registry.lock().expect("fill registry");
            if registry.record_publication(fill) {
                filled_ready.store(false, Ordering::Release);
            }
        });

        let declined_registry = Arc::clone(&registry);
        let declined_ready = ready;
        let declined_cache = self.cache.clone();
        let declined_core = core;
        let declined_account = account_id;
        let declined_venue = venue;
        let declined = TypedHandler::from(move |event: &OrderEventAny| {
            if event.account_id() != Some(declined_account)
                || event.instrument_id().venue != declined_venue
            {
                return;
            }
            let OrderEventAny::Filled(fill) = event else {
                return;
            };
            let cache = declined_cache.try_borrow();
            let prepared = match &cache {
                Err(_) => Err(CacheLookup::Unavailable),
                Ok(cache) => {
                    if cache
                        .client_id(&fill.client_order_id)
                        .is_some_and(|id| *id != declined_core.client_id)
                    {
                        return;
                    }
                    match cache.order_ref(&fill.client_order_id) {
                        None => Err(CacheLookup::Missing),
                        Some(order) => {
                            if order.instrument_id() != fill.instrument_id
                                || order.account_id().is_some_and(|id| id != declined_account)
                            {
                                return;
                            }
                            Ok(order)
                        }
                    }
                }
            };
            // The ready store and worker wake share the registry guard.
            {
                let mut registry = declined_registry.lock().expect("fill registry");
                let (lookup, ts) = match &prepared {
                    Err(lookup) => (*lookup, fill.ts_event),
                    Ok(order) => registry.decline_receipt(order, fill),
                };
                let close = registry.record_decline(
                    fill.client_order_id,
                    fill.trade_id,
                    fill.event_id,
                    lookup,
                    ts,
                    Some(fill.venue_order_id),
                    Some(fill.instrument_id),
                );
                if close {
                    declined_ready.store(false, Ordering::Release);
                }
            }
        });

        nautilus_common::msgbus::subscribe_order_events(
            "events.order_filled.*".into(),
            filled.clone(),
            None,
        );
        nautilus_common::msgbus::subscribe_order_events(
            "events.order_fill_declined.*".into(),
            declined.clone(),
            None,
        );
        let cache = self.cache.clone();
        let client = self.core.client_id;
        let identity = TypedHandler::from(move |event: &OrderEventAny| {
            if matches!(
                event,
                OrderEventAny::Accepted(_) | OrderEventAny::Updated(_)
            ) && event.instrument_id().venue == venue
            {
                let cache = cache.try_borrow().ok();
                if let Some(order) = Self::refresh_binding(
                    &bindings,
                    cache.as_deref(),
                    client,
                    account_id,
                    event.client_order_id(),
                ) {
                    registry.lock().expect("fill registry").attribute_order(&order, true);
                }
            }
        });
        nautilus_common::msgbus::subscribe_order_events(
            "events.order.*".into(),
            identity.clone(),
            None,
        );
        self.fill_watch = Some(FillWatch {
            filled,
            declined,
            identity,
        });
    }

    /// Subscribe to the configured account and observe the barrier. No fill hydration.
    ///
    /// Design:99, root 6. A readiness getter must not be the only observer of `AccountState`.
    fn install_account_watch(&mut self) {
        if self.account_watch.is_some() {
            return;
        }

        let account_id = self.core.account_id;
        let private = Arc::clone(&self.private);
        let cache_view = self.cache.clone();
        let Some(wake) = self.refresh.clone() else { return };
        let handler = TypedHandler::from(move |event: &AccountState| {
            if event.account_id != account_id || wake.is_closed() {
                return;
            }
            let Ok(cache) = cache_view.try_borrow() else {
                return;
            };
            {
                let mut private = private.lock().expect("private state lock");
                let session = {
                    // Private state, then barrier, then registry
                    let mut barrier = private.barrier.lock().expect("settlement barrier lock");
                    let registry = private.registry.lock().expect("fill registry");
                    barrier.observe(&cache, account_id, &registry.open_fill_instruments(), private.due_cash_event())
                };
                private.note_owner_account(session.as_deref(), event);
            }
            drop(cache);
            let _ = wake.send(PrivateStreamCommand::AccountObserved);
        });
        let topic = format!("events.account.{account_id}");
        nautilus_common::msgbus::subscribe_account_state(topic.into(), handler.clone(), None);
        self.account_watch = Some(AccountWatch { handler });
    }

    fn release_account_watch(&mut self) {
        if let Some(watch) = self.account_watch.take() {
            let topic = format!("events.account.{}", self.core.account_id);
            nautilus_common::msgbus::unsubscribe_account_state(topic.into(), &watch.handler);
        }
    }

    fn release_fill_watch(&mut self) {
        if let Some(watch) = self.fill_watch.take() {
            nautilus_common::msgbus::unsubscribe_order_events(
                "events.order.*".into(),
                &watch.identity,
            );
            nautilus_common::msgbus::unsubscribe_order_events(
                "events.order_filled.*".into(),
                &watch.filled,
            );
            nautilus_common::msgbus::unsubscribe_order_events(
                "events.order_fill_declined.*".into(),
                &watch.declined,
            );
        }
    }

    async fn finish_shutdown(&self) -> anyhow::Result<()> {
        let (session, commands) = tokio::join!(
            self.session_tasks
                .finish_shutdown(Duration::from_millis(100), Duration::from_secs(1)),
            self.command_tasks
                .finish_shutdown(Duration::from_millis(100), Duration::from_secs(1)),
        );
        session?;
        commands?;
        Ok(())
    }

    async fn definition(&self, ticker: &str, ts_init: UnixNanos) -> anyhow::Result<BinaryOption> {
        let id = parse_instrument_id(ticker)?;
        let known = self
            .definitions
            .read()
            .expect("instrument definitions lock is not poisoned")
            .get(&id)
            .cloned();

        if let Some(instrument) = known {
            return Ok(instrument);
        }

        let cached = self.core.cache().instrument(&id).cloned();
        let unloaded = cached.is_none();

        let instrument = if let Some(instrument) = cached {
            let InstrumentAny::BinaryOption(instrument) = instrument else {
                anyhow::bail!("Kalshi report requires a binary instrument");
            };

            Ok(instrument)
        } else {
            load_definition(&self.http, ticker, ts_init).await
        };

        let instrument = instrument.and_then(|instrument| {
            validate_definition(&instrument, self.config.exchange_index)?;
            Ok(instrument)
        });

        let mut definitions = self
            .definitions
            .write()
            .expect("instrument definitions lock is not poisoned");

        if let Some(current) = definitions.get(&id)
            && instrument
                .as_ref()
                .map_or(true, |loaded| current.ts_init >= loaded.ts_init)
        {
            return Ok(current.clone());
        }

        let instrument = instrument?;
        if unloaded && let Some(sender) = try_get_data_event_sender() {
            let data = InstrumentAny::BinaryOption(instrument.clone()).into();
            sender
                .send(DataEvent::Data(data))
                .map_err(|_| anyhow::anyhow!("instrument receiver closed"))?;
        }

        definitions.insert(id, instrument.clone());
        Ok(instrument)
    }

    fn client_order_id(&self, value: &VenueOrder) -> anyhow::Result<Option<ClientOrderId>> {
        let venue_order_id = VenueOrderId::new_checked(&value.order_id)?;

        let wire_id = if value.client_order_id.is_empty() {
            None
        } else {
            Some(ClientOrderId::new_checked(&value.client_order_id)?)
        };

        let mapped_id = self.core.cache().client_order_id(&venue_order_id).copied();
        anyhow::ensure!(
            wire_id
                .zip(mapped_id)
                .is_none_or(|(wire, mapped)| wire == mapped),
            "cached client order identity mismatch"
        );
        Ok(wire_id.or(mapped_id))
    }

    async fn order_report_aggregate(
        &self,
        value: &VenueOrder,
        ts_init: UnixNanos,
        max_pages: u32,
        mut historical: Option<(&KalshiExecutionSnapshot, &mut ReportIntake)>,
        standalone: bool,
    ) -> anyhow::Result<Option<OrderStatusReport>> {
        let definition = self.definition(&value.ticker, ts_init).await?;
        let account = self.core.account_id;
        let (venue, recovered, missing_context) = {
            let cache = self.core.cache();
            let private = self.private.lock().expect("private state lock");
            let resolved = self.report_order_identity(&private, Some(&cache), value)?;
            let cached = resolved.cached.as_deref();
            let report = reports::order(value, &definition, account, cached, ts_init)?;
            if standalone || report.is_some() && cached.is_some() {
                return Ok(report.filter(|_| cached.is_some()));
            }
            if let Some(local) =
                resolved.private.filter(|order| order.status() == OrderStatus::Rejected)
                && let Some(report) = reports::order_aggregate(value, &definition, account, local, ts_init)?
            {
                return Ok(Some(report));
            }
            let recovered = resolved.private.map(|order| order.strategy_id().is_external());
            (resolved.venue, recovered, cached.is_none() && !resolved.mapped)
        };
        if recovered.is_some()
            && let Some((_, intake)) = &mut historical
        {
            self.refresh_report_intake(intake, Some(venue));
        }
        if missing_context && !value.fill_count_fp.0.is_zero() {
            if historical.is_some()
                && recovered.is_none()
                && matches!(
                    value.status,
                    VenueOrderStatus::Executed | VenueOrderStatus::Canceled
                )
                && value.remaining_count_fp.0.is_zero()
            {
                return Ok(None);
            }

            let e = RecoveryContextError::Order;
            log::error!("Kalshi order recovery failed: {e}");
            return Err(e.into());
        }

        anyhow::ensure!(
            missing_context && recovered.unwrap_or(true),
            "order command metadata or canceled total is not authoritative"
        );

        let query = FillsQuery {
            ticker: Some(value.ticker.clone()),
            order_id: Some(value.order_id.clone()),
            exchange_index: self.config.exchange_index,
            subaccount: self.config.subaccount,
            ..Default::default()
        };

        let cutoff = match historical {
            Some((snapshot, _)) => snapshot.cutoff.clone(),
            None => self.http.get_historical_cutoff().await?,
        };
        let fills = collect_fills_with(
            &self.http,
            &query,
            None,
            ts_init,
            &cutoff,
            max_pages,
            None,
            |_| {},
        )
        .await?
        .into_sorted();
        anyhow::ensure!(
            fills.iter().all(|fill| fill.order_id != value.order_id),
            "external order recovery lacks command metadata for collected fills"
        );
        Ok(None)
    }

    fn historical_position_closed_at(
        &self,
        private: &PrivateState,
        order: &VenueOrder,
        snapshot: &KalshiExecutionSnapshot,
        recovery_start: UnixNanos,
    ) -> anyhow::Result<Option<UnixNanos>> {
        let updated = timestamp(&order.last_update_time)?;
        let created = timestamp(&order.created_time)?;

        if snapshot.lookback_start.is_some_and(|start| created < start) {
            return Ok(None);
        }

        let instrument_id = parse_instrument_id(&order.ticker)?;

        if private.epoch.is_none()
            || updated >= recovery_start.min(private.start)
            || private.source_order(order)?.is_some()
            || private
                .positions
                .get(&instrument_id)
                .is_some_and(|qty| !qty.is_zero())
        {
            return Ok(None);
        }

        let cache = self.core.cache();
        let client_id = self
            .client_order_id(order)?
            .unwrap_or_else(|| ClientOrderId::from(order.order_id.as_str()));

        if cache.order_ref(&client_id).is_some()
            || cache.venue_order_id(&client_id).is_some()
            || !cache
                .position_open_ids_view(
                    None,
                    Some(&instrument_id),
                    None,
                    Some(&self.core.account_id),
                )
                .is_empty()
        {
            return Ok(None);
        }

        let position = match position_by_ticker(&snapshot.positions, &order.ticker) {
            Some(position) if position.position_fp.0.is_zero() => Some(position),
            Some(_) => return Ok(None),
            None => position_by_ticker(&snapshot.positions_settled, &order.ticker),
        };

        let Some(position) = position else {
            return Ok(None);
        };

        let observed = timestamp(&Field::Value(position.last_updated_ts))?;
        Ok((observed <= snapshot.ts_init).then_some(observed))
    }

    async fn fill_report(
        &self,
        value: &Fill,
        source: &VenueOrder,
        ts_init: UnixNanos,
        intake: &mut ReportIntake,
    ) -> anyhow::Result<FillReport> {
        let definition = self.definition(&value.ticker, ts_init).await?;
        let mut report = reports::fill(value, &definition, self.core.account_id, source, ts_init)?;
        let private = self.private.lock().expect("private state lock");
        let cache = self.core.cache();
        let order = self.report_order_identity(&private, Some(&cache), source);
        let mut registry = private.registry.lock().expect("fill registry");
        // Record a validated ownership challenge even if resolving its parent would fail.
        if order.is_err() && !context::fill_conflicts(&registry, &report) {
            registry.observe_owner_agreement(
                report.client_order_id,
                report.trade_id,
                Some(report.venue_order_id),
                Some(report.instrument_id),
            );
        }
        self.observe_converted_fill(source, &mut report, &order?, &mut registry, intake)?;
        Ok(report)
    }

    fn observe_converted_fill(
        &self,
        source: &VenueOrder,
        report: &mut FillReport,
        order: &ResolvedReportOrder<'_>,
        registry: &mut FillRegistry,
        intake: &mut ReportIntake,
    ) -> anyhow::Result<()> {
        if context::fill_conflicts(registry, report) {
            registry.observe_rest_attribution(
                report.trade_id,
                report.instrument_id.symbol.as_str(),
                report.venue_order_id,
                report.ts_event,
                report.last_qty.as_decimal(),
            );
            anyhow::bail!("fill report conflicts with the named private fill notice");
        }
        let mut known = order.cached.as_deref().into_iter().chain(order.private);
        anyhow::ensure!(
            known.clone().all(|order| order.order_side() == report.order_side),
            "cached fill identity mismatch"
        );
        report.client_order_id = order.client.or(report.client_order_id);
        anyhow::ensure!(
            registry.observe_owner_agreement(
                report.client_order_id,
                report.trade_id,
                Some(report.venue_order_id),
                Some(report.instrument_id),
            ),
            "fill report conflicts with retained execution ownership"
        );
        let key = (report.venue_order_id, report.trade_id);
        if intake.checked_fills.get(&key).is_some_and(Option::is_some)
            || !timestamp(&source.created_time).is_ok_and(|ts| report.ts_event >= ts)
            || !timestamp(&source.last_update_time).is_ok_and(|ts| report.ts_event <= ts)
        {
            return Ok(());
        }

        let terms = context::terms_of(report);
        let owner = known
            .find(|order| !order.strategy_id().is_external())
            .map(Order::client_order_id)
            .or_else(|| {
                registry.owned_report_client(report.client_order_id, report.trade_id, terms)
            });
        if let Some(owner) = owner {
            registry.observe_report(owner, report.trade_id, terms);
            report.client_order_id = Some(owner);
        }
        intake.checked_fills.insert(key, owner);
        Ok(())
    }

    fn observe_scoped_report(
        &self,
        private: &PrivateState,
        cache: &Cache,
        registry: &mut FillRegistry,
        report: &FillReport,
        recorded: Option<ClientOrderId>,
    ) -> Option<ReportFillOwner> {
        if context::fill_conflicts(registry, report) {
            return None;
        }
        let terms = context::terms_of(report);
        let mapped = cache.client_order_id(&report.venue_order_id).copied();
        let bound = private.bindings.get(&report.venue_order_id);
        let named = report.client_order_id.or(mapped).or(bound);
        if report.account_id != self.core.account_id
            || [mapped, bound, recorded].into_iter().flatten().any(|id| Some(id) != named)
        {
            return None;
        }
        let retained = registry.owned_report_client(named, report.trade_id, terms);
        let attributed = named.or(retained);
        let client =
            attributed.unwrap_or_else(|| ClientOrderId::from(report.venue_order_id.as_str()));
        self.route(cache, client, report.venue_order_id).ok()?;

        let cached = cache.order_ref(&client);
        let local = private.orders.get(&client).map(|context| &context.order);
        let mut owned = retained.is_some();
        for order in cached.as_deref().into_iter().chain(local) {
            if order.instrument_id() != report.instrument_id
                || order.order_side() != report.order_side
                || order.account_id().is_some_and(|id| id != report.account_id)
                || order
                    .venue_order_id()
                    .is_some_and(|venue| venue != report.venue_order_id)
            {
                return None;
            }
            owned |= !order.strategy_id().is_external();
        }
        if owned {
            let id = attributed?;
            if recorded.is_none() {
                registry.observe_report(id, report.trade_id, terms);
            }
            Some(ReportFillOwner::Owned(id))
        } else if !position_excluded(&self.instrument_ids, report.instrument_id.symbol.as_str()) {
            Some(ReportFillOwner::External(client))
        } else {
            None
        }
    }

    fn admit_reports(
        &self,
        orders: &[OrderStatusReport],
        fills: &[FillReport],
        converted: Option<&ReportIntake>,
        historical: Option<(
            &KalshiExecutionSnapshot,
            &mut ReportIntake,
            &HashSet<VenueOrderId>,
        )>,
    ) -> anyhow::Result<()> {
        let mut private = self
            .private
            .lock()
            .expect("private state lock is not poisoned");
        let cache = self.core.cache();
        let converted = historical
            .as_ref()
            .map(|(_, intake, _)| &**intake)
            .or(converted);
        let fill_owners = {
            let mut registry = private.registry.lock().expect("fill registry");
            let mut owners = HashMap::new();
            for report in fills {
                anyhow::ensure!(
                    !context::fill_conflicts(&registry, report),
                    "fill report conflicts with the named private fill notice"
                );
                anyhow::ensure!(
                    registry.observe_owner_agreement(
                        report.client_order_id,
                        report.trade_id,
                        Some(report.venue_order_id),
                        Some(report.instrument_id),
                    ),
                    "fill report conflicts with retained execution ownership"
                );
                let key = (report.venue_order_id, report.trade_id);
                let recorded = converted.and_then(|intake| intake.checked_fills.get(&key));
                let Some(&recorded) = recorded else { continue };
                let owner =
                    self.observe_scoped_report(&private, &cache, &mut registry, report, recorded);
                anyhow::ensure!(
                    recorded.is_none() || matches!(owner, Some(ReportFillOwner::Owned(_))),
                    "cached fill identity mismatch"
                );
                owners.extend(owner.map(|owner| (key, owner)));
            }
            owners
        };
        let unsettled = private.ledger.unsettled_amount()?;
        let mut refresh_due = false;
        let result = if let Some((snapshot, intake, omitted)) = historical {
            let mut active = ReportTrades::default();
            let through = if omitted.is_empty() {
                Ok(None)
            } else {
                self.validate_historical_omissions(
                    &private,
                    snapshot,
                    (intake.recovery_start.expect("mass report recovery start"), omitted),
                    orders,
                    fills,
                    (&cache, &mut active),
                )
                .map(Some)
            };
            let mut recheck = |private: &PrivateState, registry: &mut FillRegistry| {
                self.recheck_report_intake(private, Some(&cache), registry, intake, None);
                refresh_due = std::mem::take(&mut intake.refresh_due);
                self.check_omission_ownership(private, &cache, registry, snapshot, intake, omitted)
            };
            private.admit_reports(
                &cache,
                orders,
                fills,
                &fill_owners,
                Some(ReportOmissions {
                    orders: omitted,
                    through,
                    recheck: &mut recheck,
                    active,
                }),
                false,
            )
        } else {
            private.admit_reports(&cache, orders, fills, &fill_owners, None, fills.is_empty())
        };
        if result.is_err()
            && private
                .barrier
                .lock()
                .expect("settlement barrier lock")
                .is_blocked()
        {
            self.ready.store(false, Ordering::Release);
        }
        let cash = if private.ledger.unsettled_amount()? != unsettled {
            private.publish_balance(&self.emitter, false, false)
        } else {
            Ok(())
        };
        drop(private);
        self.wake_report_recovery(refresh_due);
        result.and(cash)
    }

    fn start_settlement_timer(&mut self) {
        if self.settlement_timer.is_some() {
            return;
        }

        let Some(sender) = try_get_time_event_sender() else {
            return;
        };

        let account = self.core.account_id;
        let cache_view = self.cache.clone();
        let private = Arc::downgrade(&self.private);
        let callback = TimeEventCallback::RustLocal(Rc::new(move |_| {
            if let Some(private) = private.upgrade()
                && let Ok(cache) = cache_view.try_borrow()
            {
                private.lock().expect("private state lock").observe_cached(&cache, account);
            }
        }));

        let mut timer = LiveTimer::new(
            ustr::Ustr::from(format!("kalshi-settlement-{}", self.core.client_id).as_str()),
            NonZeroU64::new(100_000_000).expect("nonzero interval"),
            self.clock.get_time_ns(),
            None,
            callback,
            false,
            Some(sender),
        );

        timer.start();
        self.settlement_timer = Some(timer);
    }

    fn refresh_binding<'a>(
        bindings: &VenueBindings,
        cache: Option<&'a Cache>,
        client: ClientId,
        account: AccountId,
        id: ClientOrderId,
    ) -> Option<OrderRef<'a>> {
        if let Some(cache) = cache
            && cache.client_id(&id) == Some(&client)
            && let Some(order) = cache.order_ref(&id)
            && order.account_id() == Some(account)
            && order.instrument_id().venue == *KALSHI_VENUE
            && let Some(venue) = order.venue_order_id()
            && cache.venue_order_id(&id) == Some(&venue)
            && cache.client_order_id(&venue) == Some(&id)
        {
            bindings.install(venue, &order, Some(account));
            Some(order)
        } else {
            bindings.revoke(id);
            None
        }
    }

    fn restore_cache(&self) -> anyhow::Result<()> {
        let cache = self.core.cache();
        if let Some(account) = cache.account_owned(&self.core.account_id) {
            anyhow::ensure!(
                matches!(account, AccountAny::Cash(ref account) if !account.base.calculate_account_state && !account.allow_borrowing),
                "Kalshi bootstrap requires reported Cash without borrowing"
            );
        }

        let mut private = self
            .private
            .lock()
            .expect("private state lock is not poisoned");
        private.bump_accounting_base();
        private.invalidate();

        private.bindings.clear_authority();
        let orders: Vec<_> = cache
            .orders(Some(&KALSHI_VENUE), None, None, None, None)
            .into_iter()
            .filter(|order| {
                cache.client_id(&order.client_order_id()) == Some(&self.core.client_id)
                    && order
                        .account_id()
                        .is_none_or(|id| id == self.core.account_id)
            })
            .collect();

        if orders
            .iter()
            .any(|order| private.requires_rebase(&order.cloned()))
        {
            private.rebase();
        }

        for order in orders {
            let in_balance_scope =
                if let Some(definition) = cache.instrument(&order.instrument_id()) {
                    Self::apply_instrument(
                        self.config.exchange_index,
                        &self.definitions,
                        definition.clone(),
                        None,
                    )?
                } else {
                    false
                };
            private.restore_order(
                order.cloned(),
                in_balance_scope.then_some(self.core.account_id),
            );
            Self::refresh_binding(
                &private.bindings,
                Some(&cache),
                self.core.client_id,
                self.core.account_id,
                order.client_order_id(),
            );
        }

        let open_positions = cache.positions_open(
            Some(&KALSHI_VENUE),
            None,
            None,
            Some(&self.core.account_id),
            None,
        );
        let seeding = private.positions_need_seed();
        let seed_records = if seeding {
            open_positions
                .iter()
                .map(|position| {
                    let corrections = position
                        .events
                        .iter()
                        .filter_map(|fill| {
                            let tagged = cache.order(&fill.client_order_id).is_some_and(|order| {
                                order.tags().is_some_and(|tags| {
                                    tags.iter()
                                        .any(|tag| tag.as_str() == RECONCILIATION_ORDER_TAG)
                                })
                            });
                            tagged.then_some(fill.ts_event)
                        })
                        .collect();
                    context::SeedPositionRecord {
                        account: position.account_id,
                        instrument: position.instrument_id,
                        trades: position
                            .trade_ids
                            .iter()
                            .map(|trade| {
                                let witness = position
                                    .events
                                    .iter()
                                    .find(|event| event.trade_id == *trade)
                                    .and_then(|event| {
                                        fill_registry::FillTerms::from_event(event)
                                            .map(|receipt| (event.client_order_id, receipt))
                                    });
                                (*trade, witness)
                            })
                            .collect(),
                        corrections,
                    }
                })
                .collect()
        } else {
            Vec::new()
        };
        let seeded_nets: Vec<_> = open_positions
            .iter()
            .map(|position| {
                (
                    position.instrument_id,
                    position.signed_decimal_qty(),
                    position.ts_last,
                )
            })
            .collect();
        drop(open_positions);
        private.seed_positions(seeded_nets)?;
        if seeding {
            private.remember_seed(seed_records);
        }

        // Registry fill debt, not SettlementBarrier.reports. Design:592.
        private.observe_cached(&cache, self.core.account_id);
        Ok(())
    }
}

impl KalshiExecutionClient {
    fn subscribe_instruments(&mut self) {
        if self.instrument_subscription.is_some() {
            return;
        }

        let exchange_index = self.config.exchange_index;
        let definitions = Arc::clone(&self.definitions);
        self.instrument_subscription = Some(InstrumentSubscription::new(
            get_instruments_pattern(self.venue()),
            TypedHandler::from(move |instrument: &InstrumentAny| {
                let _ =
                    Self::apply_instrument(exchange_index, &definitions, instrument.clone(), None);
            }),
        ));
    }

    fn apply_instrument(
        exchange_index: u32,
        definitions: &InstrumentDefinitions,
        instrument: InstrumentAny,
        data_sender: Option<&EventSender<DataEvent>>,
    ) -> anyhow::Result<bool> {
        let InstrumentAny::BinaryOption(instrument) = instrument else {
            return Ok(false);
        };

        if instrument.id.venue != *KALSHI_VENUE
            || validate_definition(&instrument, exchange_index).is_err()
        {
            return Ok(false);
        }

        let mut definitions = definitions
            .write()
            .expect("instrument definitions lock is not poisoned");

        let current = definitions.get(&instrument.id);
        if current.is_none_or(|current| current.ts_init <= instrument.ts_init) {
            if current.is_none()
                && let Some(sender) = data_sender
            {
                let data = InstrumentAny::BinaryOption(instrument.clone()).into();
                sender
                    .send(DataEvent::Data(data))
                    .map_err(|_| anyhow::anyhow!("private instrument receiver closed"))?;
            }
            definitions.insert(instrument.id, instrument);
        }
        Ok(true)
    }

    fn account_refresh(&self) -> anyhow::Result<AccountRefresh> {
        anyhow::ensure!(
            self.refresh
                .as_ref()
                .is_some_and(|sender| !sender.is_closed()),
            "Kalshi account bootstrap is not active"
        );
        Ok(AccountRefresh {
            config: self.config.clone(),
            http: self.http.clone(),
            emitter: self.emitter.clone(),
            state: Arc::clone(&self.private),
            ws: self
                .ws_client
                .clone()
                .context("Kalshi account transport is not installed")?,
            cancellation: self.session_tasks.cancellation_token(),
            ready: Arc::clone(&self.ready),
        })
    }

    fn stop_session(&mut self) {
        self.session_tasks.begin_shutdown();
        self.core.set_stopped();
        self.core.set_disconnected();
        self.ready.store(false, Ordering::Release);

        {
            let mut state = self
                .private
                .lock()
                .expect("private state lock is not poisoned");
            state.startup_cash = None;
            state.invalidate();
            state.startup_initialized = None;
        }

        if let Some(mut timer) = self.settlement_timer.take() {
            timer.cancel();
        }

        self.command_tasks.begin_shutdown();
        self.refresh.take();
        self.ws_client = None;

        if let Some(registration) = &self.settlement_registration {
            registration.set_transport(None);
        }
    }

    fn scoped_intake(&self) -> ExecutionIntake {
        let state = self.private.lock().expect("private state lock");
        let intake = ScopedIntake {
            scope: self.config.account_query(),
            account: self.core.account_id,
            instruments: Arc::clone(&self.instrument_ids),
            opening: self.opening_window.map(|opening| opening.instrument_id()),
            definitions: Arc::clone(&self.definitions),
            bindings: state.bindings.clone(),
            registry: Arc::clone(&state.registry),
            ready: Arc::clone(&self.ready),
        };
        Arc::new(move |message| intake.admit(message))
    }
}

#[async_trait(?Send)]
impl ExecutionClient for KalshiExecutionClient {
    fn is_connected(&self) -> bool {
        // Literal passive read on every path and in every build. No poll counter,
        // mutex write, hydration, barrier wait, or refresh. Hydration stays on
        // restore, the owner timer, and the decline lookup.
        // Design:45, Design:57, Design:99, Design:100, Design:148, root 6.
        if self
            .private
            .lock()
            .expect("private state lock is not poisoned")
            .barrier
            .lock()
            .expect("settlement barrier lock")
            .is_blocked()
        {
            return false;
        }

        if !self.core.is_connected()
            || !self
                .ws_client
                .as_ref()
                .is_some_and(KalshiWebSocketClient::is_active)
        {
            return false;
        }

        let private = self
            .private
            .lock()
            .expect("private state lock is not poisoned");

        if !self.ready.load(Ordering::Acquire)
            || !private.batches_blocking_admission.is_empty()
            || private.epoch.is_none()
            || private.epoch
                != self
                    .ws_client
                    .as_ref()
                    .and_then(KalshiWebSocketClient::connection_epoch)
        {
            return false;
        }

        let session = private.session.clone();
        drop(private);
        self.core
            .cache()
            .account(&self.core.account_id)
            .and_then(|account| account.last_event())
            .and_then(|event| event.info)
            .and_then(|info| {
                info.get("kalshi_session")
                    .and_then(serde_json::Value::as_str)
                    .map(String::from)
            })
            .is_some_and(|value| value == session)
    }

    fn requires_authoritative_fills(&self) -> bool {
        true
    }

    fn client_id(&self) -> ClientId {
        self.core.client_id
    }

    fn account_id(&self) -> AccountId {
        self.core.account_id
    }

    fn venue(&self) -> Venue {
        *KALSHI_VENUE
    }

    fn on_instrument(&mut self, instrument: InstrumentAny) {
        let _ = Self::apply_instrument(
            self.config.exchange_index,
            &self.definitions,
            instrument,
            None,
        );
    }

    fn oms_type(&self) -> OmsType {
        OmsType::Netting
    }

    fn get_account(&self) -> Option<AccountAny> {
        self.core.cache().account_owned(&self.core.account_id)
    }

    fn retain_unresolved_submissions(&self) -> bool {
        true
    }

    fn provides_bulk_position_coverage(&self, _instrument_id: InstrumentId) -> bool {
        false
    }

    fn calculate_commission(
        &self,
        _instrument: &InstrumentAny,
        _last_qty: Quantity,
        _last_px: Price,
        _liquidity_side: LiquiditySide,
    ) -> anyhow::Result<Option<Money>> {
        anyhow::bail!("Kalshi reconciliation requires an authoritative fill fee")
    }

    fn generate_account_state(
        &self,
        balances: Vec<AccountBalance>,
        margins: Vec<MarginBalance>,
        reported: bool,
        ts_event: UnixNanos,
        info: Option<Params>,
    ) -> anyhow::Result<()> {
        self.emitter
            .try_emit_account_state(balances, margins, reported, ts_event, info)
    }

    fn start(&mut self) -> anyhow::Result<()> {
        anyhow::ensure!(!self.disposed, "Kalshi execution client is disposed");
        let sender = try_get_exec_event_sender().context("execution sender is not installed")?;
        self.emitter.set_sender(sender);

        if self.settlement_registration.is_none()
            && let Some(sender) = try_get_data_event_sender()
        {
            self.settlement_registration = Some(Registration::native(
                sender,
                &self.private,
                self.ws_client.clone(),
            ));
        }

        self.start_settlement_timer();
        self.core.set_started();
        self.subscribe_instruments();
        Ok(())
    }

    fn stop(&mut self) -> anyhow::Result<()> {
        self.instrument_subscription.take();
        self.stop_session();
        Ok(())
    }

    fn reset(&mut self) -> anyhow::Result<()> {
        self.stop()?;
        self.definitions = Arc::default();
        Ok(())
    }

    fn dispose(&mut self) -> anyhow::Result<()> {
        self.reset()?;
        self.release_fill_watch();
        self.release_account_watch();
        self.settlement_registration = None;
        self.disposed = true;
        Ok(())
    }

    async fn connect(&mut self) -> anyhow::Result<()> {
        let started_at = self.clock.get_time_ns();
        anyhow::ensure!(!self.disposed, "Kalshi execution client is disposed");
        anyhow::ensure!(
            self.emitter.is_initialized(),
            "Kalshi bootstrap requires an execution sender"
        );
        self.subscribe_instruments();

        if self.core.is_connected()
            && self
                .ws_client
                .as_ref()
                .is_some_and(KalshiWebSocketClient::is_active)
        {
            return Ok(());
        }

        self.stop_session();
        self.finish_shutdown().await?;
        self.session_tasks.start_generation()?;
        self.command_tasks.start_generation()?;
        self.restore_cache()?;
        let data_sender = try_get_data_event_sender();
        let instruments = {
            let cache = self.core.cache();
            for id in self.instrument_ids.iter() {
                if let Some(definition) = cache.instrument(id) {
                    Self::apply_instrument(
                        self.config.exchange_index,
                        &self.definitions,
                        definition.clone(),
                        data_sender.as_ref(),
                    )?;
                }
            }
            cache
                .instruments(&KALSHI_VENUE, None)
                .iter()
                .map(|instrument| instrument.id())
                .collect()
        };
        self.start_settlement_timer();

        let (ws_client, receiver) =
            KalshiWebSocketClient::new_execution(self.transport.clone(), self.scoped_intake())?;
        for channel in [
            KalshiChannel::UserOrders,
            KalshiChannel::Fill,
            KalshiChannel::MarketPositions,
        ] {
            ws_client.subscribe(KalshiSubscription {
                channel,
                market_tickers: if channel == KalshiChannel::MarketPositions {
                    self.instrument_ids
                        .iter()
                        .map(|id| id.symbol.to_string())
                        .collect()
                } else {
                    Vec::new()
                },
            })?;
        }

        let (requests, pending) = tokio::sync::mpsc::unbounded_channel();
        let (startup, initialized) = tokio::sync::oneshot::channel();
        let private = Arc::clone(&self.private);
        let ready = Arc::clone(&self.ready);
        let guard = TaskGroupGuard::new(&[&self.session_tasks, &self.command_tasks], move || {
            ready.store(false, Ordering::Release);
            let mut state = private.lock().expect("private state lock");
            state.startup_cash = None;
            state.startup_initialized = None;
            state.invalidate();
        });

        let stream = PrivateStream {
            config: self.config.clone(),
            http: self.http.clone(),
            emitter: self.emitter.clone(),
            data_sender,
            state: Arc::clone(&self.private),
            definitions: Arc::clone(&self.definitions),
            instrument_ids: Arc::clone(&self.instrument_ids),
            instruments,
            ready: Arc::clone(&self.ready),
            ws_client: ws_client.clone(),
        };

        let cash = StartupCash::new(started_at);
        {
            let mut state = self
                .private
                .lock()
                .expect("private state lock is not poisoned");
            state.startup_cash = Some(cash);
        }

        self.install_fill_watch();
        let wake = requests.clone();
        self.private
            .lock()
            .expect("private state lock is not poisoned")
            .registry
            .lock()
            .expect("fill registry")
            .set_wake(Arc::new(move |_| {
                let _ = wake.send(PrivateStreamCommand::Application);
            }));
        self.session_tasks.spawn(stream.run(
            receiver,
            pending,
            self.session_tasks.cancellation_token(),
            startup,
        ))?;
        self.refresh = Some(requests);
        self.ws_client = Some(ws_client.clone());

        if let Some(registration) = &self.settlement_registration {
            registration.set_transport(Some(ws_client.clone()));
        }

        // Bind the account subscription to the current command channel.
        self.release_account_watch();
        self.install_account_watch();
        let result = async {
            ws_client.connect().await?;
            let refresh = self.account_refresh()?;
            nautilus_common::live::dst::time::timeout(
                Duration::from_secs(self.config.ws_timeout_secs),
                async {
                    initialized.await.context("Kalshi bootstrap stopped")??;
                    let (completion, observed) = tokio::sync::oneshot::channel();
                    {
                        let mut state = self.private.lock().expect("private state lock");
                        state
                            .startup_cash
                            .as_mut()
                            .context("Kalshi startup context missing")?
                            .completion = Some(completion);
                    }
                    anyhow::ensure!(
                        refresh.refresh(true).await?,
                        "Kalshi opening account refresh was suppressed"
                    );
                    observed
                        .await
                        .context("Kalshi bootstrap account observation stopped")??;
                    let mut state = self.private.lock().expect("private state lock");
                    ws_client.with_producer_epoch(|epoch| {
                        anyhow::ensure!(
                            state.opening_cash_observed(epoch),
                            "Kalshi bootstrap account observation became stale"
                        );
                        self.core.set_started();
                        self.core.set_connected();
                        state.startup_cash = None;
                        Ok::<_, anyhow::Error>(())
                    })
                },
            )
            .await
            .context("Kalshi bootstrap timed out")??;
            self.session_tasks.spawn(refresh.run_idle())?;
            Ok::<_, anyhow::Error>(())
        }
        .await;

        if let Err(e) = result {
            drop(guard);
            self.stop_session();
            self.finish_shutdown().await?;
            return Err(e);
        }

        guard.disarm();
        Ok(())
    }

    async fn disconnect(&mut self) -> anyhow::Result<()> {
        self.stop_session();
        self.finish_shutdown().await?;
        Ok(())
    }

    fn submit_order(&self, cmd: SubmitOrder) -> anyhow::Result<()> {
        let mut order = self.submission_order(&cmd)?;
        if order.order_list_id().is_some() {
            self.private
                .lock()
                .expect("private state lock is not poisoned")
                .deny_submission(
                    &mut order,
                    "VALIDATION_FAILED: unsupported Kalshi limit instruction combination",
                    &self.emitter,
                )?;
            return Ok(());
        }

        if let Some(submission) = self.submission(order, &cmd)?
            && let Err(e) = self.command_tasks.spawn(submission.run())
        {
            log::warn!("Kalshi submission task was not registered: {e}");
        }

        Ok(())
    }

    fn submit_order_list(&self, cmd: SubmitOrderList) -> anyhow::Result<()> {
        cmd.order_list.validate()?;
        anyhow::ensure!(
            cmd.order_list.strategy_id == cmd.strategy_id
                && cmd.instrument_id == cmd.order_list.instrument_id
                && cmd.exec_algorithm_id.is_none()
                && cmd.order_inits.len() == cmd.order_list.client_order_ids.len(),
            "Kalshi order-list identity mismatch"
        );

        if !self
            .private
            .lock()
            .expect("private state lock is not poisoned")
            .batches
            .insert(cmd.command_id)
        {
            return Ok(());
        }

        let mut children = Vec::new();

        for (id, init) in cmd.order_list.client_order_ids.iter().zip(&cmd.order_inits) {
            anyhow::ensure!(
                *id == init.client_order_id,
                "Kalshi order-list child identity mismatch"
            );

            let child = SubmitOrder::new(
                cmd.trader_id,
                cmd.client_id,
                cmd.strategy_id,
                init.instrument_id,
                *id,
                init.clone(),
                None,
                cmd.position_id,
                cmd.params.clone(),
                cmd.command_id,
                cmd.ts_init,
                cmd.correlation_id,
            );

            let order = self.submission_order(&child)?;
            children.push((order, child));
        }

        let mut submissions = Vec::new();

        let prepared = (|| -> anyhow::Result<()> {
            for (order, child) in &children {
                submissions.push(
                    self.submission(order.clone(), child)?
                        .context("Kalshi order-list child failed validation")?,
                );
            }

            Ok(())
        })();

        if let Err(e) = prepared {
            let reason = format!("VALIDATION_FAILED: {e}");
            for child in &mut submissions {
                child.deny(&reason);
            }

            drop(submissions);
            let mut state = self
                .private
                .lock()
                .expect("private state lock is not poisoned");

            for (mut order, _) in children {
                if !state.orders.contains_key(&order.client_order_id()) {
                    state.deny_submission(&mut order, &reason, &self.emitter)?;
                }
            }

            return Ok(());
        }

        if let Err(e) = self.command_tasks.spawn(
            batch::SubmissionBatch {
                submissions,
                command: cmd.command_id,
            }
            .run(),
        ) {
            log::warn!("Kalshi order-list task was not registered: {e}");
        }

        Ok(())
    }

    fn modify_order(&self, cmd: ModifyOrder) -> anyhow::Result<()> {
        self.mutate(&Command::Modify(cmd))
    }

    fn batch_modify_orders(&self, _cmd: BatchModifyOrders) -> anyhow::Result<()> {
        anyhow::bail!("Kalshi batch modification is not available")
    }

    fn cancel_order(&self, cmd: CancelOrder) -> anyhow::Result<()> {
        self.mutate(&Command::Cancel(cmd))
    }

    fn cancel_all_orders(&self, cmd: CancelAllOrders) -> anyhow::Result<()> {
        let command_id = cmd.causation_id.unwrap_or(cmd.command_id);
        anyhow::ensure!(
            cmd.trader_id == self.core.trader_id
                && cmd.client_id.is_none_or(|id| id == self.core.client_id)
                && cmd.params.as_ref().is_none_or(|params| params.is_empty()),
            "Kalshi cancel-all identity or parameters mismatch"
        );
        let cache = self.core.cache();
        let state = self
            .private
            .lock()
            .expect("private state lock is not poisoned");

        if state.batches.contains(&command_id) {
            return Ok(());
        }

        let mut cancels = Vec::new();

        for cached in cache.orders(
            Some(&KALSHI_VENUE),
            Some(&cmd.instrument_id),
            Some(&cmd.strategy_id),
            None,
            cmd.order_side,
        ) {
            let id = cached.client_order_id();
            let cached = cached.cloned();
            let order = Self::claimed_order(&state, &cached);

            if order.is_closed()
                || order.is_emulated()
                || order.exec_algorithm_id().is_some()
                || cache.client_id(&id) != Some(&self.core.client_id)
                || order
                    .account_id()
                    .is_some_and(|id| id != self.core.account_id)
                || order.trader_id() != cmd.trader_id
                || order.strategy_id() != cmd.strategy_id
                || order.instrument_id() != cmd.instrument_id
                || cmd
                    .order_side
                    .is_some_and(|side| side != order.order_side())
                || !state.orders.contains_key(&id) && !state.submissions.contains(&id)
            {
                continue;
            }

            let cancel = CancelOrder::new(
                cmd.trader_id,
                Some(self.core.client_id),
                cmd.strategy_id,
                order.instrument_id(),
                id,
                order.venue_order_id(),
                UUID4::new(),
                cmd.ts_init,
                cmd.params.clone(),
                cmd.correlation_id.or(Some(cmd.command_id)),
            );

            cancels.push(cancel);
        }

        drop(state);
        drop(cache);
        cancels.sort_by_key(|child| child.client_order_id);
        self.cancel_batch(cancels, command_id)
    }

    fn batch_cancel_orders(&self, cmd: BatchCancelOrders) -> anyhow::Result<()> {
        anyhow::ensure!(
            cmd.trader_id == self.core.trader_id
                && cmd.client_id.is_none_or(|id| id == self.core.client_id)
                && cmd.params.as_ref().is_none_or(|params| params.is_empty())
                && cmd
                    .cancels
                    .iter()
                    .all(|child| child.trader_id == cmd.trader_id
                        && child.strategy_id == cmd.strategy_id
                        && child.instrument_id == cmd.instrument_id),
            "Kalshi batch cancellation identity or parameters mismatch"
        );
        self.cancel_batch(cmd.cancels, cmd.command_id)
    }

    fn query_account(&self, cmd: QueryAccount) -> anyhow::Result<()> {
        anyhow::ensure!(
            cmd.account_id == self.core.account_id
                && cmd.trader_id == self.core.trader_id
                && cmd.client_id.is_none_or(|id| id == self.core.client_id)
                && cmd.params.is_none(),
            "Kalshi account query identity or parameters mismatch"
        );
        let refresh = self.account_refresh()?;
        self.session_tasks.spawn(async move {
            if let Err(e) = refresh.refresh(false).await {
                log::warn!("Kalshi account query failed: {e:#}");
            }
        })?;
        Ok(())
    }

    fn query_order(&self, cmd: QueryOrder) -> anyhow::Result<()> {
        let cache = self.cache.try_borrow()?;
        let order =
            cache.order_ref(&cmd.client_order_id).context("Kalshi queried order missing")?;
        anyhow::ensure!(
            cmd.trader_id == self.core.trader_id
                && cmd.strategy_id == order.strategy_id()
                && cmd.instrument_id == order.instrument_id()
                && cmd.client_id.is_none_or(|id| id == self.core.client_id)
                && cmd
                    .venue_order_id
                    .zip(order.venue_order_id())
                    .is_none_or(|(requested, actual)| requested == actual)
                && order
                    .account_id()
                    .is_none_or(|id| id == self.core.account_id)
                && cmd.params.is_none()
                && cache.client_id(&cmd.client_order_id) == Some(&self.core.client_id),
            "Kalshi order query identity or parameters mismatch"
        );
        let mut private = self.private.lock().expect("private state lock");
        if order.account_id() == Some(self.core.account_id)
            && let Some(venue) = order.venue_order_id()
            && cache.venue_order_id(&cmd.client_order_id) == Some(&venue)
            && cache.client_order_id(&venue) == Some(&cmd.client_order_id)
        {
            private.bindings.install(venue, &order, Some(self.core.account_id));
        }
        if private.mutations.is_empty() {
            self.ready.store(false, Ordering::Release);
            private.bump_accounting_base();
            private.invalidate();
        }
        drop(private);
        drop(order);
        drop(cache);
        self.refresh
            .as_ref()
            .context("Kalshi account bootstrap is not active")?
            .send(PrivateStreamCommand::Refresh)
            .map_err(|_| anyhow::anyhow!("Kalshi private recovery stopped"))
    }

    async fn generate_order_status_report(
        &self,
        cmd: &GenerateOrderStatusReport,
    ) -> anyhow::Result<Option<OrderStatusReport>> {
        let max_pages = validate_request(cmd.params.as_ref(), None, None)?;
        anyhow::ensure!(
            cmd.client_order_id.is_some() || cmd.venue_order_id.is_some(),
            "targeted order report requires an order identity"
        );

        if let Some(id) = cmd.instrument_id {
            parse_ticker(id)?;
        }

        let (client_order_id, venue_order_id) = {
            let cache = self.core.cache();
            let client_order_id = cmd.client_order_id.or_else(|| {
                cmd.venue_order_id
                    .and_then(|id| cache.client_order_id(&id).copied())
            });
            let forward = client_order_id.and_then(|id| cache.venue_order_id(&id).copied());
            let cached = client_order_id.and_then(|id| cache.order_ref(&id));

            anyhow::ensure!(
                cached.as_deref().is_none_or(|order| {
                    cmd.instrument_id
                        .is_none_or(|id| id == order.instrument_id())
                        && order
                            .account_id()
                            .is_none_or(|id| id == self.core.account_id)
                }) && client_order_id
                    .and_then(|id| cache.client_id(&id))
                    .is_none_or(|id| *id == self.core.client_id),
                "targeted order cache identity mismatch"
            );

            let cached_venue = cached.as_deref().and_then(Order::venue_order_id);
            let venue_order_id = cmd.venue_order_id.or(forward).or(cached_venue);

            if let Some(venue) = venue_order_id {
                anyhow::ensure!(
                    forward.is_none_or(|id| id == venue)
                        && cached_venue.is_none_or(|id| id == venue)
                        && cache
                            .client_order_id(&venue)
                            .is_none_or(|id| Some(*id) == client_order_id),
                    "targeted order cache identity mismatch"
                );
            }

            (client_order_id, venue_order_id)
        };

        let ts_init = self.clock.get_time_ns();
        let account = self.config.account_query();
        let direct = if let Some(id) = venue_order_id {
            match self.http.get_order(id.as_str()).await {
                Ok(response) => {
                    validate_order_scope(&response.order, &account, false)?;
                    Some(response.order)
                }
                Err(
                    KalshiHttpError::Status(404)
                    | KalshiHttpError::Http { status: 404, .. }
                    | KalshiHttpError::Venue { status: 404, .. },
                ) => None,
                Err(e) => return Err(e.into()),
            }
        } else {
            None
        };

        let (value, actual_client) = if let Some(value) = direct {
            let actual_client = self.client_order_id(&value)?;
            (value, actual_client)
        } else {
            // Keep the fallback account-wide so a contradictory identity remains visible
            let records = collect_orders(&self.http, &account, None, max_pages).await?;
            let mut matched = None;

            for value in records.into_values() {
                let actual_client = self.client_order_id(&value)?;

                if cmd
                    .venue_order_id
                    .is_some_and(|id| id.as_str() == value.order_id)
                    || cmd
                        .client_order_id
                        .is_some_and(|id| Some(id) == actual_client)
                {
                    anyhow::ensure!(matched.is_none(), "targeted order identities are ambiguous");
                    matched = Some((value, actual_client));
                }
            }

            let Some(matched) = matched else {
                return Ok(None);
            };
            matched
        };

        anyhow::ensure!(
            venue_order_id.is_none_or(|id| id.as_str() == value.order_id)
                && client_order_id.is_none_or(|id| Some(id) == actual_client)
                && cmd.instrument_id.is_none_or(
                    |id| parse_instrument_id(&value.ticker).is_ok_and(|actual| actual == id)
                ),
            "targeted order identity mismatch"
        );
        let report = self
            .order_report_aggregate(&value, ts_init, max_pages, None, true)
            .await?
            .context("order command metadata or canceled total is not authoritative")?;
        self.admit_reports(std::slice::from_ref(&report), &[], None, None)?;
        Ok(Some(report))
    }

    async fn generate_order_status_reports(
        &self,
        cmd: &GenerateOrderStatusReports,
    ) -> anyhow::Result<Vec<OrderStatusReport>> {
        let max_pages = validate_request(cmd.params.as_ref(), cmd.start, cmd.end)?;
        if let Some(id) = cmd.instrument_id {
            parse_ticker(id)?;
        }

        let ts_init = self.clock.get_time_ns();
        let account = self.config.account_query();
        let ticker = cmd.instrument_id.as_ref().map(|id| id.symbol.as_str());

        let records = if cmd.open_only {
            collect_resting_orders(&self.http, &account, ticker, max_pages).await?
        } else {
            collect_orders(&self.http, &account, ticker, max_pages).await?
        };

        let mut reports = Vec::new();
        let mut omitted = 0;

        for value in records.values() {
            if cmd
                .instrument_id
                .is_some_and(|id| id.symbol.as_str() != value.ticker)
                || cmd.open_only && value.status != VenueOrderStatus::Resting
            {
                continue;
            }

            if value.status != VenueOrderStatus::Resting
                && !order_in_window(value, cmd.start, cmd.end)?
            {
                continue;
            }

            match self.order_report_aggregate(value, ts_init, max_pages, None, false).await? {
                Some(report) => reports.push(report),
                None => omitted += 1,
            }
        }

        if omitted > 0 {
            log::warn!(
                "Kalshi bulk order reports omit {omitted} unfilled external order(s), command metadata unavailable"
            );
        }

        reports.sort_by_key(|report| report.venue_order_id);
        self.admit_reports(&reports, &[], None, None)?;
        Ok(reports)
    }

    async fn generate_fill_reports(
        &self,
        cmd: GenerateFillReports,
    ) -> anyhow::Result<Vec<FillReport>> {
        let max_pages = validate_request(cmd.params.as_ref(), cmd.start, cmd.end)?;
        if let Some(id) = cmd.instrument_id {
            parse_ticker(id)?;
        }

        let ts_init = self.clock.get_time_ns();
        let cutoff = self.http.get_historical_cutoff().await?;
        let ticker = cmd.instrument_id.as_ref().map(|id| id.symbol.as_str());
        let end = (cmd.start.is_some() || cmd.end.is_some())
            .then(|| cmd.end.unwrap_or(ts_init).min(ts_init));
        let orders = collect_orders_window(
            &self.http,
            &self.config.account_query(),
            ticker,
            None,
            end,
            max_pages,
        )
        .await?;

        let query = FillsQuery {
            ticker: ticker.map(String::from),
            order_id: cmd.venue_order_id.map(|id| id.to_string()),
            exchange_index: self.config.exchange_index,
            subaccount: self.config.subaccount,
            ..Default::default()
        };

        let mut intake = ReportIntake::default();
        let fills = collect_fills_with(
            &self.http,
            &query,
            cmd.start,
            ts_init,
            &cutoff,
            max_pages,
            end,
            |page| self.retain_report_page(|id| orders.get(id), page, &mut intake),
        )
        .await
        .map(|fills| fills.into_sorted());
        let (mut reports, mut orphans) = (Vec::new(), HashSet::new());
        let result = async {
            let fills = fills?;
            intake.identity_error.take().map_or(Ok(()), Err)?;
            for value in &fills {
                if let Some(order) = orders.get(&value.order_id) {
                    reports.push(self.fill_report(value, order, ts_init, &mut intake).await?);
                } else if orphans.insert(VenueOrderId::from(value.order_id.as_str())) {
                    let gap = MissingParent {
                        venue_order_id: value.order_id.as_str().into(),
                        ticker: Some(value.ticker.as_str().into()),
                        earliest: timestamp(&value.created_time).ok(),
                    };
                    log::warn!("{gap}");
                }
            }
            Ok(())
        }
        .await;
        let selected_orders = orders.values().filter(|order| {
            cmd.instrument_id
                .is_none_or(|id| id.symbol.as_str() == order.ticker)
                && cmd
                    .venue_order_id
                    .is_none_or(|id| id.as_str() == order.order_id)
        });

        let window = (cmd.start, cmd.end);
        let observed = result.is_ok().then_some(reports.as_slice());
        let gaps = result.and(fill_gaps(self, selected_orders, observed, window, &intake))?;
        reports.retain(|report| !gaps.contains(&report.venue_order_id));
        anyhow::ensure!(
            !reports.is_empty() || orphans.is_empty(),
            "fill lacks order evidence"
        );
        if let (Some(id), None, None) = (cmd.venue_order_id, cmd.start, cmd.end)
            && reports.is_empty()
        {
            let state = self.private.lock().expect("private state lock");
            let required = state.report_gap(id, cmd.instrument_id);
            anyhow::ensure!(required.is_zero(), FILL_SHORTFALL);
            let registry = state.registry.lock().expect("fill registry");
            let retained = registry.rest_rows().values().any(|row| {
                row.venue_order_id == id.as_str()
                    && ticker.is_none_or(|ticker| row.ticker == ticker)
            });
            if retained {
                anyhow::bail!(if orders.contains_key(id.as_str()) {
                    FILL_SHORTFALL
                } else {
                    "fill lacks order evidence"
                });
            }
        }
        anyhow::ensure!(!reports.is_empty() || gaps.is_empty(), FILL_SHORTFALL);
        self.admit_reports(&[], &reports, Some(&intake), None)?;
        Ok(reports)
    }

    async fn generate_position_status_reports(
        &self,
        cmd: &GeneratePositionStatusReports,
    ) -> anyhow::Result<Vec<PositionStatusReport>> {
        let max_pages = validate_request(cmd.params.as_ref(), cmd.start, cmd.end)?;
        if let Some(id) = cmd.instrument_id {
            parse_ticker(id)?;
        }

        let ts_init = self.clock.get_time_ns();
        let positions = collect_positions_current(
            &self.http,
            &self.config.account_query(),
            cmd.instrument_id.as_ref().map(|id| id.symbol.as_str()),
            max_pages,
        )
        .await?;
        let mut reports = Vec::new();

        for value in &positions {
            if cmd
                .instrument_id
                .is_some_and(|id| id.symbol.as_str() != value.ticker)
            {
                continue;
            }

            let definition = self.definition(&value.ticker, ts_init).await?;
            let report = reports::position(value, &definition, self.core.account_id, ts_init)?;
            if cmd.start.is_none_or(|start| report.ts_last >= start)
                && cmd.end.is_none_or(|end| report.ts_last <= end)
            {
                reports.push(report);
            }
        }

        Ok(reports)
    }

    async fn generate_mass_status(
        &self,
        lookback_mins: Option<u64>,
    ) -> anyhow::Result<Option<ExecutionMassStatus>> {
        let requested_at = self.clock.get_time_ns();
        let recovery_start = self
            .private
            .lock()
            .expect("private state lock is not poisoned")
            .start;
        let start = lookback_mins
            .map(DurationNanos::try_from_mins)
            .transpose()?
            .map(|duration| requested_at.saturating_sub(duration));
        let max_pages = 100;
        let mut intake = ReportIntake {
            recovery_start: Some(recovery_start),
            ..Default::default()
        };
        let (mut order_evidence, window) = (None, (start, Some(requested_at)));
        let snapshot = collect_snapshot_at(
            &self.http,
            &self.config.account_query(),
            start,
            max_pages,
            requested_at,
            |orders, page| {
                order_evidence.get_or_insert_with(|| orders.clone());
                self.retain_report_page(|id| orders.get(id), page, &mut intake);
            },
        )
        .await;
        let reports = async {
            let snapshot = snapshot?;
            self.refresh_report_intake(&mut intake, None);
            if let Some(e) = intake.identity_error.take() {
                return Err(e);
            }
            let source_orders: HashMap<_, _> = snapshot
                .orders
                .iter()
                .map(|order| (order.order_id.as_str(), order))
                .collect();
            let mut fills = Vec::new();

            for value in &snapshot.fills {
                let source = source_orders
                    .get(value.order_id.as_str())
                    .context("fill lacks order evidence")?;
                let report = self
                    .fill_report(value, source, snapshot.ts_init, &mut intake)
                    .await?;
                if report.client_order_id.is_some() {
                    self.refresh_report_intake(&mut intake, Some(report.venue_order_id));
                }
                fills.push(report);
            }

            order_evidence = None;
            let coverage = fill_gaps(self, snapshot.orders.iter(), Some(&fills), window, &intake);
            let mut orders = Vec::new();
            let mut omitted = 0;
            let mut omitted_history = HashSet::new();

            for value in &snapshot.orders {
                anyhow::ensure!(
                    timestamp(&value.last_update_time)? <= snapshot.ts_init,
                    "order changed after mass collection began"
                );

                match self
                    .order_report_aggregate(
                        value,
                        snapshot.ts_init,
                        max_pages,
                        Some((&snapshot, &mut intake)),
                        false,
                    )
                    .await?
                {
                    Some(report) => {
                        self.refresh_report_intake(&mut intake, Some(report.venue_order_id));
                        orders.push(report);
                    }
                    None if !value.fill_count_fp.0.is_zero() => {
                        omitted_history.insert(VenueOrderId::new_checked(&value.order_id)?);
                    }
                    None => omitted += 1,
                }
            }

            anyhow::ensure!(coverage?.is_empty(), FILL_SHORTFALL);

            let mut positions = Vec::new();

            for value in &snapshot.positions {
                if position_excluded(&self.instrument_ids, &value.ticker) {
                    continue;
                }
                let definition = self.definition(&value.ticker, snapshot.ts_init).await?;
                let report =
                    reports::position(value, &definition, self.core.account_id, snapshot.ts_init)?;
                anyhow::ensure!(
                    report.ts_last <= snapshot.ts_init,
                    "position changed after mass collection began"
                );
                positions.push(report);
            }

            self.restore_report_context(
                &snapshot,
                &mut intake,
                &mut orders,
                &mut fills,
                &mut omitted_history,
            )?;
            anyhow::Ok((snapshot, orders, fills, positions, omitted, omitted_history))
        }
        .await;
        let (snapshot, orders, mut fills, positions, omitted, omitted_history) = match reports {
            Ok(reports) => reports,
            Err(e) => {
                self.refresh_report_intake(&mut intake, None);
                let orders = order_evidence.iter().flat_map(HashMap::values);
                let _ = fill_gaps(self, orders, None, window, &intake);
                return Err(e);
            }
        };

        let mut mass = ExecutionMassStatus::new(
            self.core.client_id,
            self.core.account_id,
            *KALSHI_VENUE,
            snapshot.ts_init,
            None,
        );

        self.admit_reports(
            &orders,
            &fills,
            None,
            Some((&snapshot, &mut intake, &omitted_history)),
        )
        .inspect_err(|e| {
            if e.is::<RecoveryContextError>() {
                log::error!("Kalshi order recovery failed: {e}");
            }
        })?;

        if omitted > 0 {
            log::warn!(
                "Kalshi mass status omits {omitted} unfilled external order(s), reports are incomplete"
            );
        }

        if !omitted_history.is_empty() {
            fills.retain(|fill| !omitted_history.contains(&fill.venue_order_id));
            log::warn!(
                "Kalshi mass status omits {} prior-session filled order(s) and their fills, command metadata unavailable",
                omitted_history.len()
            );
        }

        mass.set_report_window(start, omitted == 0 && omitted_history.is_empty());
        mass.add_order_reports(orders);
        mass.add_fill_reports(fills);
        mass.add_position_reports(positions);
        Ok(Some(mass))
    }
}

impl KalshiExecutionClient {
    fn retain_report_page<'a>(
        &self,
        source_order: impl Fn(&str) -> Option<&'a VenueOrder>,
        page: FillPage<'_>,
        intake: &mut ReportIntake,
    ) {
        {
            let private = self
                .private
                .lock()
                .expect("private state lock is not poisoned");
            let cache = self.cache.try_borrow().ok();
            let cache = cache.as_deref();
            let mut registry = private.registry.lock().expect("fill registry");
            let mut evidence = ReportPageEvidence::default();
            for (fill, ts) in page {
                let ts = *ts;
                let source = source_order(&fill.order_id);
                let disposition = self.report_fill_disposition(
                    &private,
                    &mut registry,
                    cache,
                    fill,
                    source,
                    &mut evidence,
                );
                if let Ok(venue) = VenueOrderId::new_checked(&fill.order_id)
                    && let Some(start) = intake.recovery_start
                {
                    if matches!(disposition, Ok(ReportFill::NoLocalIndication))
                        && !intake.local_orders.contains(&venue)
                        && let Some(source) = source
                        && matches!(
                            source.status,
                            VenueOrderStatus::Executed | VenueOrderStatus::Canceled
                        )
                        && !source.fill_count_fp.0.is_zero()
                        && source.remaining_count_fp.0.is_zero()
                    {
                        match timestamp(&source.last_update_time) {
                            Ok(updated) if updated < start.min(private.start) => {
                                intake
                                    .deferred
                                    .entry(venue)
                                    .or_insert_with(|| (source.clone(), Vec::new()))
                                    .1
                                    .push((fill.clone(), ts));
                                continue;
                            }
                            Err(e) => {
                                intake.identity_error.get_or_insert(e.into());
                            }
                            Ok(_) => {}
                        }
                    }
                    intake.local_orders.insert(venue);
                }

                self.retain_owner_fill(&mut registry, fill, source, ts, disposition, intake);
            }
            self.recheck_report_intake(&private, cache, &mut registry, intake, None);
        }
        intake.recovery_requested |= intake.refresh_due;
        self.wake_report_recovery(std::mem::take(&mut intake.refresh_due));
    }

    fn retain_owner_fill(
        &self,
        registry: &mut FillRegistry,
        fill: &Fill,
        source: Option<&VenueOrder>,
        ts: UnixNanos,
        disposition: anyhow::Result<ReportFill>,
        intake: &mut ReportIntake,
    ) {
        // Parent validation can reject a conflicting client before conversion.
        if fill.fill_id == fill.trade_id
            && let Some(source) = source.filter(|source| {
                source.order_id == fill.order_id
                    && source.ticker == fill.ticker
                    && fill.market_ticker == fill.ticker
            })
            && let Ok(client) = ClientOrderId::new_checked(&source.client_order_id)
            && let Ok(trade) = TradeId::new_checked(&fill.trade_id)
            && !registry.conflicts_with_notice(trade, &fill.ticker, &fill.order_id)
            && !registry.observe_owner_agreement(
                Some(client),
                trade,
                VenueOrderId::new_checked(&fill.order_id).ok(),
                parse_instrument_id(&fill.ticker).ok(),
            )
        {
            intake.refresh_due |= self.ready.swap(false, Ordering::AcqRel);
            intake.identity_error.get_or_insert_with(|| {
                anyhow::anyhow!("fill report conflicts with retained execution ownership")
            });
            return;
        }
        // A raw disagreement with scoped Cache history is evaluated at conversion.
        // A failed collection must not open a new intake row for that execution.
        if matches!(disposition, Ok(ReportFill::ConflictingReceipt)) {
            return;
        }
        intake.refresh_due |= retain_report_evidence(
            registry,
            &self.ready,
            fill,
            ts,
            !matches!(disposition, Ok(ReportFill::PreviouslyApplied)),
        );
        if TradeId::new_checked(&fill.trade_id)
            .is_ok_and(|trade| registry.conflicts_with_notice(trade, &fill.ticker, &fill.order_id))
        {
            intake.identity_error.get_or_insert_with(|| {
                anyhow::anyhow!("fill report conflicts with the named private fill notice")
            });
            return;
        }
        match disposition {
            Ok(ReportFill::Unresolved(Some(terms))) => registry.retain_rest(
                &fill.fill_id,
                &fill.trade_id,
                &fill.ticker,
                &fill.order_id,
                ts,
                Some(terms),
            ),
            Err(e) => {
                intake.identity_error.get_or_insert(e);
            }
            _ => {}
        }
    }

    fn wake_report_recovery(&self, refresh_due: bool) {
        if refresh_due && let Some(refresh) = &self.refresh {
            let _ = refresh.send(PrivateStreamCommand::Refresh);
        }
    }

    fn refresh_report_intake(&self, intake: &mut ReportIntake, order: Option<VenueOrderId>) {
        if intake.deferred.is_empty() || order.is_some_and(|id| !intake.deferred.contains_key(&id))
        {
            return;
        }

        {
            let private = self
                .private
                .lock()
                .expect("private state lock is not poisoned");
            let cache = self.cache.try_borrow().ok();
            let mut registry = private.registry.lock().expect("fill registry");
            self.recheck_report_intake(&private, cache.as_deref(), &mut registry, intake, order);
        }
        intake.recovery_requested |= intake.refresh_due;
        self.wake_report_recovery(std::mem::take(&mut intake.refresh_due));
    }

    fn restore_report_context(
        &self,
        snapshot: &KalshiExecutionSnapshot,
        intake: &mut ReportIntake,
        orders: &mut Vec<OrderStatusReport>,
        fills: &mut [FillReport],
        omitted: &mut HashSet<VenueOrderId>,
    ) -> anyhow::Result<()> {
        if omitted.is_empty() {
            return Ok(());
        }

        for source in &snapshot.orders {
            let venue = VenueOrderId::new_checked(&source.order_id)?;
            if !omitted.contains(&venue) {
                continue;
            }

            self.refresh_report_intake(intake, Some(venue));
            let cache = self.core.cache();
            let private = self.private.lock().expect("private state lock");
            let resolved = self.report_order_identity(&private, Some(&cache), source)?;
            let Some(cached) = resolved.cached.as_deref() else {
                continue;
            };
            let definitions = self.definitions.read().expect("instrument definitions");
            let definition =
                definitions.get(&resolved.instrument).context(RecoveryContextError::Order)?;
            let restored = reports::order(
                source,
                definition,
                self.core.account_id,
                Some(cached),
                snapshot.ts_init,
            )?;
            drop(definitions);
            if let Some(report) = restored {
                let mut registry = private.registry.lock().expect("fill registry");
                for fill in fills.iter_mut().filter(|fill| fill.venue_order_id == venue) {
                    self.observe_converted_fill(source, fill, &resolved, &mut registry, intake)?;
                }
                orders.push(report);
                omitted.remove(&venue);
            }
        }
        Ok(())
    }

    fn recheck_report_intake(
        &self,
        private: &PrivateState,
        cache: Option<&Cache>,
        registry: &mut FillRegistry,
        intake: &mut ReportIntake,
        order: Option<VenueOrderId>,
    ) {
        let mut deferred = std::mem::take(&mut intake.deferred);
        let mut evidence = ReportPageEvidence::default();
        deferred.retain(|venue, (source, fills)| {
            if order.is_some_and(|id| id != *venue) {
                return true;
            }
            let dispositions: Vec<_> = fills
                .iter()
                .map(|(fill, _)| {
                    self.report_fill_disposition(private, registry, cache, fill, Some(source), &mut evidence)
                })
                .collect();
            if !intake.local_orders.contains(venue)
                && dispositions
                    .iter()
                    .all(|result| matches!(result, Ok(ReportFill::NoLocalIndication)))
            {
                return true;
            }
            intake.local_orders.insert(*venue);
            for ((fill, ts), disposition) in fills.iter().zip(dispositions) {
                self.retain_owner_fill(registry, fill, Some(source), *ts, disposition, intake);
            }
            false
        });
        intake.deferred = deferred;
    }

    fn report_order_identity<'a>(
        &self,
        private: &'a PrivateState,
        cache: Option<&'a Cache>,
        source: &VenueOrder,
    ) -> anyhow::Result<ResolvedReportOrder<'a>> {
        let venue = VenueOrderId::new_checked(&source.order_id)?;
        let instrument = parse_instrument_id(&source.ticker)?;
        let wire_id = (!source.client_order_id.is_empty())
            .then(|| ClientOrderId::new_checked(&source.client_order_id))
            .transpose()?;
        let private_order = private.source_order_for(source, venue, wire_id)?;
        let binding = private.bindings.proven(venue, self.core.account_id);
        let private_id = private_order.map(Order::client_order_id);
        let bound = binding.map(|id| id.client_order_id);
        let reverse = cache.and_then(|cache| cache.client_order_id(&venue).copied());
        anyhow::ensure!(
            wire_id
                .zip(reverse)
                .is_none_or(|(wire, mapped)| wire == mapped),
            "cached client order identity mismatch"
        );
        let client = wire_id.or(reverse).or(private_id).or(bound);
        anyhow::ensure!(
            [private_id, bound].into_iter().flatten().all(|id| Some(id) == client)
                && binding.is_none_or(|id| id.instrument_id == instrument),
            "private and cached client order identities disagree"
        );

        let lookup_id = client.unwrap_or_else(|| ClientOrderId::from(venue.as_str()));
        let forward = cache.map(|cache| self.route(cache, lookup_id, venue)).transpose()?.flatten();
        let cached = cache.and_then(|cache| cache.order_ref(&lookup_id));
        for order in cached.as_deref().into_iter().chain(private_order) {
            anyhow::ensure!(
                order.venue_order_id().is_none_or(|id| id == venue)
                    && order.instrument_id() == instrument
                    && order.account_id().is_none_or(|id| id == self.core.account_id),
                "cached fill identity mismatch"
            );
        }

        let mapped = reverse.is_some() || binding.is_some_and(|id| !id.strategy_id.is_external());
        let local = mapped || bound.is_some()
            || private_id.is_some()
            || cached.is_some()
            || forward.is_some()
            || private.submissions.contains(&lookup_id);
        Ok(ResolvedReportOrder {
            venue, instrument, client, cached, private: private_order, local, mapped,
        })
    }

    fn route(&self, cache: &Cache, id: ClientOrderId, venue: VenueOrderId) -> anyhow::Result<Option<VenueOrderId>> {
        let forward = cache.venue_order_id(&id).copied();
        anyhow::ensure!(
            forward.is_none_or(|bound| bound == venue)
                && cache.client_id(&id).is_none_or(|route| *route == self.core.client_id),
            "cached venue order identity mismatch"
        );
        Ok(forward)
    }

    fn report_fill_disposition(
        &self,
        private: &PrivateState,
        registry: &mut FillRegistry,
        cache: Option<&Cache>,
        fill: &Fill,
        source: Option<&VenueOrder>,
        evidence: &mut ReportPageEvidence,
    ) -> anyhow::Result<ReportFill> {
        let venue = VenueOrderId::new_checked(&fill.order_id)?;
        let parent = source.map(|source| {
            evidence.parents.entry(venue).or_insert_with(|| {
                self.report_order_identity(private, cache, source)
                    .map(|order| order.evidence(self.core.account_id))
            }).as_ref().map_err(|e| anyhow::anyhow!("{e}"))
        }).transpose()?;
        let instrument = parse_instrument_id(&fill.ticker)?;
        anyhow::ensure!(
            fill.market_ticker == fill.ticker
                && parent.is_none_or(|(id, _, _, _)| *id == instrument),
            "fill order or instrument identity mismatch"
        );
        anyhow::ensure!(
            !fill.fill_id.is_empty() && fill.fill_id == fill.trade_id,
            "fill identity conflict"
        );
        let trade = TradeId::new_checked(&fill.trade_id)?;
        let terms = context::snapshot_fill_terms(fill);
        if let Some((client, terms)) = parent.and_then(|(_, client, _, _)| *client).zip(terms)
            && let Some(source) = source
            && reports::direction(source.book_side, source.outcome_side).ok() == Some(terms.side)
            && fill.count_fp.0 <= source.fill_count_fp.0
            && timestamp(&source.created_time).is_ok_and(|ts| terms.ts_event >= ts)
            && timestamp(&source.last_update_time).is_ok_and(|ts| terms.ts_event <= ts)
        {
            registry.observe_ws_rest(client, trade, terms);
        }
        let notice = registry.notices().get(&trade).cloned();
        let orphan_terms = terms.filter(|_| parent.is_none());
        anyhow::ensure!(
            notice.as_ref().is_none_or(|notice| {
                !notice.malformed_order
                    && notice.order.is_none_or(|id| id == venue)
                    && (notice.ticker.is_empty() || notice.ticker == fill.ticker)
                    && notice.instrument.is_none_or(|id| id == instrument)
            }) && registry.rest_rows().get(&trade).is_none_or(|row| {
                (row.venue_order_id.is_empty() || row.venue_order_id == fill.order_id)
                    && (row.ticker.is_empty() || row.ticker == fill.ticker)
                    && (parent.is_some() || row.terms.is_none() || row.terms == orphan_terms)
            }),
            "fill identity conflict"
        );
        let registry_owner =
            orphan_terms.and_then(|terms| registry.owned_report_client(None, trade, terms));
        let (receipt, local) = if let Some((_, client, local, receipts)) = parent {
            let scoped = receipts.get(&trade).copied().flatten();
            let exact = client.zip(terms).is_some_and(|(client, terms)| {
                scoped.is_some_and(|receipt| {
                    registry.receipt_agrees(client, trade, receipt, terms, false)
                        && registry.source_agrees(client, trade, terms)
                })
            });
            if !exact && client.is_some() && scoped.is_some() && notice.is_none() {
                return Ok(ReportFill::ConflictingReceipt);
            }
            (exact, *local)
        } else {
            let mapped = cache.and_then(|c| c.client_order_id(&venue).copied());
            let owner = private.bindings.get(&venue).or(mapped).or(registry_owner);
            let id = owner.unwrap_or_else(|| venue.as_str().into());
            let cached = cache.and_then(|c| c.order_ref(&id));
            let local = private.orders.get(&id).map(|ctx| &ctx.order);
            let mut orders = cached.as_deref().into_iter().chain(local);
            let side = orders.clone().next().map(Order::order_side);
            validate_orphan(fill, side)?;
            anyhow::ensure!(
                mapped.is_none_or(|owner| owner == id)
                    && registry_owner.is_none_or(|owner| owner == id)
                    && cache.is_none_or(|cache| self.route(cache, id, venue).is_ok())
                    && orders.all(|order| {
                        order.instrument_id() == instrument
                            && side == Some(order.order_side())
                            && order.account_id().is_none_or(|id| id == self.core.account_id)
                            && order.venue_order_id().is_none_or(|id| id == venue)
                    }),
                "orphan fill identity mismatch"
            );
            let terms = orphan_terms.context("invalid orphan fill terms")?;
            registry.observe_ws_rest(id, trade, terms);
            anyhow::ensure!(
                registry.source_agrees(id, trade, terms),
                "orphan fill contradicts bound execution"
            );
            let receipt = cached.is_some_and(|order| {
                let receipts = evidence
                    .orphans
                    .entry(id)
                    .or_insert_with(|| order_fill_receipts(&order, self.core.account_id));
                receipts
                    .get(&trade)
                    .copied()
                    .flatten()
                    .is_some_and(|receipt| {
                        registry.receipt_agrees(id, trade, receipt, terms, false)
                    })
            });
            (receipt, true)
        };
        if notice.is_none() && receipt {
            return Ok(ReportFill::PreviouslyApplied);
        }

        if cache.is_some()
            && !local
            && notice.is_none()
            && !registry.notices().values().any(|notice| notice.order == Some(venue))
        {
            return Ok(ReportFill::NoLocalIndication);
        }

        Ok(ReportFill::Unresolved(orphan_terms.filter(|_| registry_owner.is_none())))
    }

    fn check_omission_ownership(
        &self,
        private: &PrivateState,
        cache: &Cache,
        registry: &FillRegistry,
        snapshot: &KalshiExecutionSnapshot,
        intake: &mut ReportIntake,
        omitted: &HashSet<VenueOrderId>,
    ) -> anyhow::Result<()> {
        if let Some(e) = intake.identity_error.take() {
            return Err(e);
        }

        // The same order-level indications also apply to a proposed omission without a selected trade
        for source in &snapshot.orders {
            let venue = VenueOrderId::new_checked(&source.order_id)?;
            if omitted.contains(&venue) {
                let order = self.report_order_identity(private, Some(cache), source)?;
                anyhow::ensure!(
                    !order.local
                        && !intake.local_orders.contains(&venue)
                        && !registry.notices().values().any(|notice| notice.order == Some(venue)),
                    RecoveryContextError::Order
                );
            }
        }
        Ok(())
    }

    fn validate_historical_omissions(
        &self,
        private: &PrivateState,
        snapshot: &KalshiExecutionSnapshot,
        (recovery_start, omitted): (UnixNanos, &HashSet<VenueOrderId>),
        orders: &[OrderStatusReport],
        fills: &[FillReport],
        (cache, active): (&Cache, &mut ReportTrades),
    ) -> anyhow::Result<UnixNanos> {
        let mut windows = HashMap::new();
        let mut tickers = HashSet::new();
        let mut through = UnixNanos::default();

        for order in &snapshot.orders {
            let id = VenueOrderId::new_checked(&order.order_id)?;
            if !omitted.contains(&id) {
                continue;
            }

            let closed_at = self
                .historical_position_closed_at(private, order, snapshot, recovery_start)?
                .ok_or(RecoveryContextError::Order)?;
            let updated = timestamp(&order.last_update_time)?;

            through = through.max(updated);
            tickers.insert(order.ticker.as_str());
            windows.insert(id, (timestamp(&order.created_time)?..=updated, closed_at));
        }

        anyhow::ensure!(
            orders.iter().all(|order| order.filled_qty.is_zero()
                || !tickers.contains(order.instrument_id.symbol.as_str())),
            "cannot omit Kalshi history for a market with other filled order reports"
        );

        for fill in fills {
            if let Some((window, closed_at)) = windows.get(&fill.venue_order_id) {
                anyhow::ensure!(
                    window.contains(&fill.ts_event),
                    "historical fill timestamp outside the order lifetime"
                );
                anyhow::ensure!(fill.ts_event <= *closed_at, RecoveryContextError::Order);
            }
        }

        for fill in fills
            .iter()
            .filter(|fill| !omitted.contains(&fill.venue_order_id))
        {
            if let Some(position) =
                position_by_ticker(&snapshot.positions, fill.instrument_id.symbol.as_str())
            {
                anyhow::ensure!(
                    timestamp(&Field::Value(position.last_updated_ts))? >= fill.ts_event,
                    "retained fill is newer than its position report"
                );
                continue;
            }

            // Incomplete bounded reports cannot apply closing fills without position coverage
            if snapshot.lookback_start.is_none() {
                continue;
            }

            let has_open_position = !cache
                .position_open_ids_view(
                    None,
                    Some(&fill.instrument_id),
                    None,
                    Some(&fill.account_id),
                )
                .is_empty();
            if has_open_position {
                let registry = private.registry.lock().expect("fill registry");
                anyhow::ensure!(
                    fill.client_order_id.is_some_and(|id| {
                        fill_receipt(&registry, cache, active, id, fill) == CacheLookup::Exact
                            && registry.source_agrees(id, fill.trade_id, context::terms_of(fill))
                    }),
                    "cannot omit Kalshi history while fills may close a cached position"
                );
            }
        }

        Ok(through)
    }
}

fn retain_report_evidence(
    registry: &mut FillRegistry,
    ready: &AtomicBool,
    fill: &Fill,
    ts: UnixNanos,
    unresolved: bool,
) -> bool {
    if !snapshot::observe_attribution(registry, fill, ts) {
        ready.store(false, Ordering::Release);
        return true;
    }
    let trade = TradeId::new_checked(&fill.trade_id).ok();
    let pending = trade.and_then(|trade| registry.rest_rows().get(&trade));
    let new_observation = pending.is_none_or(|row| {
        ts < row.ts_event
            || row.venue_order_id.is_empty() && !fill.order_id.is_empty()
            || row.ticker.is_empty() && !fill.ticker.is_empty()
    });
    let had_conflict = registry.has_identity_conflict();

    registry.retain_rest(
        &fill.fill_id,
        &fill.trade_id,
        &fill.ticker,
        &fill.order_id,
        ts,
        None,
    );

    if !unresolved {
        return false;
    }

    // A pending row from another collector carries a bound, even while an old grant is live
    ready.swap(false, Ordering::AcqRel)
        || (!had_conflict && registry.has_identity_conflict())
        || (new_observation && trade.is_some_and(|trade| registry.rest_rows().contains_key(&trade)))
}

fn position_by_ticker<'a>(
    positions: &'a [MarketPosition],
    ticker: &str,
) -> Option<&'a MarketPosition> {
    // Snapshot collectors sort position records by ticker
    positions
        .binary_search_by(|position| position.ticker.as_str().cmp(ticker))
        .ok()
        .map(|index| &positions[index])
}

fn position_qty(
    cache: &Cache,
    order: &OrderAny,
    requested: Option<PositionId>,
    account_id: AccountId,
) -> Result<Option<Decimal>, OrderDeniedReason> {
    let instrument_id = order.instrument_id();
    let strategy_id = order.strategy_id();
    let order_position = order.position_id();
    let cached_position = cache.position_id(&order.client_order_id()).copied();
    let validated = (|| -> anyhow::Result<_> {
        let bound = requested.or(order_position).or(cached_position);
        let expected = match (strategy_id.is_external(), bound) {
            (true, None) => cache
                .external_netting_position_id(instrument_id, account_id)
                .context("Kalshi EXTERNAL NETTING position is ambiguous")?,
            (true, Some(id)) if id == external_netting_position_id(instrument_id, account_id) => id,
            _ => PositionId::new(format!("{instrument_id}-{strategy_id}")),
        };

        anyhow::ensure!(
            requested.is_none_or(|id| id == expected)
                && order_position.is_none_or(|id| id == expected)
                && cached_position.is_none_or(|id| id == expected),
            "Kalshi NETTING position binding must match the submitting strategy"
        );

        if !order.is_reduce_only() {
            return Ok(None);
        }

        let position = cache
            .position_ref(&expected)
            .filter(|position| position.is_open());

        let Some(position) = position else {
            return Ok(None);
        };

        anyhow::ensure!(
            position.instrument_id == instrument_id
                && position.account_id == account_id
                && position.strategy_id == strategy_id
                && cache.oms_type(&expected) == Some(OmsType::Netting),
            "Kalshi canonical position scope mismatch"
        );
        Ok(Some(position.signed_decimal_qty()))
    })();

    validated.map_err(|e| OrderDeniedReason::ValidationFailed {
        detail: e.to_string(),
    })
}

fn validate_request(
    params: Option<&Params>,
    start: Option<UnixNanos>,
    end: Option<UnixNanos>,
) -> anyhow::Result<u32> {
    anyhow::ensure!(
        start.zip(end).is_none_or(|(start, end)| start <= end),
        "invalid report time window"
    );

    let Some(params) = params else {
        return Ok(100);
    };

    anyhow::ensure!(
        params.keys().all(|key| key == "max_pages"),
        "unsupported Kalshi report parameter"
    );
    let pages = params
        .get("max_pages")
        .map(|value| value.as_u64().context("invalid report page budget"))
        .transpose()?
        .unwrap_or(100);
    let pages = u32::try_from(pages).context("invalid report page budget")?;
    anyhow::ensure!(pages > 0, "invalid report page budget");
    Ok(pages)
}

fn order_in_window(
    value: &VenueOrder,
    start: Option<UnixNanos>,
    end: Option<UnixNanos>,
) -> anyhow::Result<bool> {
    let last = timestamp(&value.last_update_time)?;
    Ok(start.is_none_or(|start| last >= start) && end.is_none_or(|end| last <= end))
}

fn fill_gaps<'a>(
    client: &KalshiExecutionClient,
    orders: impl Iterator<Item = &'a VenueOrder>,
    fills: Option<&[FillReport]>,
    (start, end): (Option<UnixNanos>, Option<UnixNanos>),
    intake: &ReportIntake,
) -> anyhow::Result<HashSet<VenueOrderId>> {
    let (mut gaps, mut wake) = (HashSet::new(), false);
    let mut private = client.private.lock().expect("private state lock");
    let mut fill_counts = HashMap::new();
    {
        let registry = private.registry.lock().expect("fill registry");
        for report in fills.into_iter().flatten() {
            anyhow::ensure!(
                !context::fill_conflicts(&registry, report),
                "fill report conflicts with the named private fill notice"
            );
            let count = fill_counts
                .entry(report.venue_order_id)
                .or_insert(Decimal::ZERO);
            *count = count
                .checked_add(report.last_qty.as_decimal())
                .context("fill count overflow")?;
        }
    }

    let defs = client.definitions.read().expect("instrument definitions");
    let cache = client.core.cache();
    let mut check = |order: &VenueOrder| -> anyhow::Result<()> {
        let id = VenueOrderId::new_checked(&order.order_id)?;
        let count = fill_counts.get(&id).copied().unwrap_or(Decimal::ZERO);
        anyhow::ensure!(
            count <= order.fill_count_fp.0,
            "collected fills exceed order filled count"
        );
        let created = timestamp(&order.created_time)?;
        let updated = timestamp(&order.last_update_time)?;
        anyhow::ensure!(created <= updated, "order timestamps out of sequence");

        if start.is_none_or(|start| created >= start) && end.is_none_or(|end| updated <= end) {
            let required = private.report_gap(id, None).max(order.fill_count_fp.0);
            if count >= required {
                return Ok(());
            }
            let resolved = client.report_order_identity(&private, Some(&cache), order)?;
            let instrument = resolved.instrument;
            let known = resolved.cached.as_deref().or(resolved.private);
            let earliest = known.map_or(created, |order| created.min(order.ts_init()));
            if fills.is_some() {
                gaps.insert(id);
                log::warn!("Missing fill detail {id} {instrument} {earliest}: {count}/{required}");
            }
            let cached = cache.instrument(&instrument);
            let definition = defs.get(&instrument).or(match cached {
                Some(InstrumentAny::BinaryOption(definition)) => Some(definition),
                _ => None,
            });
            if let Some(definition) = definition {
                validate_definition(definition, client.config.exchange_index)?;
                let receipt =
                    reports::order(order, definition, client.core.account_id, known, updated)?;
                let disputed = private
                    .registry
                    .lock()
                    .expect("fill registry")
                    .disputed_quantity(instrument, id)?;
                let independent = private
                    .report_gap(id, None)
                    .max((order.fill_count_fp.0 - disputed).max(Decimal::ZERO));
                let requirement = (id, instrument, earliest, independent);
                if independent > count
                    && known.is_none_or(|order| order.filled_qty().as_decimal() < independent)
                {
                    drop(resolved);
                    let receipt = if disputed.is_zero() {
                        receipt.as_ref()
                    } else {
                        None
                    };
                    wake |= private.retain_report_gap(requirement, receipt, true);
                }
            }
        }
        Ok(())
    };
    let result = orders.map(&mut check).fold(Ok(()), Result::and);
    if wake {
        client.ready.store(false, Ordering::Release);
    }
    drop(private);
    client.wake_report_recovery(wake && !intake.recovery_requested);
    result.map(|()| gaps)
}

impl KalshiExecutionClient {
    fn submission_order(&self, cmd: &SubmitOrder) -> anyhow::Result<OrderAny> {
        let order = self.core.get_order(&cmd.client_order_id)?;
        anyhow::ensure!(
            cmd.trader_id == self.core.trader_id
                && cmd.trader_id == order.trader_id()
                && cmd.strategy_id == order.strategy_id()
                && cmd.instrument_id == order.instrument_id()
                && cmd.client_id.is_none_or(|id| id == self.core.client_id)
                && cmd.order_init == OrderInitialized::from(&order)
                && cmd.exec_algorithm_id == order.exec_algorithm_id()
                && order
                    .account_id()
                    .is_none_or(|id| id == self.core.account_id)
                && self.core.cache().client_id(&cmd.client_order_id) == Some(&self.core.client_id)
                && order.status() == OrderStatus::Initialized,
            "Kalshi submission command or cached identity mismatch"
        );

        Ok(order)
    }

    fn submission(
        &self,
        mut order: OrderAny,
        cmd: &SubmitOrder,
    ) -> anyhow::Result<Option<submit::Submission>> {
        {
            let mut state = self
                .private
                .lock()
                .expect("private state lock is not poisoned");
            anyhow::ensure!(
                !state.orders.contains_key(&cmd.client_order_id)
                    && state.submissions.insert(cmd.client_order_id),
                "Kalshi submission already claimed"
            );
        };

        let request = match submit::request(
            &order,
            cmd.params.as_ref(),
            self.config.exchange_index,
            self.config.subaccount,
        ) {
            Ok(request) => request,
            Err(reason) => {
                self.private
                    .lock()
                    .expect("private state lock is not poisoned")
                    .deny_submission(&mut order, &reason.to_string(), &self.emitter)?;
                return Ok(None);
            }
        };

        // The canonical snapshot is captured here. The accounting base, not the recovery
        // session, is what a later dispatch rechecks for a queued reduction.
        let position_qty = match position_qty(
            &self.core.cache(),
            &order,
            cmd.position_id,
            self.core.account_id,
        ) {
            Ok(qty) => qty,
            Err(reason) => {
                self.private
                    .lock()
                    .expect("private state lock is not poisoned")
                    .deny_submission(&mut order, &reason.to_string(), &self.emitter)?;
                return Ok(None);
            }
        };

        let accounting_base = {
            let state = self
                .private
                .lock()
                .expect("private state lock is not poisoned");
            state.prepare_reduction(&order, position_qty)?;
            state.accounting_base()
        };

        let definition = match self
            .core
            .cache()
            .instrument(&order.instrument_id())
            .cloned()
        {
            Some(InstrumentAny::BinaryOption(definition)) => definition,
            _ => anyhow::bail!("Kalshi submission requires a cached binary instrument"),
        };

        validate_definition(&definition, self.config.exchange_index)?;
        let ws_client = self
            .ws_client
            .clone()
            .context("Kalshi private transport missing")?;
        let refresh = self
            .refresh
            .clone()
            .context("Kalshi private recovery missing")?;
        let epoch = ws_client
            .with_producer_epoch(std::convert::identity)
            .context("Kalshi private transport is not active")?;

        anyhow::ensure!(
            self.core.is_connected(),
            "Kalshi submission requires an active execution connection"
        );

        Ok(Some(submit::Submission {
            order,
            position_qty,
            definition,
            request,
            http: self.http.clone(),
            state: Arc::clone(&self.private),
            emitter: self.emitter.clone(),
            ready: Arc::clone(&self.ready),
            ws_client,
            epoch,
            refresh,
            accounting_base,
            cancellation: self.command_tasks.cancellation_token(),
        }))
    }

    fn cancel_batch(&self, cancels: Vec<CancelOrder>, command_id: UUID4) -> anyhow::Result<()> {
        if self
            .private
            .lock()
            .expect("private state lock is not poisoned")
            .batches
            .contains(&command_id)
        {
            return Ok(());
        }

        let mut selected = Vec::new();
        let mut identities = HashSet::new();

        for cmd in cancels {
            anyhow::ensure!(
                identities.insert(cmd.client_order_id),
                "duplicate Kalshi cancellation identity"
            );
            let cached = self.core.get_order(&cmd.client_order_id)?;
            anyhow::ensure!(
                cmd.trader_id == self.core.trader_id
                    && cmd.trader_id == cached.trader_id()
                    && cmd.strategy_id == cached.strategy_id()
                    && cmd.instrument_id == cached.instrument_id()
                    && cmd.client_id.is_none_or(|id| id == self.core.client_id)
                    && cached
                        .account_id()
                        .is_none_or(|id| id == self.core.account_id)
                    && self.core.cache().client_id(&cmd.client_order_id)
                        == Some(&self.core.client_id)
                    && cmd.params.as_ref().is_none_or(|params| params.is_empty())
                    && cmd
                        .venue_order_id
                        .zip(cached.venue_order_id())
                        .is_none_or(|(requested, actual)| requested == actual)
                    && !cached.is_emulated()
                    && cached.exec_algorithm_id().is_none(),
                "Kalshi batch cancellation command or cached identity mismatch"
            );
            selected.push((Command::Cancel(cmd), cached));
        }

        self.private
            .lock()
            .expect("private state lock is not poisoned")
            .batches
            .insert(command_id);
        let mut mutations = Vec::new();

        for (command, cached) in selected {
            {
                let state = self
                    .private
                    .lock()
                    .expect("private state lock is not poisoned");

                if state.mutations_dispatched.contains(&command.id()) {
                    continue;
                }

                if let Some(pending) = state.mutations.get(&command.client_order_id()) {
                    if pending.command_id == command.id() {
                        continue;
                    }

                    let event = command.outcome(
                        &cached,
                        "VALIDATION_FAILED: Kalshi order change is already in flight",
                        true,
                        &self.emitter,
                    );
                    self.emitter.try_send_order_event(event)?;
                    continue;
                }
            }

            mutations.push(self.prepare_change(&command, &cached)?);
        }

        if !mutations.is_empty() {
            let epoch = Some(mutations[0].epoch);

            if let Err(e) = self
                .command_tasks
                .spawn(batch::CancellationBatch { mutations, epoch }.run())
            {
                log::warn!("Kalshi batch cancellation task was not registered: {e}");
            }
        }

        Ok(())
    }

    fn mutate(&self, command: &Command) -> anyhow::Result<()> {
        let id = command.client_order_id();
        let cache = self.cache.try_borrow()?;
        let cached = cache.order_ref(&id).context("Kalshi change order missing")?;

        let (trader_id, client_id, strategy_id, instrument_id, venue_order_id) = match &command {
            Command::Modify(cmd) => (
                cmd.trader_id,
                cmd.client_id,
                cmd.strategy_id,
                cmd.instrument_id,
                cmd.venue_order_id,
            ),
            Command::Cancel(cmd) => (
                cmd.trader_id,
                cmd.client_id,
                cmd.strategy_id,
                cmd.instrument_id,
                cmd.venue_order_id,
            ),
        };

        anyhow::ensure!(
            trader_id == cached.trader_id()
                && strategy_id == cached.strategy_id()
                && instrument_id == cached.instrument_id()
                && client_id.is_none_or(|id| id == self.core.client_id)
                && cached.trader_id() == self.core.trader_id
                && cached.account_id() == Some(self.core.account_id)
                && cache.client_id(&id) == Some(&self.core.client_id),
            "Kalshi change command or cached identity mismatch"
        );

        let pending = {
            let state = self
                .private
                .lock()
                .expect("private state lock is not poisoned");

            if state.mutations_dispatched.contains(&command.id()) {
                return Ok(());
            }

            state.mutations.get(&id).map(|pending| pending.command_id)
        };

        if pending == Some(command.id()) {
            return Ok(());
        }

        let prepared = if pending.is_some() {
            Err(anyhow::anyhow!("Kalshi order change is already in flight"))
        } else if venue_order_id.is_some_and(|id| Some(id) != cached.venue_order_id()) {
            Err(anyhow::anyhow!("Kalshi change venue identity mismatch"))
        } else if cached.is_closed() {
            Err(anyhow::anyhow!("Kalshi order is already closed"))
        } else {
            self.prepare_change(command, &cached)
        };

        let mutation = match prepared {
            Ok(mutation) => mutation,
            Err(e) => {
                let event = command.outcome(
                    &cached,
                    &format!("VALIDATION_FAILED: {e}"),
                    true,
                    &self.emitter,
                );
                drop(cached);
                drop(cache);
                self.emitter.try_send_order_event(event)?;
                return Ok(());
            }
        };

        drop(cached);
        drop(cache);
        if let Err(e) = self.command_tasks.spawn(mutation.run()) {
            log::warn!("Kalshi change task was not registered: {e}");
        }

        Ok(())
    }

    fn prepare_change(&self, command: &Command, cached: &OrderAny) -> anyhow::Result<Mutation> {
        let deadline = Instant::now() + ADMISSION_TIMEOUT;
        let id = command.client_order_id();

        let definition = match self
            .core
            .cache()
            .instrument(&cached.instrument_id())
            .cloned()
        {
            Some(InstrumentAny::BinaryOption(definition)) => definition,
            _ => anyhow::bail!("Kalshi change requires a cached binary instrument"),
        };

        validate_definition(&definition, self.config.exchange_index)?;
        let ws_client = self
            .ws_client
            .clone()
            .context("Kalshi private transport missing")?;
        let refresh = self
            .refresh
            .clone()
            .context("Kalshi private recovery missing")?;
        let epoch = ws_client
            .with_producer_epoch(std::convert::identity)
            .context("Kalshi private transport is not active")?;

        anyhow::ensure!(
            self.core.is_connected(),
            "Kalshi change requires an active execution connection"
        );

        let order = {
            let mut state = self
                .private
                .lock()
                .expect("private state lock is not poisoned");

            state.registry.lock().expect("fill registry").observe_order(id, Some(cached), self.core.account_id);

            let order = if !state.orders.contains_key(&id) && state.submissions.contains(&id) {
                cached.clone()
            } else {
                anyhow::ensure!(
                    state.orders.contains_key(&id),
                    "Kalshi change requires recovered order context"
                );
                Self::claimed_order(&state, cached)
            };

            anyhow::ensure!(
                order.strategy_id() == cached.strategy_id()
                    && order.instrument_id() == cached.instrument_id()
                    && (order.venue_order_id() == cached.venue_order_id()
                        || cached.venue_order_id().is_none()),
                "Kalshi change private identity mismatch"
            );
            state.mutations.insert(
                id,
                PendingMutation {
                    command_id: command.id(),
                    started: self.clock.get_time_ns(),
                    dispatched: false,
                    acknowledgement: None,
                    terms: None,
                },
            );
            self.ready.store(false, Ordering::Release);

            order
        };

        let mutation = Mutation {
            command: command.clone(),
            order,
            definition,
            shard: self.config.exchange_index,
            subaccount: self.config.subaccount,
            http: self.http.clone(),
            state: Arc::clone(&self.private),
            emitter: self.emitter.clone(),
            ready: Arc::clone(&self.ready),
            ws_client,
            epoch,
            deadline,
            refresh,
            cancellation: self.command_tasks.cancellation_token(),
        };

        Ok(mutation)
    }

    fn claimed_order(state: &PrivateState, cached: &OrderAny) -> OrderAny {
        let order =
            state.orders.get(&cached.client_order_id()).map_or(cached, |context| &context.order);
        if order.strategy_id().is_external() && order.strategy_id() != cached.strategy_id() {
            return cached.clone();
        }

        order.clone()
    }
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;

    #[cfg(not(all(feature = "simulation", madsim)))]
    use futures_util::StreamExt;
    use nautilus_common::{cache::Cache, messages::ExecutionEvent};
    #[cfg(not(all(feature = "simulation", madsim)))]
    use nautilus_model::events::AccountState;
    use nautilus_model::{
        enums::{OrderSide, OrderType, TimeInForce},
        events::OrderEventAny,
        orders::builder::OrderTestBuilder,
    };
    #[cfg(not(all(feature = "simulation", madsim)))]
    use nautilus_network::http::Method;

    use super::*;

    impl KalshiExecutionClient {
        pub(super) fn observe_settlement(&self) {
            if let Ok(cache) = self.cache.try_borrow() {
                self.private
                    .lock()
                    .expect("private state lock")
                    .observe_cached(&cache, self.core.account_id);
            }
        }
    }

    #[cfg(not(all(feature = "simulation", madsim)))]
    impl KalshiExecutionClient {
        pub(crate) fn config(&self) -> &KalshiExecutionClientConfig {
            &self.config
        }

        pub(crate) fn core(&self) -> &ExecutionClientCore {
            &self.core
        }
    }

    #[allow(dead_code, reason = "shared key fixtures serve multiple suites")]
    mod keys {
        include!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/integration/keys.rs"
        ));
    }

    #[rstest::rstest]
    fn kalshi_requires_authoritative_fills() {
        use nautilus_live::testing::ExecutionHarness;
        use nautilus_model::{
            accounts::AccountAny,
            enums::{LiquiditySide, OrderStatus},
            events::account::stubs::cash_account_state,
            types::Money,
        };

        let mut instrument = nautilus_model::instruments::stubs::binary_option();
        instrument.id = "TEST-MARKET.KALSHI".into();
        let config = KalshiExecutionClientConfig {
            api_key_id: Some("authoritative-test".into()),
            private_key: Some(keys::rsa_pkcs8().into()),
            ..Default::default()
        };
        let harness = ExecutionHarness::new(
            "TEST-001".into(),
            "KALSHI".into(),
            config.account_id,
            instrument.clone().into(),
        );
        let cache = harness.cache();
        let account = harness.account_id();
        let client_id = harness.client_id();
        let trader = harness.trader_id();
        let core = ExecutionClientCore::new(
            trader,
            client_id,
            *KALSHI_VENUE,
            OmsType::Netting,
            account,
            AccountType::Cash,
            Some(Currency::USD()),
            Rc::clone(cache),
        );
        let client = KalshiExecutionClient::new(core, config, Rc::clone(cache).into()).unwrap();
        harness
            .exec_engine()
            .borrow_mut()
            .register_client(Box::new(client))
            .unwrap();

        let ts = UnixNanos::from(10);
        let usd = Currency::USD();
        let mut cash = cash_account_state();
        cash.account_id = account;
        cache
            .borrow_mut()
            .add_account(AccountAny::from(cash))
            .unwrap();
        let id = ClientOrderId::from("recovered-order");
        let venue = VenueOrderId::from("native-a");
        let mut report = OrderStatusReport::new(
            account,
            instrument.id,
            Some(id),
            venue,
            Some(OrderSide::Buy),
            OrderType::Limit,
            TimeInForce::Gtc,
            OrderStatus::Filled,
            Quantity::from("0.50"),
            Quantity::from("0.50"),
            ts,
            ts,
            ts,
            None,
        );
        report.price = Some(Price::from("0.60"));
        report.avg_px = Some(Decimal::new(60, 2));
        let trade = TradeId::from("real-partial");
        let fill = FillReport::new(
            account,
            instrument.id,
            venue,
            trade,
            OrderSide::Buy,
            Quantity::from("0.30"),
            Price::from("0.60"),
            Money::zero(usd),
            LiquiditySide::Maker,
            Some(id),
            None,
            ts,
            ts,
            None,
        );
        let mut engine = harness.exec_engine().borrow_mut();
        engine.reconcile_order_with_fills(&report, &[fill]);
        engine.reconcile_order_status_report(&report);

        let cache = cache.borrow();
        let order = cache
            .order_ref(cache.client_order_id(&venue).unwrap())
            .unwrap();
        assert_eq!(order.venue_order_id(), Some(venue));
        assert_eq!(order.status(), OrderStatus::PartiallyFilled);
        assert_eq!(order.trade_ids(), vec![&trade]);
        assert_eq!(order.filled_qty(), Quantity::from("0.30"));
        assert_eq!(order.leaves_qty(), Quantity::from("0.20"));
    }

    #[rstest::rstest]
    fn ws_identity_uses_current_cache_binding_through_native_amend() {
        use nautilus_model::events::{OrderAccepted, OrderUpdated};
        use serde_json::json;

        let config = KalshiExecutionClientConfig {
            api_key_id: Some("binding-test".into()),
            private_key: Some(keys::rsa_pkcs8().into()),
            exchange_index: 3,
            subaccount: 7,
            ..Default::default()
        };
        let cache = Rc::new(RefCell::new(Cache::default()));
        let core = ExecutionClientCore::new(
            "TRADER-001".into(),
            "KALSHI".into(),
            *KALSHI_VENUE,
            OmsType::Netting,
            config.account_id,
            AccountType::Cash,
            Some(Currency::USD()),
            Rc::clone(&cache),
        );
        let mut client =
            KalshiExecutionClient::new(core, config, Rc::clone(&cache).into()).unwrap();
        client.install_fill_watch();
        let order = OrderTestBuilder::new(OrderType::Limit)
            .instrument_id(parse_instrument_id("MARKET-A").unwrap())
            .quantity(Quantity::from("1.00"))
            .price(Price::from("0.600000"))
            .build();
        let id = order.client_order_id();
        let venue: VenueOrderId = "native-1".into();
        let client_id = client.core.client_id;
        let account = client.core.account_id;
        let accept = OrderEventAny::Accepted(OrderAccepted::new(
            order.trader_id(),
            order.strategy_id(),
            order.instrument_id(),
            id,
            venue,
            account,
            UUID4::new(),
            UnixNanos::from(1),
            UnixNanos::from(1),
            false,
        ));
        let publish = |event: &OrderEventAny| {
            let topic =
                nautilus_common::msgbus::switchboard::get_event_order_topic(order.strategy_id());
            nautilus_common::msgbus::publish_order_event(topic, event);
        };
        let intake = client.scoped_intake();
        let classify =
            |trade: &str, named: VenueOrderId| {
                intake(serde_json::from_value(json!({
            "type":"fill","sid":1,"msg":{"trade_id":trade,"order_id":named,
                 "market_ticker":order.instrument_id().symbol.as_str(),"exchange_index":3}
        })).unwrap())
            };
        cache
            .borrow_mut()
            .add_order(order.clone(), None, Some(client_id), false)
            .unwrap();
        {
            let mut unavailable = cache.borrow_mut();
            unavailable.update_order(&accept).unwrap();
            publish(&accept);
            assert!(matches!(
                classify("no-cache", venue),
                ExecutionNotice::Ignored
            ));
        }
        publish(&accept);
        assert!(matches!(
            classify("accepted", venue),
            ExecutionNotice::Fill(..)
        ));
        let update = |named| {
            OrderEventAny::Updated(OrderUpdated::new(
                order.trader_id(),
                order.strategy_id(),
                order.instrument_id(),
                id,
                order.quantity(),
                UUID4::new(),
                UnixNanos::from(2),
                UnixNanos::from(2),
                false,
                Some(named),
                Some(account),
                Some(Price::from("0.610000")),
                None,
                None,
                false,
            ))
        };
        let amend = update(venue);
        cache.borrow_mut().update_order(&amend).unwrap();
        publish(&amend);
        assert!(matches!(
            classify("native-amend", venue),
            ExecutionNotice::Fill(..)
        ));

        let replacement: VenueOrderId = "current-venue".into();
        let newer = update(replacement);
        let canonical = cache.borrow_mut().update_order(&newer).unwrap();
        publish(&newer);
        assert_eq!(cache.borrow().client_order_id(&venue), Some(&id));
        assert!(matches!(
            classify("old-alias", venue),
            ExecutionNotice::Ignored
        ));
        cache
            .borrow_mut()
            .add_order(canonical, None, Some("OTHER".into()), true)
            .unwrap();
        publish(&newer);
        assert!(matches!(
            classify("wrong-route", replacement),
            ExecutionNotice::Ignored
        ));
        client.release_fill_watch();
    }

    #[rstest::rstest]
    fn account_watch_stops_observing_after_the_channel_closes() {
        use nautilus_common::clock::VirtualClock;
        use nautilus_portfolio::{Portfolio, config::PortfolioConfig};

        let config = KalshiExecutionClientConfig {
            api_key_id: Some("account-watch-test".into()),
            private_key: Some(keys::rsa_pkcs8().into()),
            ..Default::default()
        };
        let cache = Rc::new(RefCell::new(Cache::default()));
        let core = ExecutionClientCore::new(
            "TRADER-001".into(),
            "KALSHI".into(),
            *KALSHI_VENUE,
            OmsType::Netting,
            config.account_id,
            AccountType::Cash,
            Some(Currency::USD()),
            Rc::clone(&cache),
        );
        let mut client =
            KalshiExecutionClient::new(core, config, Rc::clone(&cache).into()).unwrap();
        let mut portfolio = Portfolio::new(
            Rc::new(RefCell::new(VirtualClock::new())),
            cache,
            Some(
                PortfolioConfig::builder()
                    .equity_curve(false)
                    .build()
                    .unwrap(),
            ),
        );
        let (sender, mut events) = tokio::sync::mpsc::unbounded_channel();
        client.emitter.set_sender(sender);
        let (wake, mut commands) = tokio::sync::mpsc::unbounded_channel();
        client.refresh = Some(wake);
        client.install_account_watch();

        let source_time = UnixNanos::from(1_000_000_000);
        for epoch in [1, 2, 3] {
            if epoch == 3 {
                commands.close();
            }
            {
                let mut state = client.private.lock().unwrap();
                state.invalidate();

                state.epoch = Some((epoch, epoch));
                account::fixtures::seed_total(&mut state.ledger, Decimal::ONE, source_time)
                    .unwrap();
                state.publish_balance(&client.emitter, false, true).unwrap();
            }
            let ExecutionEvent::Account(state) = events.try_recv().unwrap() else {
                panic!("expected a Cash replacement");
            };
            portfolio.update_account(&state);
            if epoch < 3 {
                assert!(client.private.lock().unwrap().owner_account_ready());
                assert!(matches!(
                    commands.try_recv(),
                    Ok(PrivateStreamCommand::AccountObserved)
                ));
            } else {
                assert!(!client.private.lock().unwrap().owner_account_ready());
            }
            assert!(commands.try_recv().is_err());
        }
        client.release_account_watch();
    }

    #[rstest::rstest]
    fn cached_fill_reservations_require_the_configured_shard() {
        use nautilus_model::events::{OrderAccepted, OrderFilled, OrderSubmitted};

        let definitions: serde_json::Value =
            serde_json::from_str(include_str!("../test_data/instruments.json")).unwrap();
        for (shard, expected_lock) in [(3, Decimal::new(6, 2)), (4, Decimal::ZERO)] {
            let mut market = definitions["definitions"]["live"]["market"].clone();
            let mut event = definitions["definitions"]["live"]["event"].clone();
            market["exchange_index"] = serde_json::json!(shard);
            event["exchange_index"] = serde_json::json!(shard);
            let instrument = crate::http::parse::parse_instrument(
                &serde_json::from_value(market).unwrap(),
                &serde_json::from_value(event).unwrap(),
                UnixNanos::from(1),
            )
            .unwrap();
            let config = KalshiExecutionClientConfig {
                api_key_id: Some("cached-fill-scope-test".into()),
                private_key: Some(keys::rsa_pkcs8().into()),
                exchange_index: 3,
                ..Default::default()
            };
            let instrument_id = instrument.id;
            let account_id = config.account_id;
            let cache = Rc::new(RefCell::new(Cache::default()));
            let core = ExecutionClientCore::new(
                "TRADER-001".into(),
                "KALSHI".into(),
                *KALSHI_VENUE,
                OmsType::Netting,
                account_id,
                AccountType::Cash,
                Some(Currency::USD()),
                Rc::clone(&cache),
            );
            let client =
                KalshiExecutionClient::new(core, config, Rc::clone(&cache).into()).unwrap();

            let quantity = Quantity::from("0.10");
            let price = Price::from("0.60");
            let mut order = OrderTestBuilder::new(OrderType::Limit)
                .trader_id(client.core.trader_id)
                .instrument_id(instrument_id)
                .client_order_id("cached-fill".into())
                .side(OrderSide::Buy)
                .quantity(quantity)
                .price(price)
                .build();
            let id = order.client_order_id();
            let strategy = order.strategy_id();
            let trader = order.trader_id();
            let venue_id = VenueOrderId::from("cached-order");
            let time = UnixNanos::from(1_000_000_000);
            order
                .apply(OrderEventAny::Submitted(OrderSubmitted::new(
                    trader,
                    strategy,
                    instrument_id,
                    id,
                    account_id,
                    UUID4::new(),
                    time,
                    time,
                )))
                .unwrap();
            order
                .apply(OrderEventAny::Accepted(OrderAccepted::new(
                    trader,
                    strategy,
                    instrument_id,
                    id,
                    venue_id,
                    account_id,
                    UUID4::new(),
                    time,
                    time,
                    false,
                )))
                .unwrap();
            order
                .apply(OrderEventAny::Filled(OrderFilled::new(
                    trader,
                    strategy,
                    instrument_id,
                    id,
                    venue_id,
                    account_id,
                    "cached-trade".into(),
                    OrderSide::Buy,
                    OrderType::Limit,
                    quantity,
                    price,
                    Currency::USD(),
                    LiquiditySide::Maker,
                    UUID4::new(),
                    time,
                    time,
                    false,
                    None,
                    Some(Money::zero(Currency::USD())),
                    None,
                )))
                .unwrap();

            cache
                .borrow_mut()
                .add_instrument(InstrumentAny::BinaryOption(instrument))
                .unwrap();
            cache
                .borrow_mut()
                .add_order(order, None, Some(client.client_id()), false)
                .unwrap();
            client.restore_cache().unwrap();

            let mut state = client.private.lock().unwrap();
            assert_eq!(state.orders[&id].order.status(), OrderStatus::Filled);
            account::fixtures::seed_total(&mut state.ledger, Decimal::ONE, time).unwrap();
            let amounts = state.ledger.amounts().unwrap();
            assert_eq!(amounts.unsettled, expected_lock, "cached shard {shard}");
            assert_eq!(
                amounts.balance.free.as_decimal(),
                Decimal::ONE - expected_lock
            );
        }
    }

    #[rstest::rstest]
    fn report_first_external_fill_reserves_cash_before_reconciliation() {
        let config = KalshiExecutionClientConfig {
            api_key_id: Some("external-fill-test".into()),
            private_key: Some(keys::rsa_pkcs8().into()),
            exchange_index: 3,
            ..Default::default()
        };
        let cache = Rc::new(RefCell::new(Cache::default()));
        let core = ExecutionClientCore::new(
            "TRADER-001".into(),
            "KALSHI".into(),
            *KALSHI_VENUE,
            OmsType::Netting,
            config.account_id,
            AccountType::Cash,
            Some(Currency::USD()),
            Rc::clone(&cache),
        );
        let mut client = KalshiExecutionClient::new(core, config, cache.into()).unwrap();
        let (sender, mut output) = tokio::sync::mpsc::unbounded_channel();
        client.emitter.set_sender(sender);
        let total = Decimal::new(10001, 4);
        let source_time = UnixNanos::from(1_000_000_000);
        account::fixtures::seed_total(
            &mut client.private.lock().unwrap().ledger,
            total,
            source_time,
        )
        .unwrap();

        let fixtures: serde_json::Value =
            serde_json::from_str(include_str!("../test_data/rest_responses.json")).unwrap();
        let mut source = fixtures["order"]["order"].clone();
        source["client_order_id"] = "".into();
        let source: VenueOrder = serde_json::from_value(source).unwrap();
        let fill_time = timestamp(&source.created_time).unwrap();
        let mut report = FillReport::new(
            client.core.account_id,
            parse_instrument_id(&source.ticker).unwrap(),
            "order-a".into(),
            "fill-a".into(),
            OrderSide::Sell,
            Quantity::from("0.10"),
            Price::from("0.60"),
            Money::from_decimal_exact(Decimal::new(1, 4), Currency::USD()).unwrap(),
            LiquiditySide::Taker,
            None,
            None,
            fill_time,
            fill_time,
            None,
        );
        let mut intake = ReportIntake::default();
        {
            let cache = client.core.cache();
            let private = client.private.lock().unwrap();
            let order = client.report_order_identity(&private, Some(&cache), &source).unwrap();
            let mut registry = private.registry.lock().unwrap();
            client
                .observe_converted_fill(&source, &mut report, &order, &mut registry, &mut intake)
                .unwrap();
        }
        client
            .admit_reports(&[], std::slice::from_ref(&report), Some(&intake), None)
            .unwrap();

        let ExecutionEvent::Account(cash) = output.try_recv().unwrap() else {
            panic!("expected local Cash publication before reconciliation");
        };
        assert!(!cash.is_reported);
        assert_eq!(cash.ts_event, source_time);
        assert_eq!(cash.balances[0].total.as_decimal(), total);
        assert_eq!(cash.balances[0].locked.as_decimal(), Decimal::new(401, 4));
        assert_eq!(cash.balances[0].free.as_decimal(), Decimal::new(9600, 4));

        client
            .admit_reports(&[], &[report], Some(&intake), None)
            .unwrap();
        assert!(output.try_recv().is_err());
    }

    #[cfg(not(all(feature = "simulation", madsim)))]
    #[rstest::rstest]
    #[case::discovery_ok(false)]
    #[case::discovery_403(true)]
    #[tokio::test]
    async fn execution_tier_fallback_applies_only_on_restricted_discovery(#[case] force_403: bool) {
        use std::{sync::atomic::AtomicUsize, time::Duration};

        use axum::{
            Json, Router,
            http::StatusCode,
            routing::{get, post},
        };
        use nautilus_core::string::secret::SecretString;

        use crate::http::{
            models::{BookSide, FixedPoint, SelfTradePrevention, TimeInForce as VenueTimeInForce},
            query::CreateOrderRequest,
        };

        let limits_reads = Arc::new(AtomicUsize::new(0));
        let costs_reads = Arc::new(AtomicUsize::new(0));
        let writes = Arc::new(AtomicUsize::new(0));
        let valid_costs = Arc::new(AtomicBool::new(true));
        let fixture: serde_json::Value =
            serde_json::from_str(include_str!("../test_data/quota_responses.json")).unwrap();
        let restricted = fixture["subaccount_restricted"].clone();
        let limits: serde_json::Value =
            serde_json::from_str(include_str!("../test_data/rest_responses.json")).unwrap();
        // Discovery-success limits: use the fixture limits as reported (write
        // refill 303, capacity 404). The 403 case returns the restricted error.
        let discovered = limits["limits"].clone();

        let create = limits["create"].clone();

        let routes = Router::new()
            .route(
                "/portfolio/events/orders",
                post({
                    let writes = Arc::clone(&writes);
                    move || {
                        writes.fetch_add(1, Ordering::SeqCst);
                        let create = create.clone();
                        async move { Json(create) }
                    }
                }),
            )
            .route(
                "/account/limits",
                get({
                    let reads = Arc::clone(&limits_reads);
                    move || {
                        let _ = reads.fetch_add(1, Ordering::SeqCst);

                        let response = if force_403 {
                            (StatusCode::FORBIDDEN, Json(restricted.clone()))
                        } else {
                            (StatusCode::OK, Json(discovered.clone()))
                        };

                        async move { response }
                    }
                }),
            )
            .route(
                "/account/endpoint_costs",
                get({
                    let reads = Arc::clone(&costs_reads);
                    let valid = Arc::clone(&valid_costs);
                    move || {
                        let _ = reads.fetch_add(1, Ordering::SeqCst);

                        let cost = if valid.load(Ordering::SeqCst) { 10 } else { 0 };

                        async move {
                            Json(serde_json::json!({"default_cost": cost, "endpoint_costs": []}))
                        }
                    }
                }),
            );

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url: SecretString = format!("http://{}", listener.local_addr().unwrap()).into();

        let server = tokio::spawn(async move { axum::serve(listener, routes).await.unwrap() });

        let transport = KalshiDataClientConfig {
            api_key_id: Some("explicit-quota-test".into()),
            private_key: Some(keys::rsa_pkcs8().into()),
            base_url_http: Some(url.clone()),
            ..Default::default()
        };

        let data = KalshiHttpClient::new_authenticated(&transport).unwrap();

        let config = KalshiExecutionClientConfig {
            api_key_id: transport.api_key_id,
            private_key: transport.private_key,
            base_url_http: Some(url),
            quota_tier_override: Some("advanced".into()),
            ..Default::default()
        };

        let cache = Rc::new(RefCell::new(Cache::default()));
        let core = ExecutionClientCore::new(
            "TRADER-001".into(),
            "KALSHI".into(),
            *KALSHI_VENUE,
            OmsType::Netting,
            config.account_id,
            AccountType::Cash,
            Some(Currency::USD()),
            Rc::clone(&cache),
        );

        let execution = KalshiExecutionClient::new(core, config, Rc::clone(&cache).into()).unwrap();
        let (data_batch, execution_batch) = tokio::join!(
            data.batch_size(Method::POST),
            execution.http.batch_size(Method::POST)
        );
        // Discovery is always attempted now, so /account/limits is called.
        assert!(limits_reads.load(Ordering::SeqCst) >= 1);

        if force_403 {
            // Restricted key: the configured Advanced fallback applies
            // (900-token budget, capped at the venue's 30-order limit).
            assert_eq!(data_batch.unwrap(), 30);
            assert_eq!(execution_batch.unwrap(), 30);
        } else {
            // Discovery succeeded: the limits Kalshi reports win over the
            // configured fallback. Both clients share the discovered limits
            // (write capacity 404 / cost 10 = 40).
            assert_eq!(data_batch.unwrap(), 40);
            assert_eq!(execution_batch.unwrap(), 40);
        }

        assert_eq!(costs_reads.load(Ordering::SeqCst), 1);

        let request = CreateOrderRequest {
            ticker: "QUOTA-TEST".into(),
            side: BookSide::Bid,
            count: FixedPoint(Decimal::ONE),
            price: FixedPoint(Decimal::new(50, 2)),
            time_in_force: VenueTimeInForce::GoodTillCanceled,
            self_trade_prevention_type: SelfTradePrevention::Maker,
            subaccount: 0,
            exchange_index: 3,
            client_order_id: Some("quota-order".into()),
            expiration_time: None,
            post_only: None,
            cancel_order_on_pause: None,
            reduce_only: None,
        };

        execution.http.create_order(&request).await.unwrap();

        let advance = |secs| async move {
            tokio::time::pause();
            tokio::time::advance(Duration::from_secs(secs)).await;
            tokio::time::resume();
        };

        advance(60).await;
        execution.http.create_order(&request).await.unwrap();
        assert_eq!(writes.load(Ordering::SeqCst), 2);
        assert_eq!(costs_reads.load(Ordering::SeqCst), 2);

        advance(60).await;
        valid_costs.store(false, Ordering::SeqCst);
        let e = execution.http.create_order(&request).await.unwrap_err();
        assert!(e.is_definitely_not_sent());
        assert!(execution.http.create_order(&request).await.is_err());
        assert_eq!(writes.load(Ordering::SeqCst), 2);
        assert_eq!(costs_reads.load(Ordering::SeqCst), 3);

        valid_costs.store(true, Ordering::SeqCst);
        advance(5).await;
        execution.http.create_order(&request).await.unwrap();
        assert_eq!(writes.load(Ordering::SeqCst), 3);
        assert_eq!(costs_reads.load(Ordering::SeqCst), 4);
        // Discovery was attempted on every refresh, so /account/limits was
        // called at least once in both cases.
        assert!(limits_reads.load(Ordering::SeqCst) >= 1);
        server.abort();
    }

    #[cfg(not(all(feature = "simulation", madsim)))]
    #[tokio::test]
    async fn fallback_then_unrelated_limits_error_blocks_writes() {
        use std::{sync::atomic::AtomicUsize, time::Duration};

        use axum::{
            Json, Router,
            http::StatusCode,
            routing::{get, post},
        };
        use nautilus_core::string::secret::SecretString;

        use crate::http::{
            models::{BookSide, FixedPoint, SelfTradePrevention, TimeInForce as VenueTimeInForce},
            query::CreateOrderRequest,
        };

        let limits_reads = Arc::new(AtomicUsize::new(0));
        let costs_reads = Arc::new(AtomicUsize::new(0));
        let writes = Arc::new(AtomicUsize::new(0));
        let fixture: serde_json::Value =
            serde_json::from_str(include_str!("../test_data/quota_responses.json")).unwrap();
        let restricted = fixture["subaccount_restricted"].clone();
        let limits: serde_json::Value =
            serde_json::from_str(include_str!("../test_data/rest_responses.json")).unwrap();
        let create = limits["create"].clone();
        let unrelated = serde_json::json!({"error": "forbidden"});

        let routes = Router::new()
            .route(
                "/portfolio/events/orders",
                post({
                    let writes = Arc::clone(&writes);
                    move || {
                        writes.fetch_add(1, Ordering::SeqCst);
                        let create = create.clone();
                        async move { Json(create) }
                    }
                }),
            )
            .route(
                "/account/limits",
                get({
                    let reads = Arc::clone(&limits_reads);
                    move || {
                        // First refresh: the restricted-key 403 applies the
                        // configured Advanced fallback. Later refreshes: an
                        // unrelated limits error (a 403 without the
                        // restriction message) must fail the refresh.
                        let n = reads.fetch_add(1, Ordering::SeqCst);
                        let response = if n == 0 {
                            (StatusCode::FORBIDDEN, Json(restricted.clone()))
                        } else {
                            (StatusCode::FORBIDDEN, Json(unrelated.clone()))
                        };

                        async move { response }
                    }
                }),
            )
            .route(
                "/account/endpoint_costs",
                get({
                    let reads = Arc::clone(&costs_reads);
                    move || {
                        let _ = reads.fetch_add(1, Ordering::SeqCst);

                        async move {
                            Json(serde_json::json!({"default_cost": 10, "endpoint_costs": []}))
                        }
                    }
                }),
            );

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url: SecretString = format!("http://{}", listener.local_addr().unwrap()).into();

        let server = tokio::spawn(async move { axum::serve(listener, routes).await.unwrap() });

        let transport = KalshiDataClientConfig {
            api_key_id: Some("explicit-quota-test".into()),
            private_key: Some(keys::rsa_pkcs8().into()),
            base_url_http: Some(url.clone()),
            ..Default::default()
        };

        let data = KalshiHttpClient::new_authenticated(&transport).unwrap();

        let config = KalshiExecutionClientConfig {
            api_key_id: transport.api_key_id,
            private_key: transport.private_key,
            base_url_http: Some(url),
            quota_tier_override: Some("advanced".into()),
            ..Default::default()
        };

        let cache = Rc::new(RefCell::new(Cache::default()));
        let core = ExecutionClientCore::new(
            "TRADER-001".into(),
            "KALSHI".into(),
            *KALSHI_VENUE,
            OmsType::Netting,
            config.account_id,
            AccountType::Cash,
            Some(Currency::USD()),
            Rc::clone(&cache),
        );

        let execution = KalshiExecutionClient::new(core, config, Rc::clone(&cache).into()).unwrap();
        let (data_batch, execution_batch) = tokio::join!(
            data.batch_size(Method::POST),
            execution.http.batch_size(Method::POST)
        );
        // The fallback applies (Advanced, capped at 30).
        assert_eq!(data_batch.unwrap(), 30);
        assert_eq!(execution_batch.unwrap(), 30);

        let request = CreateOrderRequest {
            ticker: "QUOTA-TEST".into(),
            side: BookSide::Bid,
            count: FixedPoint(Decimal::ONE),
            price: FixedPoint(Decimal::new(50, 2)),
            time_in_force: VenueTimeInForce::GoodTillCanceled,
            self_trade_prevention_type: SelfTradePrevention::Maker,
            subaccount: 0,
            exchange_index: 3,
            client_order_id: Some("quota-order".into()),
            expiration_time: None,
            post_only: None,
            cancel_order_on_pause: None,
            reduce_only: None,
        };

        execution.http.create_order(&request).await.unwrap();
        assert_eq!(writes.load(Ordering::SeqCst), 1);

        // Expire the discovery TTL so the next order triggers a refresh,
        // which now hits the unrelated limits error with valid costs.
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(60)).await;
        tokio::time::resume();

        let e = execution.http.create_order(&request).await.unwrap_err();
        assert!(e.is_definitely_not_sent());
        assert_eq!(writes.load(Ordering::SeqCst), 1);
        assert_eq!(costs_reads.load(Ordering::SeqCst), 2);
        server.abort();
    }

    #[cfg(not(all(feature = "simulation", madsim)))]
    #[rstest::rstest]
    #[case::create(Method::POST)]
    #[case::cancel(Method::DELETE)]
    #[tokio::test]
    async fn oversized_batch_stays_local_under_advanced_fallback(#[case] method: Method) {
        use std::sync::atomic::AtomicUsize;

        use axum::{
            Json, Router,
            http::StatusCode,
            routing::{MethodFilter, get, on},
        };
        use nautilus_core::string::secret::SecretString;

        use crate::http::{
            error::KalshiHttpError,
            models::{BookSide, FixedPoint, SelfTradePrevention, TimeInForce as VenueTimeInForce},
            query::{
                BatchCancelRequest, BatchCreateRequest, CancelOrderRequest, CreateOrderRequest,
            },
        };

        let limits_reads = Arc::new(AtomicUsize::new(0));
        let costs_reads = Arc::new(AtomicUsize::new(0));
        let writes = Arc::new(AtomicUsize::new(0));
        let fixture: serde_json::Value =
            serde_json::from_str(include_str!("../test_data/quota_responses.json")).unwrap();
        let restricted = fixture["subaccount_restricted"].clone();

        let routes = Router::new()
            .route(
                "/portfolio/events/orders/batched",
                on(MethodFilter::POST.or(MethodFilter::DELETE), {
                    let writes = Arc::clone(&writes);
                    move |Json(body): Json<serde_json::Value>| {
                        writes.fetch_add(1, Ordering::SeqCst);

                        let orders: Vec<_> = body["orders"]
                            .as_array()
                            .unwrap()
                            .iter()
                            .map(|order| {
                                if let Some(id) = order["order_id"].as_str() {
                                    serde_json::json!({"order_id": id, "reduced_by": "1.00"})
                                } else {
                                    serde_json::json!({"client_order_id": order["client_order_id"]})
                                }
                            })
                            .collect();

                        async move { Json(serde_json::json!({ "orders": orders })) }
                    }
                }),
            )
            .route(
                "/account/limits",
                get({
                    let reads = Arc::clone(&limits_reads);
                    move || {
                        let _ = reads.fetch_add(1, Ordering::SeqCst);
                        async move { (StatusCode::FORBIDDEN, Json(restricted.clone())) }
                    }
                }),
            )
            .route(
                "/account/endpoint_costs",
                get({
                    let reads = Arc::clone(&costs_reads);
                    move || {
                        let _ = reads.fetch_add(1, Ordering::SeqCst);

                        async move {
                            Json(serde_json::json!({"default_cost": 10, "endpoint_costs": []}))
                        }
                    }
                }),
            );

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url: SecretString = format!("http://{}", listener.local_addr().unwrap()).into();

        let server = tokio::spawn(async move { axum::serve(listener, routes).await.unwrap() });

        let transport = KalshiDataClientConfig {
            api_key_id: Some("explicit-quota-test".into()),
            private_key: Some(keys::rsa_pkcs8().into()),
            base_url_http: Some(url.clone()),
            ..Default::default()
        };

        let data = KalshiHttpClient::new_authenticated(&transport).unwrap();

        let config = KalshiExecutionClientConfig {
            api_key_id: transport.api_key_id,
            private_key: transport.private_key,
            base_url_http: Some(url),
            quota_tier_override: Some("advanced".into()),
            ..Default::default()
        };

        let cache = Rc::new(RefCell::new(Cache::default()));
        let core = ExecutionClientCore::new(
            "TRADER-001".into(),
            "KALSHI".into(),
            *KALSHI_VENUE,
            OmsType::Netting,
            config.account_id,
            AccountType::Cash,
            Some(Currency::USD()),
            Rc::clone(&cache),
        );

        let execution = KalshiExecutionClient::new(core, config, Rc::clone(&cache).into()).unwrap();

        let create_batch = |count: usize| {
            let orders = (0..count)
                .map(|i| CreateOrderRequest {
                    ticker: "QUOTA-TEST".into(),
                    side: BookSide::Bid,
                    count: FixedPoint(Decimal::ONE),
                    price: FixedPoint(Decimal::new(50, 2)),
                    time_in_force: VenueTimeInForce::GoodTillCanceled,
                    self_trade_prevention_type: SelfTradePrevention::Maker,
                    subaccount: 0,
                    exchange_index: 3,
                    client_order_id: Some(format!("batch-{i:02}")),
                    expiration_time: None,
                    post_only: None,
                    cancel_order_on_pause: None,
                    reduce_only: None,
                })
                .collect();

            BatchCreateRequest { orders }
        };

        let cancel_batch = |count| BatchCancelRequest {
            orders: (0..count)
                .map(|i| CancelOrderRequest {
                    order_id: format!("venue-{i:02}"),
                    subaccount: 0,
                    exchange_index: 3,
                    market_ticker: Some("QUOTA-TEST".into()),
                })
                .collect(),
        };

        let submit = |count| {
            let data = &data;
            let method = &method;
            async move {
                if *method == Method::POST {
                    data.batch_create_orders(&create_batch(count))
                        .await
                        .map(|response| response.orders.len())
                } else {
                    data.batch_cancel_orders(&cancel_batch(count))
                        .await
                        .map(|response| response.orders.len())
                }
            }
        };

        let error = submit(31).await.unwrap_err();
        assert!(matches!(
            error,
            KalshiHttpError::Quota("batch exceeds the per-request order limit")
        ));
        assert!(error.is_definitely_not_sent());
        assert_eq!(limits_reads.load(Ordering::SeqCst), 1);
        assert_eq!(costs_reads.load(Ordering::SeqCst), 1);
        assert_eq!(writes.load(Ordering::SeqCst), 0);

        assert_eq!(execution.http.batch_size(method.clone()).await.unwrap(), 30);
        assert_eq!(submit(30).await.unwrap(), 30);
        assert_eq!(writes.load(Ordering::SeqCst), 1);
        server.abort();
    }

    #[rstest::rstest]
    fn reset_isolates_retired_definitions_and_preserves_unconsumed_submission_identity_and_funds() {
        let (sender, mut output) = tokio::sync::mpsc::unbounded_channel();
        nautilus_common::live::runner::set_exec_event_sender(sender);
        let cache = Rc::new(RefCell::new(Cache::default()));

        let config = KalshiExecutionClientConfig {
            api_key_id: Some("reset-test".into()),
            private_key: Some(keys::rsa_pkcs8().into()),
            ..Default::default()
        };

        let core = ExecutionClientCore::new(
            "TRADER-001".into(),
            "KALSHI".into(),
            *KALSHI_VENUE,
            OmsType::Netting,
            config.account_id,
            AccountType::Cash,
            Some(Currency::USD()),
            Rc::clone(&cache),
        );

        let mut client =
            KalshiExecutionClient::new(core, config, Rc::clone(&cache).into()).unwrap();
        let mut order = OrderTestBuilder::new(OrderType::Limit)
            .instrument_id("RESET.KALSHI".into())
            .client_order_id("reset-order".into())
            .quantity(Quantity::from("1.25"))
            .price(Price::from("0.600000"))
            .time_in_force(TimeInForce::Gtc)
            .build();
        let id = order.client_order_id();
        cache
            .borrow_mut()
            .add_order(order.clone(), None, Some(client.client_id()), false)
            .unwrap();
        {
            let mut state = client.private.lock().unwrap();
            account::fixtures::seed_total(
                &mut state.ledger,
                Decimal::from(3),
                UnixNanos::default(),
            )
            .unwrap();
            state
                .submit(&mut order, Decimal::new(7845, 4), None, &client.emitter)
                .unwrap();
        }

        let balance = client.private.lock().unwrap().ledger.balance().unwrap();
        let retired_definitions = Arc::clone(&client.definitions);
        client.reset().unwrap();

        let mut retired = nautilus_model::instruments::stubs::binary_option();
        retired.id = InstrumentId::from("RESET.KALSHI");
        let retired_id = retired.id;
        retired_definitions
            .write()
            .unwrap()
            .insert(retired_id, retired);

        assert!(!client.definitions.read().unwrap().contains_key(&retired_id));
        assert_eq!(
            cache.borrow().order(&id).unwrap().status(),
            OrderStatus::Initialized
        );
        let mut state = client.private.lock().unwrap();
        assert_eq!(state.orders[&id].order.status(), OrderStatus::Submitted);
        assert_eq!(state.orders[&id].order.client_order_id(), id);
        assert_eq!(state.ledger.balance().unwrap(), balance);
        assert_eq!(
            state
                .ledger
                .reserve(id, Decimal::new(7845, 4))
                .unwrap_err()
                .to_string(),
            "Kalshi command already owns funds"
        );
        assert!(matches!(
            output.try_recv().unwrap(),
            ExecutionEvent::Account(_)
        ));
        assert!(matches!(
            output.try_recv().unwrap(),
            ExecutionEvent::Order(OrderEventAny::Submitted(_))
        ));
        assert!(output.try_recv().is_err());
    }

    #[rstest::rstest]
    #[case::ordinary(None, false)]
    #[case::unsent(Some(false), false)]
    #[case::unsent_other_order(Some(false), true)]
    #[case::dispatched(Some(true), false)]
    fn order_query_preserves_recovery_for_pending_native_changes(
        #[case] dispatched: Option<bool>,
        #[case] other_order: bool,
    ) {
        let cache = Rc::new(RefCell::new(Cache::default()));

        let config = KalshiExecutionClientConfig {
            api_key_id: Some("query-test".into()),
            private_key: Some(keys::rsa_pkcs8().into()),
            ..Default::default()
        };

        let core = ExecutionClientCore::new(
            "TRADER-001".into(),
            "KALSHI".into(),
            *KALSHI_VENUE,
            OmsType::Netting,
            config.account_id,
            AccountType::Cash,
            Some(Currency::USD()),
            Rc::clone(&cache),
        );

        let mut client =
            KalshiExecutionClient::new(core, config, Rc::clone(&cache).into()).unwrap();
        let order = OrderTestBuilder::new(OrderType::Limit)
            .instrument_id("QUERY.KALSHI".into())
            .client_order_id("query-order".into())
            .quantity(Quantity::from("1.25"))
            .price(Price::from("0.600000"))
            .time_in_force(TimeInForce::Gtc)
            .build();
        let other = OrderTestBuilder::new(OrderType::Limit)
            .instrument_id("QUERY.KALSHI".into())
            .client_order_id("other-order".into())
            .quantity(Quantity::from("2.50"))
            .price(Price::from("0.700000"))
            .time_in_force(TimeInForce::Gtc)
            .build();
        let id = order.client_order_id();
        cache
            .borrow_mut()
            .add_order(order.clone(), None, Some(client.client_id()), false)
            .unwrap();
        cache
            .borrow_mut()
            .add_order(other.clone(), None, Some(client.client_id()), false)
            .unwrap();
        let (refresh, mut requests) = tokio::sync::mpsc::unbounded_channel();
        client.refresh = Some(refresh);
        client
            .ready
            .store(dispatched != Some(true), Ordering::Release);

        let session = {
            let mut state = client.private.lock().unwrap();
            state.restore(order.clone());
            let other_id = other.client_order_id();
            state.restore(other);
            state.epoch = Some((3, 4));
            if let Some(dispatched) = dispatched {
                state.mutations.insert(
                    if other_order { other_id } else { id },
                    PendingMutation {
                        command_id: UUID4::new(),
                        terms: None,
                        acknowledgement: None,
                        started: order.ts_last(),
                        dispatched,
                    },
                );
            }

            state.session.clone()
        };

        client
            .query_order(QueryOrder::new(
                client.core.trader_id,
                Some(client.client_id()),
                order.strategy_id(),
                order.instrument_id(),
                id,
                None,
                UUID4::new(),
                UnixNanos::default(),
                None,
                None,
            ))
            .unwrap();

        let state = client.private.lock().unwrap();
        assert_eq!(
            state.registry.lock().unwrap().hydrated_clients().len(),
            2,
            "query must not restore or inspect cached order history"
        );
        let pending = dispatched.is_some();
        assert_eq!(state.session == session, pending);
        assert_eq!(state.epoch, pending.then_some((3, 4)));
        assert_eq!(
            client.ready.load(Ordering::Acquire),
            dispatched == Some(false)
        );
        assert!(matches!(
            requests.try_recv(),
            Ok(PrivateStreamCommand::Refresh)
        ));
        assert!(requests.try_recv().is_err());
        assert_eq!(state.orders[&id].order.quantity(), Quantity::from("1.25"));
        assert_eq!(
            state.orders[&id].order.price(),
            Some(Price::from("0.600000"))
        );
    }

    #[cfg(not(all(feature = "simulation", madsim)))]
    #[tokio::test]
    async fn eligible_account_query_publishes_authoritative_cash_without_recovery() {
        use std::sync::atomic::AtomicUsize;

        use axum::{Json, Router, http::Uri, routing::get};
        use nautilus_common::clock::VirtualClock;
        use nautilus_portfolio::{Portfolio, config::PortfolioConfig};

        tokio::time::timeout(Duration::from_secs(10), async {
            let fixtures: serde_json::Value =
                serde_json::from_str(include_str!("../test_data/rest_responses.json")).unwrap();
            let limits = fixtures["limits"].clone();
            let costs = fixtures["costs"].clone();
            let attempts = Arc::new(AtomicUsize::new(0));
            let routes = Router::new()
                .route("/account/limits", get(move || async move { Json(limits) }))
                .route(
                    "/account/endpoint_costs",
                    get(move || async move { Json(costs) }),
                )
                .route(
                    "/portfolio/balance",
                    get({
                        let attempts = Arc::clone(&attempts);
                        move |uri: Uri| async move {
                            assert_eq!(uri.query(), Some("subaccount=7&exchange_index=3"));
                            attempts.fetch_add(1, Ordering::SeqCst);
                            Json(serde_json::json!({
                                "balance": 200,
                                "balance_dollars": "2.0002",
                                "portfolio_value": 900,
                                "updated_ts": 2,
                            }))
                        }
                    }),
                );
            let http = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let http_address = http.local_addr().unwrap();
            let server = tokio::spawn(async move { axum::serve(http, routes).await.unwrap() });

            let socket = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let ws_address = socket.local_addr().unwrap();
            let peer = tokio::spawn(async move {
                let (stream, _) = socket.accept().await.unwrap();
                let mut websocket = tokio_tungstenite::accept_async(stream).await.unwrap();
                while websocket.next().await.is_some() {}
            });

            let config = KalshiExecutionClientConfig {
                api_key_id: Some("account-query".into()),
                private_key: Some(keys::rsa_pkcs8().into()),
                base_url_http: Some(format!("http://{http_address}").into()),
                base_url_ws: Some(format!("ws://{ws_address}/ws").into()),
                subaccount: 7,
                exchange_index: 3,
                ..Default::default()
            };
            let cache = Rc::new(RefCell::new(Cache::default()));
            let core = ExecutionClientCore::new(
                "TRADER-001".into(),
                "KALSHI".into(),
                *KALSHI_VENUE,
                OmsType::Netting,
                config.account_id,
                AccountType::Cash,
                Some(Currency::USD()),
                Rc::clone(&cache),
            );
            let mut client =
                KalshiExecutionClient::new(core, config, Rc::clone(&cache).into()).unwrap();
            let (ws, _ws_events) = KalshiWebSocketClient::new_execution(
                client.transport.clone(),
                client.scoped_intake(),
            )
            .unwrap();
            ws.connect().await.unwrap();
            let epoch = ws.connection_epoch().unwrap();
            client.ws_client = Some(ws.clone());
            let (requests, mut recovery) = tokio::sync::mpsc::unbounded_channel();
            client.refresh = Some(requests);
            let (sender, mut output) = tokio::sync::mpsc::unbounded_channel();
            client.emitter.set_sender(sender);
            {
                let mut state = client.private.lock().unwrap();

                state.epoch = Some(epoch);
                account::fixtures::seed_total(
                    &mut state.ledger,
                    Decimal::new(10001, 4),
                    UnixNanos::from(1_000_000_000),
                )
                .unwrap();
                state.publish_balance(&client.emitter, false, true).unwrap();
            }
            let ExecutionEvent::Account(previous) = output.try_recv().unwrap() else {
                panic!("expected the Cash snapshot preceding the account query");
            };
            let mut portfolio = Portfolio::new(
                Rc::new(RefCell::new(VirtualClock::new())),
                cache,
                Some(
                    PortfolioConfig::builder()
                        .equity_curve(false)
                        .build()
                        .unwrap(),
                ),
            );
            client.install_account_watch();
            portfolio.update_account(&previous);
            assert!(matches!(
                recovery.try_recv(),
                Ok(PrivateStreamCommand::AccountObserved)
            ));
            {
                let mut state = client.private.lock().unwrap();
                assert!(state.owner_account_ready());
                state.rebase();
                state.epoch = Some(epoch);
                // Query jobs use the shared runtime's clock
                state.next_balance_attempt = Some(Instant::now());
            }

            client
                .query_account(QueryAccount::new(
                    client.core.trader_id,
                    Some(client.client_id()),
                    client.account_id(),
                    UUID4::new(),
                    UnixNanos::default(),
                    None,
                    None,
                ))
                .unwrap();

            let ExecutionEvent::Account(cash) = output.recv().await.unwrap() else {
                panic!("expected an authoritative Cash event from the account query");
            };
            assert!(cash.is_reported);
            assert_eq!(cash.account_id, client.account_id());
            assert_ne!(cash.event_id, previous.event_id);
            assert!(cash.ts_event > previous.ts_event);
            assert_eq!(cash.ts_event, UnixNanos::from(2_000_000_000));
            assert_eq!(cash.balances[0].total.as_decimal(), Decimal::new(20002, 4));
            assert_eq!(cash.balances[0].locked.as_decimal(), Decimal::ZERO);
            assert_eq!(cash.balances[0].free.as_decimal(), Decimal::new(20002, 4));
            assert_eq!(attempts.load(Ordering::SeqCst), 1);
            assert!(recovery.try_recv().is_err());
            assert!(!client.private.lock().unwrap().owner_account_ready());

            portfolio.update_account(&previous);
            assert!(!client.private.lock().unwrap().owner_account_ready());
            portfolio.update_account(&cash);
            assert!(client.private.lock().unwrap().owner_account_ready());
            for _ in 0..2 {
                assert!(matches!(
                    recovery.try_recv(),
                    Ok(PrivateStreamCommand::AccountObserved)
                ));
            }
            assert!(recovery.try_recv().is_err());

            ws.stop().await.unwrap();
            client.disconnect().await.unwrap();
            peer.await.unwrap();
            server.abort();
        })
        .await
        .unwrap();
    }

    #[cfg(not(all(feature = "simulation", madsim)))]
    #[tokio::test]
    async fn connected_requires_the_transport_epoch_covered_by_account_recovery() {
        tokio::time::timeout(Duration::from_secs(10), async {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let peer = tokio::spawn(async move {
                let (stream, _) = listener.accept().await.unwrap();
                let mut ws_client = tokio_tungstenite::accept_async(stream).await.unwrap();
                while ws_client.next().await.is_some() {}
            });

            let config = KalshiExecutionClientConfig {
                api_key_id: Some("epoch-test".into()),
                private_key: Some(keys::rsa_pkcs8().into()),
                base_url_ws: Some(format!("ws://{address}/ws").into()),
                ..Default::default()
            };

            let cache = Rc::new(RefCell::new(Cache::default()));

            let core = ExecutionClientCore::new(
                "TRADER-001".into(),
                "KALSHI".into(),
                *KALSHI_VENUE,
                OmsType::Netting,
                config.account_id,
                AccountType::Cash,
                Some(Currency::USD()),
                Rc::clone(&cache),
            );

            let mut client =
                KalshiExecutionClient::new(core, config, Rc::clone(&cache).into()).unwrap();
            let (ws_client, _events) = KalshiWebSocketClient::new_execution(
                client.transport.clone(),
                client.scoped_intake(),
            )
            .unwrap();
            ws_client.connect().await.unwrap();
            let epoch = ws_client.connection_epoch().unwrap();
            client.ws_client = Some(ws_client.clone());
            client.ready.store(true, Ordering::Release);
            client.core.set_connected();

            let session = {
                let mut state = client.private.lock().unwrap();
                state.epoch = Some(epoch);
                state.session.clone()
            };

            let info =
                Params::new([("kalshi_session".into(), serde_json::Value::String(session))].into());
            let zero = Money::zero(Currency::USD());
            let balance = AccountBalance::new(zero, zero, zero);
            let event = AccountState::new(
                client.account_id(),
                AccountType::Cash,
                vec![balance],
                Vec::new(),
                true,
                UUID4::new(),
                UnixNanos::from(1),
                UnixNanos::from(2),
                Some(Currency::USD()),
            )
            .with_info(Some(info));
            cache
                .borrow_mut()
                .add_account(AccountAny::from(event.clone()))
                .unwrap();
            assert!(client.is_connected());
            client.private.lock().unwrap().epoch = Some((epoch.0.wrapping_add(1), epoch.1));
            assert!(!client.is_connected());
            client.private.lock().unwrap().epoch = Some((epoch.0, epoch.1.wrapping_add(1)));
            assert!(!client.is_connected());
            client.private.lock().unwrap().epoch = None;
            assert!(!client.is_connected());
            client.private.lock().unwrap().epoch = Some(epoch);
            assert!(client.is_connected());
            let mut stale = event.clone();
            stale.info = Some(Params::new(
                [(
                    "kalshi_session".into(),
                    serde_json::Value::String("stale-session".into()),
                )]
                .into(),
            ));
            cache
                .borrow_mut()
                .add_account(AccountAny::from(stale))
                .unwrap();
            assert!(!client.is_connected());
            cache
                .borrow_mut()
                .add_account(AccountAny::from(event))
                .unwrap();
            assert!(client.is_connected());
            ws_client.stop().await.unwrap();
            assert!(!client.is_connected());
            peer.await.unwrap();
        })
        .await
        .unwrap();
    }

    /// Finding 1. The chunk token is the `SubmitOrderList` command UUID passed by
    /// value. An empty `CancelAllOrders` and a denied list stay in the dedup set
    /// and do not label the next chunk. Design:70. Nautilus structure section 5.
    #[cfg(not(all(feature = "simulation", madsim)))]
    #[tokio::test]
    async fn submit_order_list_chunk_uses_the_originating_command() {
        use axum::{
            Json, Router,
            http::StatusCode,
            routing::{get, post},
        };
        use nautilus_model::{
            enums::OrderSide,
            identifiers::{OrderListId, StrategyId},
            orders::OrderList,
            types::{Price, Quantity},
        };

        tokio::time::timeout(Duration::from_secs(15), async {
            let limits: serde_json::Value =
                serde_json::from_str(include_str!("../test_data/rest_responses.json")).unwrap();
            let discovered = limits["limits"].clone();
            let routes = Router::new()
                .route(
                    "/account/limits",
                    get(move || {
                        let discovered = discovered.clone();
                        async move { Json(discovered) }
                    }),
                )
                .route(
                    "/account/endpoint_costs",
                    get(|| async {
                        Json(serde_json::json!({"default_cost": 10, "endpoint_costs": []}))
                    }),
                )
                .route(
                    "/portfolio/events/orders/batched",
                    post(|| async { (StatusCode::TOO_MANY_REQUESTS, "rate limited") }),
                );
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let http_address = listener.local_addr().unwrap();
            let server = tokio::spawn(async move { axum::serve(listener, routes).await.unwrap() });

            let ws_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let ws_address = ws_listener.local_addr().unwrap();
            let peer = tokio::spawn(async move {
                let (stream, _) = ws_listener.accept().await.unwrap();
                let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();
                while socket.next().await.is_some() {}
            });

            let definitions: serde_json::Value =
                serde_json::from_str(include_str!("../test_data/instruments.json")).unwrap();
            let mut market_json = definitions["definitions"]["live"]["market"].clone();
            let mut event_json = definitions["definitions"]["live"]["event"].clone();
            market_json["exchange_index"] = serde_json::json!(3);
            event_json["exchange_index"] = serde_json::json!(3);
            let market: crate::http::models::Market = serde_json::from_value(market_json).unwrap();
            let event: crate::http::models::Event = serde_json::from_value(event_json).unwrap();
            let instrument =
                crate::http::parse::parse_instrument(&market, &event, UnixNanos::from(1)).unwrap();
            let instrument_id = instrument.id;

            let config = KalshiExecutionClientConfig {
                api_key_id: Some("command-identity".into()),
                private_key: Some(keys::rsa_pkcs8().into()),
                base_url_http: Some(format!("http://{http_address}").into()),
                base_url_ws: Some(format!("ws://{ws_address}/ws").into()),
                exchange_index: 3,
                ..Default::default()
            };
            let cache = Rc::new(RefCell::new(Cache::default()));
            let core = ExecutionClientCore::new(
                "TRADER-001".into(),
                "KALSHI".into(),
                *KALSHI_VENUE,
                OmsType::Netting,
                config.account_id,
                AccountType::Cash,
                Some(Currency::USD()),
                Rc::clone(&cache),
            );
            let mut client =
                KalshiExecutionClient::new(core, config, Rc::clone(&cache).into()).unwrap();
            cache
                .borrow_mut()
                .add_instrument(instrument.clone().into())
                .unwrap();
            let (events_tx, events_rx) = tokio::sync::mpsc::unbounded_channel();
            client.emitter.set_sender(events_tx);
            let (refresh_tx, refresh_rx) = tokio::sync::mpsc::unbounded_channel();
            client.refresh = Some(refresh_tx);
            let (ws_client, _ws_events) = KalshiWebSocketClient::new_execution(
                client.transport.clone(),
                client.scoped_intake(),
            )
            .unwrap();
            ws_client.connect().await.unwrap();
            client.ws_client = Some(ws_client);
            client.core.set_connected();

            let strategy_id = StrategyId::from("LIST-326");
            let trader_id = client.core.trader_id;
            let execution_client_id = client.client_id();
            let list_for =
                |order: &OrderAny, list_id: &str, command_id: UUID4| -> SubmitOrderList {
                    let order_list = OrderList::new(
                        OrderListId::new(list_id),
                        instrument_id,
                        strategy_id,
                        vec![order.client_order_id()],
                        UnixNanos::from(1),
                    );
                    SubmitOrderList::new(
                        trader_id,
                        Some(execution_client_id),
                        strategy_id,
                        order_list,
                        vec![OrderInitialized::from(order)],
                        None,
                        None,
                        None,
                        command_id,
                        UnixNanos::from(1),
                        None,
                    )
                };
            let build_order = |client_order_id: &str| {
                OrderTestBuilder::new(OrderType::Limit)
                    .trader_id(trader_id)
                    .strategy_id(strategy_id)
                    .instrument_id(instrument_id)
                    .client_order_id(client_order_id.into())
                    .side(OrderSide::Buy)
                    .quantity(Quantity::from("1.00"))
                    .price(Price::from("0.600000"))
                    .time_in_force(TimeInForce::Gtc)
                    .build()
            };

            let cancel_command = UUID4::new();
            client
                .cancel_all_orders(CancelAllOrders::new(
                    trader_id,
                    Some(execution_client_id),
                    strategy_id,
                    instrument_id,
                    None,
                    cancel_command,
                    UnixNanos::from(1),
                    None,
                    None,
                ))
                .unwrap();
            let denied_order = build_order("denied-child");
            let denied_command = UUID4::new();
            let denied =
                client.submit_order_list(list_for(&denied_order, "LIST-DENIED", denied_command));
            assert!(
                denied.is_err(),
                "an uncached child denies the list: {denied:?}"
            );

            let valid = build_order("listed-child");
            let valid_id = valid.client_order_id();
            cache
                .borrow_mut()
                .add_order(valid.clone(), None, Some(execution_client_id), false)
                .unwrap();
            let submit_command = UUID4::new();
            client
                .submit_order_list(list_for(&valid, "LIST-SUBMIT", submit_command))
                .unwrap();

            let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
            loop {
                let ready = client
                    .private
                    .lock()
                    .unwrap()
                    .batches_blocking_admission
                    .iter()
                    .any(|guard| guard.command == submit_command);
                if ready {
                    break;
                }
                assert!(
                    tokio::time::Instant::now() < deadline,
                    "the SubmitOrderList task did not register its own command"
                );
                tokio::time::sleep(Duration::from_millis(20)).await;
            }

            let state = client.private.lock().unwrap();
            assert!(state.batches.contains(&cancel_command));
            assert!(state.batches.contains(&denied_command));
            assert!(state.batches.contains(&submit_command));
            assert!(
                state
                    .batches_blocking_admission
                    .iter()
                    .all(|guard| guard.command != cancel_command
                        && guard.command != denied_command)
            );
            let guard = state
                .batches_blocking_admission
                .iter()
                .find(|guard| guard.command == submit_command)
                .unwrap();
            assert_eq!(guard.ordinal, 0);
            assert_eq!(guard.children, vec![valid_id]);
            assert_eq!(guard.outstanding, vec![valid_id]);
            drop(state);
            drop(events_rx);
            drop(refresh_rx);
            server.abort();
            client.ws_client.take().unwrap().stop().await.unwrap();
            peer.await.unwrap();
        })
        .await
        .unwrap();
    }

    /// A public readiness read must not promote a receipt-only Pending row.
    ///
    /// The reported Cash account and initialized orders are in place before either fill.
    /// Lifecycle events go through `ExecutionEngine::process`. The covering position exists
    /// before T. One `recover` returns Incomplete and leaves its copy undelivered. The test
    /// then calls `reconcile_fill_report` outside the send locks, before either getter read.
    /// `restore_cache` is the first `CacheReceipt`. Receipt after preparation and before
    /// reservation (Design:159, Design:167) is piece 9, not this test.
    /// Design:42, Design:56, Design:64, Design:68, Design:97, Design:100, Design:144,
    /// Design:146, Design:148, roots 1, 3, 4, and 6.
    #[cfg(not(all(feature = "simulation", madsim)))]
    #[tokio::test(flavor = "current_thread")]
    async fn readiness_read_does_not_promote_a_pending_receipt() {
        use std::sync::atomic::AtomicU64;

        use nautilus_common::{
            clock::{Clock, VirtualClock},
            msgbus::{self, TypedHandler},
        };
        use nautilus_execution::{
            engine::ExecutionEngine, order_manager::manager::OrderManager,
            reconciliation::fill_precedes_snapshot_reconciled_position,
        };
        use nautilus_model::{
            enums::{LiquiditySide, OrderSide, OrderStatus},
            events::{OrderAccepted, OrderFilled, OrderSubmitted},
            identifiers::{ClientOrderId, StrategyId, TradeId, VenueOrderId},
            types::{Currency, Money},
        };
        use rust_decimal::Decimal;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        struct Cleanup {
            topic: String,
            handler: Option<TypedHandler<OrderEventAny>>,
        }
        impl Drop for Cleanup {
            fn drop(&mut self) {
                if let Some(handler) = self.handler.take() {
                    msgbus::unsubscribe_order_events(self.topic.as_str().into(), &handler);
                }
            }
        }

        fn open_signed_net(
            cache: &Cache,
            instrument_id: nautilus_model::identifiers::InstrumentId,
            account_id: nautilus_model::identifiers::AccountId,
        ) -> Decimal {
            cache
                .positions_open(
                    Some(&*KALSHI_VENUE),
                    Some(&instrument_id),
                    None,
                    Some(&account_id),
                    None,
                )
                .into_iter()
                .map(|position| position.signed_decimal_qty())
                .fold(Decimal::ZERO, |total, qty| total + qty)
        }

        fn held_fill_ids(
            events: &[ExecutionEvent],
            client_order_id: ClientOrderId,
            trade_id: TradeId,
        ) -> Vec<UUID4> {
            events
                .iter()
                .filter_map(|event| match event {
                    ExecutionEvent::Order(OrderEventAny::Filled(fill))
                        if fill.client_order_id == client_order_id && fill.trade_id == trade_id =>
                    {
                        Some(fill.event_id)
                    }
                    _ => None,
                })
                .collect()
        }

        // 10s bounds this acceptance check, matching the parent. The decision identifier is
        // the inner 10s on the single `recover` call. 25s is not used. Design:64, root 4.
        tokio::time::timeout(Duration::from_secs(10), async {
            let http_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let http_address = http_listener.local_addr().unwrap();
            let ws_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let ws_address = ws_listener.local_addr().unwrap();

            let mut fixtures: serde_json::Value =
                serde_json::from_str(include_str!("../test_data/rest_responses.json")).unwrap();
            fixtures["balance"]["balance_dollars"] = "100.0000".into();
            fixtures["balance"]["updated_ts"] = serde_json::json!(1_792_800_000);
            let definitions: serde_json::Value =
                serde_json::from_str(include_str!("../test_data/instruments.json")).unwrap();
            let mut market_json = definitions["definitions"]["live"]["market"].clone();
            let mut event_json = definitions["definitions"]["live"]["event"].clone();
            market_json["exchange_index"] = serde_json::json!(3);
            event_json["exchange_index"] = serde_json::json!(3);
            let market: crate::http::models::Market =
                serde_json::from_value(market_json.clone()).unwrap();
            let event: crate::http::models::Event =
                serde_json::from_value(event_json).unwrap();
            let instrument =
                crate::http::parse::parse_instrument(&market, &event, UnixNanos::from(1)).unwrap();
            let instrument_id = instrument.id;
            let ticker = instrument_id.symbol.to_string();
            let mut venue_order = fixtures["order"]["order"].clone();
            venue_order["client_order_id"] = "client-a".into();
            venue_order["order_id"] = "order-a".into();
            venue_order["ticker"] = ticker.clone().into();
            venue_order["outcome_side"] = "yes".into();
            venue_order["book_side"] = "bid".into();
            venue_order["status"] = "resting".into();
            venue_order["type"] = "limit".into();
            venue_order["yes_price_dollars"] = "0.600000".into();
            venue_order["no_price_dollars"] = "0.400000".into();
            venue_order["fill_count_fp"] = "1.00".into();
            venue_order["remaining_count_fp"] = "1.00".into();
            venue_order["initial_count_fp"] = "2.00".into();
            venue_order["exchange_index"] = serde_json::json!(3);
            venue_order["subaccount_number"] = serde_json::json!(0);
            venue_order["created_time"] = "2026-10-17T03:31:00Z".into();
            venue_order["last_update_time"] = "2026-10-17T03:32:00Z".into();
            let mut fill = fixtures["fills"]["fills"][0].clone();
            fill["fill_id"] = "fill-a".into();
            fill["trade_id"] = "fill-a".into();
            fill["order_id"] = "order-a".into();
            fill["ticker"] = ticker.clone().into();
            fill["market_ticker"] = ticker.into();
            fill["outcome_side"] = "yes".into();
            fill["book_side"] = "bid".into();
            fill["count_fp"] = "1.00".into();
            fill["yes_price_dollars"] = "0.600000".into();
            fill["no_price_dollars"] = "0.400000".into();
            fill["fee_cost"] = "0.0001".into();
            fill["is_taker"] = true.into();
            fill["exchange_index"] = serde_json::json!(3);
            fill["subaccount_number"] = serde_json::json!(0);
            fill["created_time"] = "2026-10-17T03:31:30Z".into();
            let mut position = fixtures["positions"]["market_positions"][0].clone();
            position["ticker"] = instrument_id.symbol.as_str().into();
            position["position_fp"] = "1.00".into();
            position["exchange_index"] = serde_json::json!(3);
            position["last_updated_ts"] = "2026-10-17T03:32:00Z".into();
            let books = Arc::new(std::sync::Mutex::new(serde_json::json!({
                "orders": {"orders": [venue_order], "cursor": ""},
                "fills": {"fills": [fill], "cursor": ""},
                "positions": {
                    "market_positions": [position],
                    "event_positions": [],
                    "cursor": ""
                }
            })));
            let limits = fixtures["limits"].clone();
            let costs = fixtures["costs"].clone();
            let balance = fixtures["balance"].clone();
            let cutoff = fixtures["cutoff"].clone();
            let empty_orders = fixtures["empty_orders"].clone();
            let empty_fills = fixtures["empty_fills"].clone();
            let market_reply = serde_json::json!({"market": market_json});
            let books_http = Arc::clone(&books);
            let http_task = tokio::spawn(async move {
                loop {
                    let (mut socket, _) = http_listener.accept().await.unwrap();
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
                    let path = target.split('?').next().unwrap();
                    let body = {
                        let books = books_http.lock().expect("books");
                        match path {
                            "/account/limits" => limits.clone(),
                            "/account/endpoint_costs" => costs.clone(),
                            "/portfolio/balance" => balance.clone(),
                            "/historical/cutoff" => cutoff.clone(),
                            "/portfolio/orders" => books["orders"].clone(),
                            "/historical/orders" => empty_orders.clone(),
                            "/portfolio/fills" => books["fills"].clone(),
                            "/historical/fills" => empty_fills.clone(),
                            "/portfolio/settlements" => {
                                serde_json::json!({"settlements": [], "cursor": ""})
                            }
                            "/portfolio/positions" | "/historical/positions" => {
                                books["positions"].clone()
                            }
                            _ if path.starts_with("/portfolio/orders/") => {
                                serde_json::json!({"order": books["orders"]["orders"][0].clone()})
                            }
                            _ if path.starts_with("/markets/") => market_reply.clone(),
                            _ => panic!("unexpected request {target}"),
                        }
                    };
                    let body = body.to_string();
                    let response = format!(
                        "HTTP/1.1 200 Response\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    socket.write_all(response.as_bytes()).await.unwrap();
                }
            });
            let ws_task = tokio::spawn(async move {
                loop {
                    let (stream, _) = ws_listener.accept().await.unwrap();
                    let mut ws_client = tokio_tungstenite::accept_async(stream).await.unwrap();
                    while ws_client.next().await.is_some() {}
                }
            });

            let mut config = KalshiExecutionClientConfig {
                api_key_id: Some("passive-read".into()),
                private_key: Some(keys::rsa_pkcs8().into()),
                base_url_http: Some(format!("http://{http_address}").into()),
                base_url_ws: Some(format!("ws://{ws_address}/ws").into()),
                ..Default::default()
            };
            config.exchange_index = 3;
            let cache = Rc::new(RefCell::new(Cache::default()));
            let core = ExecutionClientCore::new(
                "TRADER-001".into(),
                "KALSHI".into(),
                *KALSHI_VENUE,
                OmsType::Netting,
                config.account_id,
                AccountType::Cash,
                Some(Currency::USD()),
                Rc::clone(&cache),
            );
            let mut client =
                KalshiExecutionClient::new(core, config, Rc::clone(&cache).into()).unwrap();
            cache
                .borrow_mut()
                .add_instrument(instrument.clone().into())
                .unwrap();
            client
                .definitions
                .write()
                .unwrap()
                .insert(instrument_id, instrument.clone());

            let client_order_id = ClientOrderId::from("client-a");
            let strategy_id = StrategyId::from("PROOF-001");
            let trade_id = TradeId::from("fill-a");
            let qty = Quantity::from_decimal_dp(
                Decimal::from_str_exact("1.00").unwrap(),
                instrument.size_precision,
            )
            .unwrap();
            let px = Price::from_decimal_dp(
                Decimal::from_str_exact("0.600000").unwrap(),
                instrument.price_precision,
            )
            .unwrap();
            let commission = Money::from_decimal_exact(
                Decimal::from_str_exact("0.0001").unwrap(),
                Currency::USD(),
            )
            .unwrap();
            let ts_event = <jiff::Timestamp as std::str::FromStr>::from_str("2026-10-17T03:31:30Z")
                .map(|stamp| UnixNanos::from(stamp))
                .unwrap();
            let ts_cover = UnixNanos::from(ts_event.as_u64().saturating_add(1_000_000_000));

            let clock = Rc::new(RefCell::new(VirtualClock::new()));
            let engine = Rc::new(RefCell::new(ExecutionEngine::new(
                Rc::clone(&clock) as Rc<RefCell<dyn Clock>>,
                Rc::clone(&cache),
                None,
            )));

            // Reported Cash is in the cache before either fill, so handle_order_fill can
            // apply the covering position. Design:144, Design:146, Design:167, root 6.
            let zero = Money::zero(Currency::USD());
            let balance = AccountBalance::new(zero, zero, zero);
            let reported = AccountState::new(
                client.account_id(),
                AccountType::Cash,
                vec![balance],
                Vec::new(),
                true,
                UUID4::new(),
                UnixNanos::from(1),
                UnixNanos::from(2),
                Some(Currency::USD()),
            );
            cache
                .borrow_mut()
                .add_account(AccountAny::from(reported))
                .unwrap();

            // Initialized order, cached, then engine-routed lifecycle. No Order::apply
            // before add_order. Design:144, Design:146, Design:148, root 6.
            let order = OrderTestBuilder::new(OrderType::Limit)
                .trader_id(client.core.trader_id)
                .strategy_id(strategy_id)
                .instrument_id(instrument_id)
                .client_order_id(client_order_id)
                .side(OrderSide::Buy)
                .quantity(Quantity::from("2.00"))
                .price(Price::from("0.600000"))
                .time_in_force(TimeInForce::Gtc)
                .build();
            cache
                .borrow_mut()
                .add_order(order.clone(), None, Some(client.client_id()), false)
                .unwrap();
            engine.borrow_mut().process(&OrderEventAny::Submitted(
                OrderSubmitted::new(
                    order.trader_id(),
                    order.strategy_id(),
                    instrument_id,
                    client_order_id,
                    client.account_id(),
                    UUID4::new(),
                    UnixNanos::from(1),
                    UnixNanos::from(1),
                ),
            ));
            engine.borrow_mut().process(&OrderEventAny::Accepted(OrderAccepted::new(
                order.trader_id(),
                order.strategy_id(),
                instrument_id,
                client_order_id,
                VenueOrderId::from("order-a"),
                client.account_id(),
                UUID4::new(),
                UnixNanos::from(2),
                UnixNanos::from(3),
                false,
            )));
            {
                let cached = cache.borrow();
                let cached = cached.order(&client_order_id).expect("order A");
                assert_eq!(cached.status(), OrderStatus::Accepted);
                assert!(cached.trade_ids().is_empty(), "no fill on A before T");
                assert_eq!(
                    cached.venue_order_id(),
                    Some(VenueOrderId::from("order-a"))
                );
            }

            let manager_fills = Arc::new(AtomicU64::new(0));
            let fill_a_positives = Arc::new(AtomicU64::new(0));
            let snapshot_positives = Arc::new(AtomicU64::new(0));
            let manager = Rc::new(RefCell::new(OrderManager::new(
                Rc::clone(&clock) as Rc<RefCell<dyn Clock>>,
                Rc::clone(&cache),
                false,
            )));
            let counter = Arc::clone(&manager_fills);
            let manager_for_handler = Rc::clone(&manager);
            let handler = TypedHandler::from(move |event: &OrderEventAny| {
                if let OrderEventAny::Filled(fill) = event
                    && fill.trade_id == TradeId::from("fill-a")
                {
                    counter.fetch_add(1, Ordering::SeqCst);
                }
                manager_for_handler.borrow_mut().handle_event(event);
            });
            let topic = format!("events.order.{strategy_id}");
            msgbus::subscribe_order_events(topic.clone().into(), handler.clone(), None);
            let cleanup = Cleanup {
                topic,
                handler: Some(handler),
            };
            let fill_a_count = Arc::clone(&fill_a_positives);
            let snapshot_count = Arc::clone(&snapshot_positives);
            let instrument_handler = TypedHandler::from(move |event: &OrderEventAny| {
                if let OrderEventAny::Filled(fill) = event {
                    if fill.trade_id == TradeId::from("fill-a") {
                        fill_a_count.fetch_add(1, Ordering::SeqCst);
                    } else if fill.trade_id == TradeId::from("fill-snapshot") {
                        snapshot_count.fetch_add(1, Ordering::SeqCst);
                    }
                }
            });
            let instrument_topic = format!("events.order_filled.{instrument_id}");
            msgbus::subscribe_order_events(
                instrument_topic.clone().into(),
                instrument_handler.clone(),
                None,
            );
            let instrument_cleanup = Cleanup {
                topic: instrument_topic,
                handler: Some(instrument_handler),
            };
            let _manager = manager;
            // The fill watch is installed before the covering fill. An external publication
            // is not owned debt. Design:146, root 6.
            client.install_fill_watch();

            // Covering position: initialized external order, engine-routed submit, then the
            // synthetic fill. Its ts_event is strictly later than T. Design:167, root 6.
            let snapshot_id = ClientOrderId::from("client-snapshot");
            let snapshot = OrderTestBuilder::new(OrderType::Market)
                .trader_id(client.core.trader_id)
                .strategy_id(StrategyId::external())
                .instrument_id(instrument_id)
                .client_order_id(snapshot_id)
                .side(OrderSide::Buy)
                .quantity(qty)
                .tags(vec![ustr::Ustr::from(
                    nautilus_execution::reconciliation::RECONCILIATION_ORDER_TAG,
                )])
                .build();
            cache
                .borrow_mut()
                .add_order(snapshot.clone(), None, None, false)
                .unwrap();
            engine.borrow_mut().process(&OrderEventAny::Submitted(
                OrderSubmitted::new(
                    snapshot.trader_id(),
                    snapshot.strategy_id(),
                    instrument_id,
                    snapshot_id,
                    client.account_id(),
                    UUID4::new(),
                    UnixNanos::from(1),
                    UnixNanos::from(1),
                ),
            ));
            assert_eq!(
                cache.borrow().order(&snapshot_id).expect("snapshot").status(),
                OrderStatus::Submitted
            );
            let covering = OrderFilled::new(
                client.core.trader_id,
                StrategyId::external(),
                instrument_id,
                snapshot_id,
                VenueOrderId::from("order-snapshot"),
                client.account_id(),
                TradeId::from("fill-snapshot"),
                OrderSide::Buy,
                OrderType::Market,
                qty,
                px,
                Currency::USD(),
                LiquiditySide::Taker,
                UUID4::new(),
                ts_cover,
                ts_cover,
                true,
                None,
                Some(commission),
                None,
            );
            engine
                .borrow_mut()
                .process(&OrderEventAny::Filled(covering));
            let expected_net = qty.as_decimal();
            assert_eq!(
                open_signed_net(&cache.borrow(), instrument_id, client.account_id()),
                expected_net,
                "covering position is open before T"
            );
            assert_eq!(snapshot_positives.load(Ordering::SeqCst), 1);
            assert_eq!(fill_a_positives.load(Ordering::SeqCst), 0, "no instrument positive for T");
            assert_eq!(manager_fills.load(Ordering::SeqCst), 0);

            // Restore A while it is Accepted and unfilled, so hydration does not mark T
            // Accepted. Private net stays zero so the worker still plans the send.
            // Design:144, root 6.
            {
                let cached = cache
                    .borrow()
                    .order(&client_order_id)
                    .expect("order A")
                    .clone();
                let mut state = client.private.lock().unwrap();
                state.restore(cached);
                state.start = UnixNanos::from(1);
                state.positions.insert(instrument_id, Decimal::ZERO);
            }

            let report = FillReport::new(
                client.account_id(),
                instrument_id,
                VenueOrderId::from("order-a"),
                trade_id,
                OrderSide::Buy,
                qty,
                px,
                commission,
                LiquiditySide::Taker,
                Some(client_order_id),
                None,
                ts_event,
                ts_event,
                None,
            );
            assert!(
                fill_precedes_snapshot_reconciled_position(&cache.borrow(), &report),
                "T precedes the synthetic correction"
            );

            let (held_tx, mut held_rx) = tokio::sync::mpsc::unbounded_channel();
            client.emitter.set_sender(held_tx);

            let (ws_client, mut receiver) =
                KalshiWebSocketClient::new_execution(client.transport.clone(), client.scoped_intake()).unwrap();
            ws_client.connect().await.unwrap();
            // Every event discarded before the pass is this connect's initial Ready.
            // The handler publishes the generation it captured with fetch_add; the wrapper
            // epoch is that value plus one. No error text is matched. Design:64, Design:97, root 4.
            let epoch_at_connect = ws_client.connection_epoch().expect("active transport");
            let mut ready_seen = 0u32;
            while let Ok(event) = receiver.try_recv() {
                match event {
                    crate::websocket::client::ExecutionEvent::Ready { generation } => {
                        assert_eq!(
                            generation.saturating_add(1),
                            epoch_at_connect.0,
                            "discarded event is not this connect's initial Ready"
                        );
                        ready_seen += 1;
                    }
                    other => panic!("discarded invocation was not the initial Ready: {other:?}"),
                }
            }
            assert_eq!(ready_seen, 1, "connect published one initial Ready");
            assert!(
                receiver.try_recv().is_err(),
                "the Ready queue is empty before recover"
            );
            client.ready.store(false, Ordering::Release);
            client.private.lock().unwrap().invalidate();

            let (_commands, mut requests) = tokio::sync::mpsc::unbounded_channel();
            let refresh_again = AtomicBool::new(false);
            let worker = PrivateStream {
                config: client.config.clone(),
                http: client.http.clone(),
                emitter: client.emitter.clone(),
                data_sender: None,
                state: Arc::clone(&client.private),
                definitions: Arc::clone(&client.definitions),
                instrument_ids: Arc::clone(&client.instrument_ids),
                instruments: HashSet::from([instrument_id]),
                ready: Arc::clone(&client.ready),
                ws_client: ws_client.clone(),
                };
            // 10s identifies this one recovery decision. The parent used the same bound.
            // Design:64, root 4. The returned outcome is the decision. No return counter.
            // Design:100, Design:148, R2:120, R2:128, Split:63, Split:81.
            let outcome = tokio::time::timeout(
                Duration::from_secs(10),
                worker.recover(&mut receiver, &mut requests, &refresh_again),
            )
            .await
            .expect("recovery decision within 10s")
            .expect("populated pass");
            // Drain the copy and leave it undelivered. Apply the owner receipt only after
            // recover has released the send locks, and before the first getter read.
            // Reservation and try_send stay under one lock (Design:42). Unlocking after
            // The checked offer is suppressed (R2:29-31, Split:79). The receipt-before-delivery
            // schedule is piece 9 (Design:159, Design:167, R2:152, R5:42, Split:233).
            // Design:56, Design:97, R2:95, R5:30, Split:39.
            let mut stash = Vec::new();
            while let Ok(event) = held_rx.try_recv() {
                stash.push(event);
            }
            let held_ids = held_fill_ids(&stash, client_order_id, trade_id);
            assert_eq!(held_ids.len(), 1, "one held OrderFilled for A");
            let held_event_id = held_ids[0];
            assert_eq!(
                open_signed_net(&cache.borrow(), instrument_id, client.account_id()),
                expected_net,
                "covering position is open before T"
            );
            assert!(
                fill_precedes_snapshot_reconciled_position(&cache.borrow(), &report),
                "T precedes the synthetic correction"
            );
            engine.borrow_mut().reconcile_fill_report(&report);
            assert_eq!(
                open_signed_net(&cache.borrow(), instrument_id, client.account_id()),
                expected_net,
                "T does not change the covered net"
            );

            let outcome_text = match &outcome {
                super::context::RecoveryOutcome::Complete => "Complete".to_string(),
                super::context::RecoveryOutcome::Incomplete(error) => {
                    format!("Incomplete: {error:#}")
                }
            };
            let complete = matches!(outcome, super::context::RecoveryOutcome::Complete);
            {
                let state = client.private.lock().unwrap();
                let registry = state.registry.lock().unwrap();
                let row_state = registry.state(client_order_id, trade_id);
                let attempt = registry.attempt_id(client_order_id, trade_id);
                assert!(
                    outcome_text.starts_with("Incomplete")
                        && !complete
                        && row_state == Some(super::fill_registry::ApplicationState::Pending)
                        && attempt == Some(held_event_id),
                    "worker Incomplete with Pending fill-a: {outcome_text} {row_state:?} {attempt:?} held {held_event_id}"
                );
                assert!(
                    registry.obligation_floor().is_some(),
                    "recovery floor is present"
                );
            }
            // The grant is the ready flag the pass left, not a literal. Design:100, Design:148, root 6.
            assert!(
                !client.ready.load(Ordering::Acquire),
                "Incomplete pass leaves the grant closed"
            );

            #[derive(Debug)]
            struct Reading {
                outcome: String,
                complete: bool,
                state: String,
                attempt: String,
                proof: String,
                lookback: u64,
                debt: bool,
                floor: Option<u64>,
                window: u64,
                ready: bool,
                retained_filled: Option<Quantity>,
                manager: u64,
                fill_a_topic: u64,
                snapshot_topic: u64,
            }
            let reading = || {
                let state = client.private.lock().unwrap();
                let registry = state.registry.lock().unwrap();
                let row_state = registry
                    .state(client_order_id, trade_id)
                    .expect("pending row");
                Reading {
                    outcome: outcome_text.clone(),
                    complete,
                    state: format!("{row_state:?}"),
                    attempt: registry
                        .attempt_id(client_order_id, trade_id)
                        .map(|id| id.to_string())
                        .unwrap_or_default(),
                    proof: registry
                        .proof_of(client_order_id, trade_id)
                        .map(|source| format!("{source:?}"))
                        .unwrap_or_default(),
                    lookback: registry
                        .lookback_of(client_order_id, trade_id)
                        .map(|ts| ts.as_u64())
                        .unwrap_or(0),
                    debt: registry.recovery_debt() != (false, false),
                    floor: registry.obligation_floor().map(|ts| ts.as_u64()),
                    window: state.start.as_u64(),
                    ready: client.ready.load(Ordering::Acquire),
                    retained_filled: state.orders.get(&client_order_id).map(|order| order.order.filled_qty()),
                    manager: manager_fills.load(Ordering::SeqCst),
                    fill_a_topic: fill_a_positives.load(Ordering::SeqCst),
                    snapshot_topic: snapshot_positives.load(Ordering::SeqCst),
                }
            };

            let before = reading();
            assert!(
                before.outcome.starts_with("Incomplete"),
                "RecoveryOutcome {}",
                before.outcome
            );
            assert!(!before.complete, "worker still gated");
            assert!(!before.ready, "observed grant stays closed");
            assert_eq!(before.state, "Pending");
            // Exact UUID of the held adapter event. Design:42, root 1.
            assert_eq!(before.attempt, held_event_id.to_string());
            assert!(before.proof.is_empty(), "{before:?}");
            assert!(before.debt);
            // Nonempty floor while debt is open. Design:68, Design:148, roots 3 and 6.
            assert!(before.floor.is_some(), "{before:?}");
            assert_eq!(before.manager, 1, "raw OrderManager count");
            assert_eq!(before.fill_a_topic, 0, "zero instrument positives for T");
            assert_eq!(before.snapshot_topic, 1);
            assert!(
                cache.borrow().order(&client_order_id).is_some_and(|order| {
                    order
                        .trade_ids()
                        .iter()
                        .any(|trade| **trade == TradeId::from("fill-a"))
                }),
                "engine receipt is on the bound order"
            );

            // Stopped. The getter returns on the connectivity read and must not hydrate.
            assert!(!client.is_connected());
            let stopped = reading();
            assert_eq!(stopped.outcome, before.outcome);
            assert_eq!(stopped.complete, before.complete);
            assert_eq!(stopped.state, before.state);
            assert_eq!(stopped.attempt, before.attempt);
            assert_eq!(stopped.proof, before.proof);
            assert_eq!(stopped.lookback, before.lookback);
            assert_eq!(stopped.debt, before.debt);
            assert!(stopped.floor.is_some(), "{stopped:?}");
            assert_eq!(stopped.floor, before.floor);
            assert_eq!(stopped.window, before.window);
            assert_eq!(stopped.ready, before.ready);
            assert_eq!(stopped.retained_filled, before.retained_filled);
            assert_eq!(stopped.manager, before.manager);
            assert_eq!(stopped.fill_a_topic, before.fill_a_topic);
            assert_eq!(stopped.snapshot_topic, before.snapshot_topic);
            assert_eq!(
                open_signed_net(&cache.borrow(), instrument_id, client.account_id()),
                expected_net
            );

            let epoch = ws_client.connection_epoch().unwrap();
            client.ws_client = Some(ws_client.clone());
            client.ready.store(true, Ordering::Release);
            client.core.set_connected();
            let session = {
                let mut state = client.private.lock().unwrap();
                state.epoch = Some(epoch);
                state.session.clone()
            };
            let info = Params::new(
                [("kalshi_session".into(), serde_json::Value::String(session))].into(),
            );
            let marked = AccountState::new(
                client.account_id(),
                AccountType::Cash,
                vec![AccountBalance::new(zero, zero, zero)],
                Vec::new(),
                true,
                UUID4::new(),
                UnixNanos::from(1),
                UnixNanos::from(2),
                Some(Currency::USD()),
            )
            .with_info(Some(info));
            // Replacing the account does not touch positions. Design:146, root 6.
            cache
                .borrow_mut()
                .add_account(AccountAny::from(marked))
                .unwrap();

            let armed = reading();
            // Pre-poll ready. Design:148, root 6.
            assert!(armed.ready);
            assert!(armed.floor.is_some(), "{armed:?}");
            assert!(client.is_connected());
            let connected = reading();
            assert_eq!(connected.outcome, armed.outcome);
            assert!(!connected.complete);
            assert_eq!(connected.state, "Pending");
            assert_eq!(connected.attempt, armed.attempt);
            assert_eq!(connected.attempt, held_event_id.to_string());
            assert!(connected.proof.is_empty(), "{connected:?}");
            assert_eq!(connected.lookback, armed.lookback);
            assert_eq!(connected.debt, armed.debt);
            assert!(connected.floor.is_some(), "{connected:?}");
            assert_eq!(connected.floor, armed.floor);
            assert_eq!(connected.window, armed.window);
            assert_eq!(connected.ready, armed.ready);
            assert_eq!(connected.retained_filled, armed.retained_filled);
            assert_eq!(connected.manager, armed.manager);
            assert_eq!(connected.fill_a_topic, 0);
            assert_eq!(connected.snapshot_topic, armed.snapshot_topic);
            assert_eq!(
                open_signed_net(&cache.borrow(), instrument_id, client.account_id()),
                expected_net
            );

            // Reconnect hydration alone. The getter did not promote.
            // Design:45, Design:57, Design:100, Design:148, root 6.
            client.restore_cache().unwrap();
            let promoted = reading();
            assert_eq!(promoted.state, "Accepted");
            assert!(promoted.proof.contains("CacheReceipt"), "{promoted:?}");
            assert!(promoted.attempt.is_empty(), "{promoted:?}");
            assert!(!promoted.debt, "{promoted:?}");
            assert_eq!(promoted.manager, connected.manager);
            assert_eq!(promoted.fill_a_topic, 0, "restore publishes no instrument positive for T");
            assert!(
                promoted.outcome.starts_with("Incomplete") && !promoted.complete,
                "promotion is restore, not a new worker Complete: {promoted:?}"
            );
            assert_eq!(
                open_signed_net(&cache.borrow(), instrument_id, client.account_id()),
                expected_net
            );

            client.release_fill_watch();
            drop(cleanup);
            drop(instrument_cleanup);
            ws_client.stop().await.unwrap();
            http_task.abort();
            ws_task.abort();
        })
        .await
        .unwrap();
    }

    /// A matching `OrderFilled` rejection whose `CacheView::try_borrow` fails records
    /// verification-due and leaves the attempt `Pending`. It is not a missing order.
    ///
    /// This run awaits one `PrivateStream::recover`. That return is `Incomplete`, and the
    /// held emission's `event_id` is the Pending attempt. With recovery idle, the test
    /// publishes that exact event on the decline topic while the owner `Cache` is mutably
    /// borrowed. The publish is a test-delivered rejection notification, not an engine
    /// decline. Both owner readings label the original return as the last worker decision.
    /// `observe_settlement` then accepts the exact retained fill. The check ends there.
    /// A later worker grant is piece 9. The readable-negative retry is piece 6.
    /// Design:46, Design:144-148, R2:118-120, Split:103, #327(c).
    #[cfg(not(all(feature = "simulation", madsim)))]
    #[tokio::test(flavor = "current_thread")]
    async fn unavailable_cache_borrow_sets_verification_due_and_stays_pending() {
        use std::sync::atomic::AtomicU64;

        use nautilus_common::{
            clock::{Clock, VirtualClock},
            msgbus::{self, TypedHandler, switchboard},
        };
        use nautilus_execution::{
            engine::ExecutionEngine, order_manager::manager::OrderManager,
            reconciliation::fill_precedes_snapshot_reconciled_position,
        };
        use nautilus_model::{
            enums::{LiquiditySide, OrderSide, OrderStatus},
            events::{OrderAccepted, OrderFilled, OrderSubmitted},
            identifiers::{ClientOrderId, StrategyId, TradeId, VenueOrderId},
            types::{Currency, Money},
        };
        use rust_decimal::Decimal;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        struct Cleanup {
            topic: String,
            handler: Option<TypedHandler<OrderEventAny>>,
        }
        impl Drop for Cleanup {
            fn drop(&mut self) {
                if let Some(handler) = self.handler.take() {
                    msgbus::unsubscribe_order_events(self.topic.as_str().into(), &handler);
                }
            }
        }

        fn open_signed_net(
            cache: &Cache,
            instrument_id: nautilus_model::identifiers::InstrumentId,
            account_id: nautilus_model::identifiers::AccountId,
        ) -> Decimal {
            cache
                .positions_open(
                    Some(&*KALSHI_VENUE),
                    Some(&instrument_id),
                    None,
                    Some(&account_id),
                    None,
                )
                .into_iter()
                .map(|position| position.signed_decimal_qty())
                .fold(Decimal::ZERO, |total, qty| total + qty)
        }

        fn held_fill_ids(
            events: &[ExecutionEvent],
            client_order_id: ClientOrderId,
            trade_id: TradeId,
        ) -> Vec<UUID4> {
            events
                .iter()
                .filter_map(|event| match event {
                    ExecutionEvent::Order(OrderEventAny::Filled(fill))
                        if fill.client_order_id == client_order_id && fill.trade_id == trade_id =>
                    {
                        Some(fill.event_id)
                    }
                    _ => None,
                })
                .collect()
        }

        // 10s bounds this acceptance check, matching the parent. The decision identifier is
        // the inner 10s on the single `recover` call. 25s is not used. Design:64, root 4.
        tokio::time::timeout(Duration::from_secs(10), async {
            let http_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let http_address = http_listener.local_addr().unwrap();
            let ws_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let ws_address = ws_listener.local_addr().unwrap();

            let mut fixtures: serde_json::Value =
                serde_json::from_str(include_str!("../test_data/rest_responses.json")).unwrap();
            fixtures["balance"]["balance_dollars"] = "100.0000".into();
            fixtures["balance"]["updated_ts"] = serde_json::json!(1_792_800_000);
            let definitions: serde_json::Value =
                serde_json::from_str(include_str!("../test_data/instruments.json")).unwrap();
            let mut market_json = definitions["definitions"]["live"]["market"].clone();
            let mut event_json = definitions["definitions"]["live"]["event"].clone();
            market_json["exchange_index"] = serde_json::json!(3);
            event_json["exchange_index"] = serde_json::json!(3);
            let market: crate::http::models::Market =
                serde_json::from_value(market_json.clone()).unwrap();
            let event: crate::http::models::Event =
                serde_json::from_value(event_json).unwrap();
            let instrument =
                crate::http::parse::parse_instrument(&market, &event, UnixNanos::from(1)).unwrap();
            let instrument_id = instrument.id;
            let ticker = instrument_id.symbol.to_string();
            let mut venue_order = fixtures["order"]["order"].clone();
            venue_order["client_order_id"] = "client-a".into();
            venue_order["order_id"] = "order-a".into();
            venue_order["ticker"] = ticker.clone().into();
            venue_order["outcome_side"] = "yes".into();
            venue_order["book_side"] = "bid".into();
            venue_order["status"] = "resting".into();
            venue_order["type"] = "limit".into();
            venue_order["yes_price_dollars"] = "0.600000".into();
            venue_order["no_price_dollars"] = "0.400000".into();
            venue_order["fill_count_fp"] = "1.00".into();
            venue_order["remaining_count_fp"] = "1.00".into();
            venue_order["initial_count_fp"] = "2.00".into();
            venue_order["exchange_index"] = serde_json::json!(3);
            venue_order["subaccount_number"] = serde_json::json!(0);
            venue_order["created_time"] = "2026-10-17T03:31:00Z".into();
            venue_order["last_update_time"] = "2026-10-17T03:32:00Z".into();
            let mut fill = fixtures["fills"]["fills"][0].clone();
            fill["fill_id"] = "fill-a".into();
            fill["trade_id"] = "fill-a".into();
            fill["order_id"] = "order-a".into();
            fill["ticker"] = ticker.clone().into();
            fill["market_ticker"] = ticker.into();
            fill["outcome_side"] = "yes".into();
            fill["book_side"] = "bid".into();
            fill["count_fp"] = "1.00".into();
            fill["yes_price_dollars"] = "0.600000".into();
            fill["no_price_dollars"] = "0.400000".into();
            fill["fee_cost"] = "0.0001".into();
            fill["is_taker"] = true.into();
            fill["exchange_index"] = serde_json::json!(3);
            fill["subaccount_number"] = serde_json::json!(0);
            fill["created_time"] = "2026-10-17T03:31:30Z".into();
            let mut position = fixtures["positions"]["market_positions"][0].clone();
            position["ticker"] = instrument_id.symbol.as_str().into();
            position["position_fp"] = "1.00".into();
            position["exchange_index"] = serde_json::json!(3);
            position["last_updated_ts"] = "2026-10-17T03:32:00Z".into();
            let books = Arc::new(std::sync::Mutex::new(serde_json::json!({
                "orders": {"orders": [venue_order], "cursor": ""},
                "fills": {"fills": [fill], "cursor": ""},
                "positions": {
                    "market_positions": [position],
                    "event_positions": [],
                    "cursor": ""
                }
            })));
            let limits = fixtures["limits"].clone();
            let costs = fixtures["costs"].clone();
            let balance = fixtures["balance"].clone();
            let cutoff = fixtures["cutoff"].clone();
            let empty_orders = fixtures["empty_orders"].clone();
            let empty_fills = fixtures["empty_fills"].clone();
            let market_reply = serde_json::json!({"market": market_json});
            let books_http = Arc::clone(&books);
            let http_task = tokio::spawn(async move {
                loop {
                    let (mut socket, _) = http_listener.accept().await.unwrap();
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
                    let path = target.split('?').next().unwrap();
                    let body = {
                        let books = books_http.lock().expect("books");
                        match path {
                            "/account/limits" => limits.clone(),
                            "/account/endpoint_costs" => costs.clone(),
                            "/portfolio/balance" => balance.clone(),
                            "/historical/cutoff" => cutoff.clone(),
                            "/portfolio/orders" => books["orders"].clone(),
                            "/historical/orders" => empty_orders.clone(),
                            "/portfolio/fills" => books["fills"].clone(),
                            "/historical/fills" => empty_fills.clone(),
                            "/portfolio/settlements" => {
                                serde_json::json!({"settlements": [], "cursor": ""})
                            }
                            "/portfolio/positions" | "/historical/positions" => {
                                books["positions"].clone()
                            }
                            _ if path.starts_with("/portfolio/orders/") => {
                                serde_json::json!({"order": books["orders"]["orders"][0].clone()})
                            }
                            _ if path.starts_with("/markets/") => market_reply.clone(),
                            _ => panic!("unexpected request {target}"),
                        }
                    };
                    let body = body.to_string();
                    let response = format!(
                        "HTTP/1.1 200 Response\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    socket.write_all(response.as_bytes()).await.unwrap();
                }
            });
            let ws_task = tokio::spawn(async move {
                loop {
                    let (stream, _) = ws_listener.accept().await.unwrap();
                    let mut ws_client = tokio_tungstenite::accept_async(stream).await.unwrap();
                    while ws_client.next().await.is_some() {}
                }
            });

            let mut config = KalshiExecutionClientConfig {
                api_key_id: Some("passive-read".into()),
                private_key: Some(keys::rsa_pkcs8().into()),
                base_url_http: Some(format!("http://{http_address}").into()),
                base_url_ws: Some(format!("ws://{ws_address}/ws").into()),
                ..Default::default()
            };
            config.exchange_index = 3;
            let cache = Rc::new(RefCell::new(Cache::default()));
            let core = ExecutionClientCore::new(
                "TRADER-001".into(),
                "KALSHI".into(),
                *KALSHI_VENUE,
                OmsType::Netting,
                config.account_id,
                AccountType::Cash,
                Some(Currency::USD()),
                Rc::clone(&cache),
            );
            let mut client =
                KalshiExecutionClient::new(core, config, Rc::clone(&cache).into()).unwrap();
            cache
                .borrow_mut()
                .add_instrument(instrument.clone().into())
                .unwrap();
            client
                .definitions
                .write()
                .unwrap()
                .insert(instrument_id, instrument.clone());

            let client_order_id = ClientOrderId::from("client-a");
            let strategy_id = StrategyId::from("PROOF-001");
            let trade_id = TradeId::from("fill-a");
            let qty = Quantity::from_decimal_dp(
                Decimal::from_str_exact("1.00").unwrap(),
                instrument.size_precision,
            )
            .unwrap();
            let px = Price::from_decimal_dp(
                Decimal::from_str_exact("0.600000").unwrap(),
                instrument.price_precision,
            )
            .unwrap();
            let commission = Money::from_decimal_exact(
                Decimal::from_str_exact("0.0001").unwrap(),
                Currency::USD(),
            )
            .unwrap();
            let ts_event = <jiff::Timestamp as std::str::FromStr>::from_str("2026-10-17T03:31:30Z")
                .map(|stamp| UnixNanos::from(stamp))
                .unwrap();
            let ts_cover = UnixNanos::from(ts_event.as_u64().saturating_add(1_000_000_000));

            let clock = Rc::new(RefCell::new(VirtualClock::new()));
            let engine = Rc::new(RefCell::new(ExecutionEngine::new(
                Rc::clone(&clock) as Rc<RefCell<dyn Clock>>,
                Rc::clone(&cache),
                None,
            )));

            // Reported Cash is in the cache before either fill, so handle_order_fill can
            // apply the covering position. Design:144, Design:146, Design:167, root 6.
            let zero = Money::zero(Currency::USD());
            let balance = AccountBalance::new(zero, zero, zero);
            let reported = AccountState::new(
                client.account_id(),
                AccountType::Cash,
                vec![balance],
                Vec::new(),
                true,
                UUID4::new(),
                UnixNanos::from(1),
                UnixNanos::from(2),
                Some(Currency::USD()),
            );
            cache
                .borrow_mut()
                .add_account(AccountAny::from(reported))
                .unwrap();

            // Initialized order, cached, then engine-routed lifecycle. No Order::apply
            // before add_order. Design:144, Design:146, Design:148, root 6.
            let order = OrderTestBuilder::new(OrderType::Limit)
                .trader_id(client.core.trader_id)
                .strategy_id(strategy_id)
                .instrument_id(instrument_id)
                .client_order_id(client_order_id)
                .side(OrderSide::Buy)
                .quantity(Quantity::from("2.00"))
                .price(Price::from("0.600000"))
                .time_in_force(TimeInForce::Gtc)
                .build();
            cache
                .borrow_mut()
                .add_order(order.clone(), None, Some(client.client_id()), false)
                .unwrap();
            engine.borrow_mut().process(&OrderEventAny::Submitted(
                OrderSubmitted::new(
                    order.trader_id(),
                    order.strategy_id(),
                    instrument_id,
                    client_order_id,
                    client.account_id(),
                    UUID4::new(),
                    UnixNanos::from(1),
                    UnixNanos::from(1),
                ),
            ));
            engine.borrow_mut().process(&OrderEventAny::Accepted(OrderAccepted::new(
                order.trader_id(),
                order.strategy_id(),
                instrument_id,
                client_order_id,
                VenueOrderId::from("order-a"),
                client.account_id(),
                UUID4::new(),
                UnixNanos::from(2),
                UnixNanos::from(3),
                false,
            )));
            {
                let cached = cache.borrow();
                let cached = cached.order(&client_order_id).expect("order A");
                assert_eq!(cached.status(), OrderStatus::Accepted);
                assert!(cached.trade_ids().is_empty(), "no fill on A before T");
                assert_eq!(
                    cached.venue_order_id(),
                    Some(VenueOrderId::from("order-a"))
                );
            }

            let manager_fills = Arc::new(AtomicU64::new(0));
            let fill_a_positives = Arc::new(AtomicU64::new(0));
            let snapshot_positives = Arc::new(AtomicU64::new(0));
            let manager = Rc::new(RefCell::new(OrderManager::new(
                Rc::clone(&clock) as Rc<RefCell<dyn Clock>>,
                Rc::clone(&cache),
                false,
            )));
            let counter = Arc::clone(&manager_fills);
            let manager_for_handler = Rc::clone(&manager);
            let handler = TypedHandler::from(move |event: &OrderEventAny| {
                if let OrderEventAny::Filled(fill) = event
                    && fill.trade_id == TradeId::from("fill-a")
                {
                    counter.fetch_add(1, Ordering::SeqCst);
                }
                manager_for_handler.borrow_mut().handle_event(event);
            });
            let topic = format!("events.order.{strategy_id}");
            msgbus::subscribe_order_events(topic.clone().into(), handler.clone(), None);
            let cleanup = Cleanup {
                topic,
                handler: Some(handler),
            };
            let fill_a_count = Arc::clone(&fill_a_positives);
            let snapshot_count = Arc::clone(&snapshot_positives);
            let instrument_handler = TypedHandler::from(move |event: &OrderEventAny| {
                if let OrderEventAny::Filled(fill) = event {
                    if fill.trade_id == TradeId::from("fill-a") {
                        fill_a_count.fetch_add(1, Ordering::SeqCst);
                    } else if fill.trade_id == TradeId::from("fill-snapshot") {
                        snapshot_count.fetch_add(1, Ordering::SeqCst);
                    }
                }
            });
            let instrument_topic = format!("events.order_filled.{instrument_id}");
            msgbus::subscribe_order_events(
                instrument_topic.clone().into(),
                instrument_handler.clone(),
                None,
            );
            let instrument_cleanup = Cleanup {
                topic: instrument_topic,
                handler: Some(instrument_handler),
            };
            let _manager = manager;
            // The fill watch is installed before the covering fill. An external publication
            // is not owned debt. Design:146, root 6.
            client.install_fill_watch();

            // Covering position: initialized external order, engine-routed submit, then the
            // synthetic fill. Its ts_event is strictly later than T. Design:167, root 6.
            let snapshot_id = ClientOrderId::from("client-snapshot");
            let snapshot = OrderTestBuilder::new(OrderType::Market)
                .trader_id(client.core.trader_id)
                .strategy_id(StrategyId::external())
                .instrument_id(instrument_id)
                .client_order_id(snapshot_id)
                .side(OrderSide::Buy)
                .quantity(qty)
                .tags(vec![ustr::Ustr::from(
                    nautilus_execution::reconciliation::RECONCILIATION_ORDER_TAG,
                )])
                .build();
            cache
                .borrow_mut()
                .add_order(snapshot.clone(), None, None, false)
                .unwrap();
            engine.borrow_mut().process(&OrderEventAny::Submitted(
                OrderSubmitted::new(
                    snapshot.trader_id(),
                    snapshot.strategy_id(),
                    instrument_id,
                    snapshot_id,
                    client.account_id(),
                    UUID4::new(),
                    UnixNanos::from(1),
                    UnixNanos::from(1),
                ),
            ));
            assert_eq!(
                cache.borrow().order(&snapshot_id).expect("snapshot").status(),
                OrderStatus::Submitted
            );
            let covering = OrderFilled::new(
                client.core.trader_id,
                StrategyId::external(),
                instrument_id,
                snapshot_id,
                VenueOrderId::from("order-snapshot"),
                client.account_id(),
                TradeId::from("fill-snapshot"),
                OrderSide::Buy,
                OrderType::Market,
                qty,
                px,
                Currency::USD(),
                LiquiditySide::Taker,
                UUID4::new(),
                ts_cover,
                ts_cover,
                true,
                None,
                Some(commission),
                None,
            );
            engine
                .borrow_mut()
                .process(&OrderEventAny::Filled(covering));
            let expected_net = qty.as_decimal();
            assert_eq!(
                open_signed_net(&cache.borrow(), instrument_id, client.account_id()),
                expected_net,
                "covering position is open before T"
            );
            assert_eq!(snapshot_positives.load(Ordering::SeqCst), 1);
            assert_eq!(fill_a_positives.load(Ordering::SeqCst), 0, "no instrument positive for T");
            assert_eq!(manager_fills.load(Ordering::SeqCst), 0);

            // Restore A while it is Accepted and unfilled, so hydration does not mark T
            // Accepted. Private net stays zero so the worker still plans the send.
            // Design:144, root 6.
            {
                let cached = cache
                    .borrow()
                    .order(&client_order_id)
                    .expect("order A")
                    .clone();
                let mut state = client.private.lock().unwrap();
                state.restore(cached);
                state.start = UnixNanos::from(1);
                state.positions.insert(instrument_id, Decimal::ZERO);
            }

            let report = FillReport::new(
                client.account_id(),
                instrument_id,
                VenueOrderId::from("order-a"),
                trade_id,
                OrderSide::Buy,
                qty,
                px,
                commission,
                LiquiditySide::Taker,
                Some(client_order_id),
                None,
                ts_event,
                ts_event,
                None,
            );
            assert!(
                fill_precedes_snapshot_reconciled_position(&cache.borrow(), &report),
                "T precedes the synthetic correction"
            );

            let (held_tx, mut held_rx) = tokio::sync::mpsc::unbounded_channel();
            client.emitter.set_sender(held_tx);

            let (ws_client, mut receiver) =
                KalshiWebSocketClient::new_execution(client.transport.clone(), client.scoped_intake()).unwrap();
            ws_client.connect().await.unwrap();
            // Every event discarded before the pass is this connect's initial Ready.
            // The handler publishes the generation it captured with fetch_add; the wrapper
            // epoch is that value plus one. No error text is matched. Design:64, Design:97, root 4.
            let epoch_at_connect = ws_client.connection_epoch().expect("active transport");
            let mut ready_seen = 0u32;
            while let Ok(event) = receiver.try_recv() {
                match event {
                    crate::websocket::client::ExecutionEvent::Ready { generation } => {
                        assert_eq!(
                            generation.saturating_add(1),
                            epoch_at_connect.0,
                            "discarded event is not this connect's initial Ready"
                        );
                        ready_seen += 1;
                    }
                    other => panic!("discarded invocation was not the initial Ready: {other:?}"),
                }
            }
            assert_eq!(ready_seen, 1, "connect published one initial Ready");
            assert!(
                receiver.try_recv().is_err(),
                "the Ready queue is empty before recover"
            );
            client.ready.store(false, Ordering::Release);
            client.private.lock().unwrap().invalidate();

            let (_commands, mut requests) = tokio::sync::mpsc::unbounded_channel();
            let refresh_again = AtomicBool::new(false);
            let worker = PrivateStream {
                config: client.config.clone(),
                http: client.http.clone(),
                emitter: client.emitter.clone(),
                data_sender: None,
                state: Arc::clone(&client.private),
                definitions: Arc::clone(&client.definitions),
                instrument_ids: Arc::clone(&client.instrument_ids),
                instruments: HashSet::from([instrument_id]),
                ready: Arc::clone(&client.ready),
                ws_client: ws_client.clone(),
                };
            // 10s identifies this one recovery decision. The parent used the same bound.
            // Design:64, root 4. The returned outcome is the decision. No return counter.
            // Design:100, Design:148, R2:120, R2:128, Split:63, Split:81.
            let outcome = tokio::time::timeout(
                Duration::from_secs(10),
                worker.recover(&mut receiver, &mut requests, &refresh_again),
            )
            .await
            .expect("recovery decision within 10s")
            .expect("populated pass");
            // Drain the copy and leave it undelivered. Apply the owner receipt only after
            // recover has released the send locks, and before the first getter read.
            // Reservation and try_send stay under one lock (Design:42). Unlocking after
            // The checked offer is suppressed (R2:29-31, Split:79). The receipt-before-delivery
            // schedule is piece 9 (Design:159, Design:167, R2:152, R5:42, Split:233).
            // Design:56, Design:97, R2:95, R5:30, Split:39.
            let mut stash = Vec::new();
            while let Ok(event) = held_rx.try_recv() {
                stash.push(event);
            }
            let held_ids = held_fill_ids(&stash, client_order_id, trade_id);
            assert_eq!(held_ids.len(), 1, "one held OrderFilled for A");
            let held_event_id = held_ids[0];
            assert_eq!(
                open_signed_net(&cache.borrow(), instrument_id, client.account_id()),
                expected_net,
                "covering position is open before T"
            );
            assert!(
                fill_precedes_snapshot_reconciled_position(&cache.borrow(), &report),
                "T precedes the synthetic correction"
            );
            engine.borrow_mut().reconcile_fill_report(&report);
            assert_eq!(
                open_signed_net(&cache.borrow(), instrument_id, client.account_id()),
                expected_net,
                "T does not change the covered net"
            );

            let outcome_text = match &outcome {
                super::context::RecoveryOutcome::Complete => "Complete".to_string(),
                super::context::RecoveryOutcome::Incomplete(error) => {
                    format!("Incomplete: {error:#}")
                }
            };
            let complete = matches!(outcome, super::context::RecoveryOutcome::Complete);
            {
                let state = client.private.lock().unwrap();
                let registry = state.registry.lock().unwrap();
                let row_state = registry.state(client_order_id, trade_id);
                let attempt = registry.attempt_id(client_order_id, trade_id);
                assert!(
                    outcome_text.starts_with("Incomplete")
                        && !complete
                        && row_state == Some(super::fill_registry::ApplicationState::Pending)
                        && attempt == Some(held_event_id),
                    "worker Incomplete with Pending fill-a: {outcome_text} {row_state:?} {attempt:?} held {held_event_id}"
                );
                assert!(
                    registry.obligation_floor().is_some(),
                    "recovery floor is present"
                );
            }
            // The grant is the ready flag the pass left, not a literal. Design:100, Design:148, root 6.
            assert!(
                !client.ready.load(Ordering::Acquire),
                "Incomplete pass leaves the grant closed"
            );

            #[derive(Debug)]
            struct Reading {
                outcome: String,
                complete: bool,
                state: String,
                attempt: String,
                proof: String,
                debt: bool,
                floor: Option<u64>,
                ready: bool,
                manager: u64,
                fill_a_topic: u64,
                snapshot_topic: u64,
            }
            let reading = || {
                let state = client.private.lock().unwrap();
                let registry = state.registry.lock().unwrap();
                let row_state = registry
                    .state(client_order_id, trade_id)
                    .expect("pending row");
                Reading {
                    outcome: outcome_text.clone(),
                    complete,
                    state: format!("{row_state:?}"),
                    attempt: registry
                        .attempt_id(client_order_id, trade_id)
                        .map(|id| id.to_string())
                        .unwrap_or_default(),
                    proof: registry
                        .proof_of(client_order_id, trade_id)
                        .map(|source| format!("{source:?}"))
                        .unwrap_or_default(),
                    debt: registry.recovery_debt() != (false, false),
                    floor: registry.obligation_floor().map(|ts| ts.as_u64()),
                    ready: client.ready.load(Ordering::Acquire),
                    manager: manager_fills.load(Ordering::SeqCst),
                    fill_a_topic: fill_a_positives.load(Ordering::SeqCst),
                    snapshot_topic: snapshot_positives.load(Ordering::SeqCst),
                }
            };

            let before = reading();
            assert!(
                before.outcome.starts_with("Incomplete"),
                "RecoveryOutcome {}",
                before.outcome
            );
            assert!(!before.complete, "worker still gated");
            assert!(!before.ready, "observed grant stays closed");
            assert_eq!(before.state, "Pending");
            // Exact UUID of the held adapter event. Design:42, root 1.
            assert_eq!(before.attempt, held_event_id.to_string());
            assert!(before.proof.is_empty(), "{before:?}");
            assert!(before.debt);
            // Nonempty floor while debt is open. Design:68, Design:148, roots 3 and 6.
            assert!(before.floor.is_some(), "{before:?}");
            assert_eq!(before.manager, 1, "raw OrderManager count");
            assert_eq!(before.fill_a_topic, 0, "zero instrument positives for T");
            assert_eq!(before.snapshot_topic, 1);
            assert!(
                cache.borrow().order(&client_order_id).is_some_and(|order| {
                    order
                        .trade_ids()
                        .iter()
                        .any(|trade| **trade == TradeId::from("fill-a"))
                }),
                "engine receipt is on the bound order"
            );

            // Recovery is idle. This run does not call recover again and does not start
            // PrivateStream::run. The return above is the last worker decision. R2:120.
            let held_fill = stash
                .iter()
                .find_map(|event| match event {
                    ExecutionEvent::Order(OrderEventAny::Filled(fill))
                        if fill.event_id == held_event_id =>
                    {
                        Some(fill.clone())
                    }
                    _ => None,
                })
                .expect("held OrderFilled emission");
            assert_eq!(held_fill.trade_id, trade_id);
            assert_eq!(held_fill.client_order_id, client_order_id);

            let verification_due = || {
                let state = client.private.lock().expect("private state");
                let registry = state.registry.lock().expect("fill registry");
                let row = registry.state(client_order_id, trade_id);
                registry.has_retry_obligation()
                    && row == Some(super::fill_registry::ApplicationState::Pending)
            };
            assert!(
                !verification_due(),
                "ignoring the rejection would leave verification due false"
            );

            // Test-delivered rejection notification. The payload is the held emission,
            // unchanged. ExecutionEngine::process did not publish this decline.
            // Piece 9 owns engine rejection through a later grant. Split:227, Split:233.
            {
                let _contended = cache.borrow_mut();
                assert!(
                    client.cache.try_borrow().is_err(),
                    "decline is delivered under a genuine mutable borrow of the owner Cache"
                );
                let notification = OrderEventAny::Filled(held_fill.clone());
                let OrderEventAny::Filled(fill) = &notification else {
                    panic!("injected notification is the held OrderFilled");
                };
                assert_eq!(fill.event_id, held_event_id);
                assert_eq!(fill.trade_id, trade_id);
                msgbus::publish_order_event(
                    switchboard::get_order_fill_declined_topic(instrument_id),
                    &notification,
                );
                let during = reading();
                assert_eq!(
                    during.outcome, before.outcome,
                    "original recover return is the last worker decision during contention"
                );
                assert!(
                    !during.complete,
                    "no new worker decision during contention: {}",
                    during.outcome
                );
                assert!(!during.ready, "no admission observed during contention");
                assert_eq!(during.state, "Pending");
                assert_ne!(during.state, "Declined");
                assert_eq!(during.attempt, held_event_id.to_string());
                assert!(during.proof.is_empty(), "{during:?}");
                assert!(
                    verification_due(),
                    "unavailable borrow sets verification due: {during:?}"
                );
                assert_eq!(
                    during.manager, before.manager,
                    "raw OrderManager count unchanged while unresolved"
                );
                assert_eq!(during.manager, 1);
                assert_eq!(during.fill_a_topic, 0);
            }

            // Borrow released. The owner receipt check ends the piece-3 observation.
            // Accepted comes from the exact retained fill already on Cache::order.
            // Design:45-46. A new worker decision has not been observed.
            client.observe_settlement();
            let resolved = reading();
            assert_eq!(
                resolved.outcome, before.outcome,
                "original recover return is the last worker decision after resolution"
            );
            assert!(
                resolved.outcome.starts_with("Incomplete") && !resolved.complete,
                "no new worker Complete after resolution: {}",
                resolved.outcome
            );
            assert!(
                !resolved.ready,
                "resolution is the owner receipt, not a worker grant"
            );
            assert_eq!(resolved.state, "Accepted");
            assert!(
                resolved.proof.contains("CacheReceipt"),
                "Accepted from the exact retained fill: {resolved:?}"
            );
            assert!(resolved.attempt.is_empty(), "{resolved:?}");
            assert!(!verification_due(), "verification due is discharged");
            assert!(
                !client
                    .private
                    .lock()
                    .expect("private state")
                    .registry
                    .lock()
                    .expect("fill registry")
                    .has_retry_obligation(),
                "retry obligation discharged"
            );
            assert_eq!(resolved.manager, before.manager);
            assert_eq!(resolved.manager, 1, "resolution does not add a manager fill");
            assert_eq!(
                resolved.fill_a_topic, 0,
                "resolution publishes no instrument positive for T"
            );
            assert!(
                cache.borrow().order(&client_order_id).is_some_and(|order| {
                    order
                        .trade_ids()
                        .iter()
                        .any(|trade| **trade == TradeId::from("fill-a"))
                }),
                "exact retained fill stays on the bound order"
            );

            client.release_fill_watch();
            drop(cleanup);
            drop(instrument_cleanup);
            ws_client.stop().await.unwrap();
            http_task.abort();
            ws_task.abort();
        })
        .await
        .unwrap();
    }
}
