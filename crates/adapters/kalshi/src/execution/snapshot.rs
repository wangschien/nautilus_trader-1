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

//! Collects scoped REST execution snapshots and recovery evidence.

use std::{
    collections::{BTreeMap, HashMap, HashSet},
    future::Future,
    sync::Mutex,
};

use nautilus_core::{
    UnixNanos,
    datetime::{NANOSECONDS_IN_SECOND, try_datetime_to_unix_nanos},
    time::get_atomic_clock_realtime,
};
use nautilus_execution::reconciliation::inferred_reconciliation_trade_ids;
use nautilus_model::{
    enums::OrderSide,
    events::OrderEventAny,
    identifiers::{InstrumentId, TradeId, VenueOrderId},
    instruments::BinaryOption,
    orders::{Order as _, OrderAny},
};
use rust_decimal::Decimal;

use super::fill_registry::{FillRegistry, FillTerms};
use crate::{
    common::enums::{OrderStatusFilter, PositionSettlementStatus},
    config::position_excluded,
    http::{
        client::KalshiHttpClient,
        error::KalshiHttpError,
        models::{
            Field, Fill, HistoricalCutoff, Market, MarketPosition, Order, OrderStatus,
            PositionsResponse, Settlement,
        },
        parse::Pagination,
        query::{
            AccountQuery, FillsQuery, HistoricalPositionsQuery, HistoryQuery, OrdersQuery,
            PositionsQuery, SettlementsQuery,
        },
    },
};

const RECOVERY_MAX_PAGES: u32 = 100;

/// Complete REST source collection for one subaccount and shard.
///
/// Records retain the venue's values and omissions. Separate requests are not an atomic account
/// snapshot. Settled positions are historical evidence, not current exposure or synthetic fills.
/// For nonzero subaccounts, orders and fills require explicit matching subaccount identity.
#[derive(Debug)]
pub struct KalshiExecutionSnapshot {
    /// Orders retained for the shard, including resting orders, orders inside the lookback,
    /// and orders linked to retained fills.
    pub orders: Vec<Order>,
    /// Fills for the shard within the optional lookback and no later than `ts_init`.
    pub fills: Vec<Fill>,
    /// Current positions for the shard from the live positions endpoint.
    pub positions: Vec<MarketPosition>,
    /// Settled-position evidence for the shard from live and historical sources, not current exposure.
    pub positions_settled: Vec<MarketPosition>,
    /// Venue cutoffs used to route live and historical collection.
    pub cutoff: HistoricalCutoff,
    /// Inclusive start of the order and fill lookback, or `None` for unbounded history.
    pub lookback_start: Option<UnixNanos>,
    /// Report initialization timestamp. [`collect_snapshot`] captures it before source requests.
    pub ts_init: UnixNanos,
}

/// Collects execution evidence without inventing missing command metadata.
///
/// Open orders and current positions have no history bound. Closed orders include every collected
/// fill's order, including orders updated before the requested window. Live reads precede archive
/// reads to cover forward handoffs. Each source must exhaust pagination; conflicts fail collection.
/// The original initialization timestamp precedes all requests and survives collection unchanged.
///
/// # Errors
///
/// Returns an error if bounds or timestamps are invalid, pagination is incomplete, records conflict
/// or lack scope, fills lack order evidence, or any source fails.
pub async fn collect_snapshot(
    http: &KalshiHttpClient,
    account: &AccountQuery,
    lookback_start: Option<UnixNanos>,
    max_pages: u32,
) -> Result<KalshiExecutionSnapshot, KalshiHttpError> {
    let ts_init = get_atomic_clock_realtime().get_time_ns();
    collect_snapshot_at(http, account, lookback_start, max_pages, ts_init, |_, _| {}).await
}

pub(super) async fn collect_snapshot_at(
    http: &KalshiHttpClient,
    account: &AccountQuery,
    lookback_start: Option<UnixNanos>,
    max_pages: u32,
    ts_init: UnixNanos,
    mut on_page: impl FnMut(&HashMap<String, Order>, FillPage<'_>),
) -> Result<KalshiExecutionSnapshot, KalshiHttpError> {
    if max_pages == 0 || lookback_start.is_some_and(|start| start > ts_init) {
        return Err(KalshiHttpError::Validation(
            "invalid execution snapshot window or page budget",
        ));
    }

    let cutoff = http.get_historical_cutoff().await?;

    if !matches!(cutoff.market_positions_last_updated_ts, Field::Value(_)) {
        return Err(KalshiHttpError::Parse(
            "missing position history coverage".into(),
        ));
    }

    let orders = collect_orders(http, account, None, max_pages).await?;

    let retained_fills = collect_fills_with(
        http,
        &FillsQuery {
            exchange_index: account.exchange_index,
            subaccount: account.subaccount,
            ..Default::default()
        },
        lookback_start,
        ts_init,
        &cutoff,
        max_pages,
        None,
        |page| on_page(&orders, page),
    )
    .await?
    .into_sorted();

    let retained_orders = retain_orders(orders, &retained_fills, lookback_start, None)?;

    let (positions, positions_settled) = collect_positions(http, account, None, max_pages).await?;
    Ok(KalshiExecutionSnapshot {
        orders: retained_orders,
        fills: retained_fills,
        positions,
        positions_settled,
        cutoff,
        lookback_start,
        ts_init,
    })
}

fn retain_orders(
    orders: HashMap<String, Order>,
    fills: &[Fill],
    lookback_start: Option<UnixNanos>,
    required: Option<&ParentRequirements>,
) -> Result<Vec<Order>, KalshiHttpError> {
    let mut required_orders: HashSet<_> = required
        .into_iter()
        .flat_map(BTreeMap::keys)
        .map(VenueOrderId::as_str)
        .collect();

    for fill in fills {
        let parent = orders.get(&fill.order_id);
        if parent.is_none() {
            let Some(required) = required else {
                return Err(KalshiHttpError::Parse(
                    "fill has no authoritative order evidence".into(),
                ));
            };
            let expected = required
                .get(&VenueOrderId::from(fill.order_id.as_str()))
                .and_then(|(_, _, side)| *side);
            validate_orphan(fill, expected).map_err(|e| KalshiHttpError::Parse(e.to_string()))?;
        }

        if fill.ticker != fill.market_ticker
            || parent.is_some_and(|order| order.ticker != fill.ticker)
        {
            return Err(KalshiHttpError::Parse(
                "fill and order market identities differ".into(),
            ));
        }

        required_orders.insert(fill.order_id.as_str());
    }

    let mut retained_orders = Vec::new();

    for order in orders.into_values() {
        let retain = order.status == OrderStatus::Resting
            || required_orders.contains(order.order_id.as_str());
        if retain || lookback_start.is_none() {
            retained_orders.push(order);
            continue;
        }

        let timestamp = timestamp(&order.last_update_time)?;
        if lookback_start.is_some_and(|start| timestamp >= start) {
            retained_orders.push(order);
        }
    }

    retained_orders.sort_by(|a, b| a.order_id.cmp(&b.order_id));
    Ok(retained_orders)
}

pub(super) fn validate_orphan(fill: &Fill, expected: Option<OrderSide>) -> anyhow::Result<()> {
    use nautilus_model::types::{Currency, Money};

    use crate::{common::consts, data::parse};
    crate::common::parse::parse_instrument_id(&fill.ticker)?;
    let side = super::reports::direction(fill.book_side, fill.outcome_side)?;
    anyhow::ensure!(
        expected.is_none_or(|expected| expected == side),
        "orphan fill direction contradicts bound order"
    );
    super::reports::complementary(fill.yes_price_dollars, fill.no_price_dollars)?;
    parse::price(fill.yes_price_dollars, consts::PRICE_PRECISION)?;
    parse::size(fill.count_fp, consts::SIZE_PRECISION)?;
    anyhow::ensure!(fill.fee_cost.0 >= Decimal::ZERO, "negative fill fee");
    Money::from_decimal_exact(fill.fee_cost.0, Currency::USD())?;
    Ok(())
}

pub(super) type OrderFillIndices = HashMap<String, Vec<usize>>;

#[derive(Debug, thiserror::Error)]
#[error("MissingParent {venue_order_id} ({ticker:?}), earliest fill {earliest:?}")]
pub(super) struct MissingParent {
    pub venue_order_id: VenueOrderId,
    pub ticker: Option<ustr::Ustr>,
    pub earliest: Option<UnixNanos>,
}

type ParentGaps = Vec<MissingParent>;
pub(super) type RecoveryRows = (KalshiExecutionSnapshot, OrderFillIndices, ParentGaps);

pub(super) async fn collect_recovery_snapshot(
    http: &KalshiHttpClient,
    account: &AccountQuery,
    start: UnixNanos,
    tracked: &[InstrumentId],
    owned: &[OrderAny],
    external: &HashMap<VenueOrderId, Option<InstrumentId>>,
    intake: Option<&Mutex<FillRegistry>>,
    instrument_ids: &[InstrumentId],
    scope: Option<&[InstrumentId]>,
) -> Result<RecoveryRows, KalshiHttpError> {
    let max_pages = RECOVERY_MAX_PAGES;
    let cutoff = http.get_historical_cutoff().await?;
    if !matches!(cutoff.market_positions_last_updated_ts, Field::Value(_)) {
        return Err(KalshiHttpError::Parse(
            "missing position history coverage".into(),
        ));
    }
    let mut orders = HashMap::new();
    let mut query = FillsQuery {
        exchange_index: account.exchange_index,
        subaccount: account.subaccount,
        ..Default::default()
    };
    let mut reader = FillReader {
        http,
        cutoff: &cutoff,
        max_pages,
        ts_init: get_atomic_clock_realtime().get_time_ns(),
        requested_end: None,
        index: FillIndex::default(),
        on_page: |_: FillPage<'_>| {},
        recovery: intake,
    };
    let tickers = scope.map_or_else(
        || vec![None],
        |ids| ids.iter().map(|id| Some(id.symbol.as_str())).collect(),
    );
    for ticker in &tickers {
        for (key, order) in
            collect_orders_window(http, account, *ticker, Some(start), None, max_pages).await?
        {
            if ticker.is_none_or(|ticker| ticker == order.ticker) {
                merge(&mut orders, key, order)?;
            }
        }
        let resting = collect_resting_orders(http, account, *ticker, max_pages).await?;
        for (key, order) in resting {
            if ticker.is_none_or(|ticker| ticker == order.ticker) {
                merge(&mut orders, key, order)?;
            }
        }
        query.ticker = ticker.map(String::from);
        for archived in [false, true] {
            reader.read(&query, Some(start), archived, None).await?;
        }
    }
    reader.reconsider_attribution();
    let in_scope = |instrument: Option<InstrumentId>| {
        scope.is_none_or(|scope| instrument.is_some_and(|id| scope.contains(&id)))
    };
    let mut required = external.clone();
    if let Some(intake) = intake {
        let registry = intake.lock().expect("fill registry");
        for (&trade, notice) in registry.notices() {
            if in_scope(notice.instrument)
                && let Some((venue, _)) = notice.disputed_order
            {
                required.entry(venue).or_insert(notice.instrument);
                if registry.applied_notice(trade).is_none()
                    && let Some(venue) = notice.order
                {
                    required.entry(venue).or_insert(notice.instrument);
                }
            }
        }
    }
    let parents = parent_requirements(owned, &required, &reader.index)?;
    let identity_mismatch = || KalshiHttpError::Parse("order lookup identity mismatch".into());
    let mut fallbacks = HashSet::new();
    let ticker = match instrument_ids {
        [id] => Some(id.symbol.as_str()),
        _ => None,
    };
    for (id, (expected, _, _)) in &parents {
        if orders.contains_key(id.as_str()) {
            continue;
        }
        match http.get_order(id.as_str()).await {
            Ok(response) => {
                validate_order_scope(&response.order, account, false)?;
                if response.order.order_id != id.as_str()
                    || expected.is_some_and(|ticker| ticker.as_str() != response.order.ticker)
                {
                    return Err(identity_mismatch());
                }
                orders.insert(id.to_string(), response.order);
            }
            Err(
                KalshiHttpError::Status(404)
                | KalshiHttpError::Http { status: 404, .. }
                | KalshiHttpError::Venue { status: 404, .. },
            ) => {
                if let Some(ticker) = expected.or_else(|| ticker.map(ustr::Ustr::from))
                    && fallbacks.insert(ticker)
                {
                    let fallback =
                        collect_orders(http, account, Some(ticker.as_str()), max_pages).await?;
                    for (key, order) in fallback {
                        let id = VenueOrderId::from(key.as_str());
                        if let Some((Some(expected), _, _)) = parents.get(&id)
                            && expected.as_str() != order.ticker
                        {
                            return Err(identity_mismatch());
                        }
                        if order.ticker == ticker.as_str() || orders.contains_key(&key) {
                            merge(&mut orders, key, order)?;
                        }
                    }
                }
            }
            Err(e) => return Err(e),
        }
    }
    let mut missing = Vec::new();
    for (id, (expected, earliest, _)) in &parents {
        match orders.get(id.as_str()) {
            Some(order) if expected.is_some_and(|ticker| ticker.as_str() != order.ticker) => {
                return Err(identity_mismatch());
            }
            Some(_) => {}
            None => missing.push(MissingParent {
                venue_order_id: *id,
                ticker: expected.or_else(|| ticker.map(ustr::Ustr::from)),
                earliest: *earliest,
            }),
        }
    }
    reader.reconsider_attribution();
    let mut targets = BTreeMap::<_, BTreeMap<_, _>>::new();
    {
        let registry = intake.map(|intake| intake.lock().expect("fill registry"));
        let pending: HashMap<_, _> = owned
            .iter()
            .filter(|order| order.venue_order_id().is_none())
            .map(|order| (order.client_order_id().inner().as_str(), order))
            .collect();
        let bindings = owned
            .iter()
            .filter_map(|order| Some((orders.get(order.venue_order_id()?.as_str())?, order)));
        let unmatched = (!pending.is_empty()).then(|| {
            orders
                .values()
                .filter_map(|order| Some((order, *pending.get(order.client_order_id.as_str())?)))
        });
        let outstanding: HashSet<_> = registry
            .iter()
            .flat_map(|registry| registry.notices())
            .filter_map(|(trade, notice)| {
                notice.order.filter(|id| {
                    registry
                        .as_ref()
                        .is_some_and(|registry| registry.applied_notice(*trade).is_none())
                        && reader
                            .index
                            .selected(trade.as_str())
                            .is_none_or(|fill| fill.order_id != id.as_str())
                })
            })
            .collect();
        for (order, context) in bindings.chain(unmatched.into_iter().flatten()) {
            if order.ticker == context.instrument_id().symbol.as_str()
                && (reader
                    .index
                    .needs_detail(order, context, registry.as_deref())?
                    || outstanding.contains(&VenueOrderId::from(order.order_id.as_str())))
            {
                let since = context.ts_init();
                targets
                    .entry(order.ticker.as_str())
                    .or_default()
                    .entry(order.order_id.as_str())
                    .and_modify(|ts: &mut UnixNanos| *ts = (*ts).min(since))
                    .or_insert(since);
            }
        }
    }
    if let Some(intake) = intake {
        let registry = intake.lock().expect("fill registry");
        for (&trade, notice) in registry.notices() {
            if in_scope(notice.instrument)
                && notice.disputed_order.is_some()
                && registry.applied_notice(trade).is_none()
                && let Some(venue) = notice.order
                && reader.index.selected(trade.as_str()).is_none()
                && let Some(order) = orders.get(venue.as_str())
                && registry.expected_notice_order(trade, &order.ticker) == Some(venue)
            {
                let since = timestamp(&order.created_time)?;
                targets
                    .entry(&order.ticker)
                    .or_default()
                    .entry(&order.order_id)
                    .or_insert(since);
            }
        }
    }
    reader.ts_init = get_atomic_clock_realtime().get_time_ns();
    for (&ticker, orders) in &targets {
        query.ticker = Some(ticker.into());
        for (&id, &since) in orders {
            query.order_id = Some(id.into());
            reader.read(&query, Some(since), false, None).await?;
        }
    }
    query.order_id = None;
    for (ticker, orders) in targets {
        if let Some(&since) = orders.values().min().filter(|&&since| since < start) {
            query.ticker = Some(ticker.into());
            reader
                .read(&query, Some(since), true, Some(&orders))
                .await?;
        }
    }
    reader.reconsider_attribution();
    let (fills, by_order) = reader.index.finish_recovery();
    let orders = retain_orders(orders, &fills, Some(start), Some(&parents))?;
    let mut positions = Vec::new();
    for target in tickers {
        positions.extend(
            collect_positions_current_scoped(
                http,
                account,
                target.or(ticker),
                max_pages,
                scope.unwrap_or(instrument_ids),
            )
            .await?,
        );
    }
    let mut targets: HashSet<_> = tracked.iter().map(|id| id.symbol.to_string()).collect();
    targets.extend(fills.iter().map(|fill| fill.ticker.clone()));
    for position in &positions {
        targets.remove(&position.ticker);
    }

    let mut positions_settled = Vec::new();
    for ticker in targets {
        if position_excluded(instrument_ids, &ticker) {
            continue;
        }
        positions_settled.extend(
            collect_positions_settled(http, account, Some(&ticker), max_pages, instrument_ids)
                .await?,
        );
    }

    positions_settled.sort_by(|a, b| a.ticker.cmp(&b.ticker));
    let snapshot = KalshiExecutionSnapshot {
        orders,
        fills,
        positions,
        positions_settled,
        cutoff,
        lookback_start: Some(start),
        ts_init: get_atomic_clock_realtime().get_time_ns(),
    };
    Ok((snapshot, by_order, missing))
}

type ParentRequirements =
    BTreeMap<VenueOrderId, (Option<ustr::Ustr>, Option<UnixNanos>, Option<OrderSide>)>;

fn parent_requirements(
    owned: &[OrderAny],
    external: &HashMap<VenueOrderId, Option<InstrumentId>>,
    fills: &FillIndex,
) -> Result<ParentRequirements, KalshiHttpError> {
    let mut parents: ParentRequirements = external
        .iter()
        .map(|(&id, instrument)| (id, (instrument.map(|id| id.symbol.inner()), None, None)))
        .collect();
    let owned = owned.iter().filter_map(|order| {
        Some((
            order.venue_order_id()?,
            order.instrument_id().symbol.inner(),
            None,
            Some(order.order_side()),
        ))
    });
    let selected = fills.rows.iter().map(|(fill, ts)| {
        (
            VenueOrderId::from(fill.order_id.as_str()),
            ustr::Ustr::from(&fill.ticker),
            Some(*ts),
            None,
        )
    });
    for (id, expected, time, side) in owned.chain(selected) {
        let (ticker, earliest, owned_side) = parents.entry(id).or_default();
        if ticker.is_some_and(|ticker| ticker != expected) {
            return Err(KalshiHttpError::Parse(
                "fill and order market identities differ".into(),
            ));
        }
        *ticker = Some(expected);
        *owned_side = owned_side.or(side);
        if let Some(time) = time {
            *earliest = Some(earliest.map_or(time, |ts| ts.min(time)));
        }
    }
    Ok(parents)
}

pub(super) async fn collect_orders(
    http: &KalshiHttpClient,
    account: &AccountQuery,
    ticker: Option<&str>,
    max_pages: u32,
) -> Result<HashMap<String, Order>, KalshiHttpError> {
    collect_orders_window(http, account, ticker, None, None, max_pages).await
}

pub(super) async fn collect_resting_orders(
    http: &KalshiHttpClient,
    account: &AccountQuery,
    ticker: Option<&str>,
    max_pages: u32,
) -> Result<HashMap<String, Order>, KalshiHttpError> {
    collect_orders_live(
        http,
        &OrdersQuery {
            ticker: ticker.map(String::from),
            status: Some(OrderStatusFilter::Resting),
            exchange_index: account.exchange_index,
            subaccount: account.subaccount,
            ..Default::default()
        },
        max_pages,
    )
    .await
}

pub(super) async fn collect_orders_window(
    http: &KalshiHttpClient,
    account: &AccountQuery,
    ticker: Option<&str>,
    start: Option<UnixNanos>,
    live_end: Option<UnixNanos>,
    max_pages: u32,
) -> Result<HashMap<String, Order>, KalshiHttpError> {
    let min_ts =
        start.map(|start| (start.as_u64() / NANOSECONDS_IN_SECOND).saturating_sub(1) as i64);

    let mut orders = collect_orders_live(
        http,
        &OrdersQuery {
            ticker: ticker.map(String::from),
            min_ts,
            max_ts: live_end.map(widened_max_ts),
            exchange_index: account.exchange_index,
            subaccount: account.subaccount,
            ..Default::default()
        },
        max_pages,
    )
    .await?;

    collect_pages(
        max_pages,
        &mut orders,
        |order: &Order| order.order_id.clone(),
        |cursor| async move {
            // The archive leaves the max_ts timestamp field unspecified. A completion-time
            // bound would omit parents that filled in the window and completed later.
            let page = http
                .get_historical_orders(&HistoryQuery {
                    ticker: ticker.map(String::from),
                    min_ts,
                    cursor,
                    limit: Some(1000),
                    subaccount: account.subaccount,
                    ..Default::default()
                })
                .await?;

            let empty = page.orders.is_empty();
            let mut scoped = Vec::new();
            for order in page.orders {
                if validate_order_scope(&order, account, true)? {
                    scoped.push(order);
                }
            }
            Ok((scoped, page.cursor, empty))
        },
    )
    .await?;

    Ok(orders)
}

async fn collect_orders_live(
    http: &KalshiHttpClient,
    query: &OrdersQuery,
    max_pages: u32,
) -> Result<HashMap<String, Order>, KalshiHttpError> {
    let account = &AccountQuery {
        subaccount: query.subaccount,
        exchange_index: query.exchange_index,
    };
    let mut orders = HashMap::new();
    collect_pages(
        max_pages,
        &mut orders,
        |order: &Order| order.order_id.clone(),
        |cursor| async move {
            let page = http
                .get_orders(&OrdersQuery {
                    cursor,
                    limit: Some(1000),
                    ..query.clone()
                })
                .await?;

            for order in &page.orders {
                validate_order_scope(order, account, false)?;
            }
            let empty = page.orders.is_empty();
            Ok((page.orders, page.cursor, empty))
        },
    )
    .await?;

    Ok(orders)
}

pub(super) async fn collect_fills_with<'a, H: FnMut(FillPage<'_>)>(
    http: &'a KalshiHttpClient,
    query: &FillsQuery,
    lookback_start: Option<UnixNanos>,
    ts_init: UnixNanos,
    cutoff: &'a HistoricalCutoff,
    max_pages: u32,
    requested_end: Option<UnixNanos>,
    on_page: H,
) -> Result<FillReader<'a, H>, KalshiHttpError> {
    let mut reader = FillReader {
        http,
        cutoff,
        max_pages,
        ts_init,
        requested_end,
        index: FillIndex::default(),
        on_page,
        recovery: None,
    };
    for archived in [false, true] {
        reader.read(query, lookback_start, archived, None).await?;
    }
    Ok(reader)
}

fn widened_max_ts(end: UnixNanos) -> i64 {
    (end.as_seconds() + 1) as i64
}

#[derive(Default)]
struct FillIndex {
    rows: Vec<(Fill, UnixNanos)>,
    seen: HashMap<String, FillEvidence>,
    by_order: OrderFillIndices,
}

enum FillEvidence {
    Selected(usize),
    /// Outside the request scope. Serves only as duplicate evidence.
    Excluded(Box<Fill>),
    /// Selected by the request, but awaiting a verified attribution.
    Withheld(Box<Fill>),
}

impl FillIndex {
    fn selected(&self, id: &str) -> Option<&Fill> {
        match self.seen.get(id)? {
            FillEvidence::Selected(i) => Some(&self.rows[*i].0),
            FillEvidence::Excluded(_) | FillEvidence::Withheld(_) => None,
        }
    }

    fn insert(&mut self, fill: Fill, ts: Option<UnixNanos>) -> Result<(), KalshiHttpError> {
        let id = fill.fill_id.clone();
        if let Some(evidence) = self.seen.get(&id) {
            let (previous, selected) = match evidence {
                FillEvidence::Selected(i) => (&self.rows[*i].0, true),
                FillEvidence::Excluded(previous) | FillEvidence::Withheld(previous) => {
                    (previous.as_ref(), false)
                }
            };
            if *previous != fill {
                return Err(conflicting_record());
            }
            if selected || ts.is_none() && matches!(evidence, FillEvidence::Excluded(_)) {
                return Ok(());
            }
        }
        let evidence = if let Some(ts) = ts {
            let index = self.rows.len();
            self.by_order
                .entry(fill.order_id.clone())
                .or_default()
                .push(index);
            self.rows.push((fill, ts));
            FillEvidence::Selected(index)
        } else {
            FillEvidence::Excluded(Box::new(fill))
        };
        self.seen.insert(id, evidence);
        Ok(())
    }

    fn needs_detail(
        &self,
        order: &Order,
        context: &OrderAny,
        registry: Option<&FillRegistry>,
    ) -> Result<bool, KalshiHttpError> {
        let mut amounts = self
            .by_order
            .get(&order.order_id)
            .into_iter()
            .flatten()
            .map(|&i| self.rows[i].0.count_fp.0);
        let add = |sum: Decimal, qty| {
            sum.checked_add(qty)
                .ok_or_else(|| KalshiHttpError::Parse("execution quantity overflow".into()))
        };
        let mut covered = amounts.try_fold(Decimal::ZERO, add)?;
        if let Some(registry) = registry {
            let inferred = inferred_reconciliation_trade_ids(context)
                .map_err(|e| KalshiHttpError::Parse(e.to_string()))?;
            let mut active: HashSet<_> = context.trade_ids().into_iter().collect();
            let client = context.client_order_id();
            for event in context.events() {
                if let OrderEventAny::Filled(fill) = event
                    && fill.venue_order_id.as_str() == order.order_id
                    && self.selected(fill.trade_id.as_str()).is_none()
                    && !inferred.contains(&fill.trade_id)
                    && registry.is_accepted(client, fill.trade_id)
                    && FillTerms::from_event(fill)
                        .is_some_and(|terms| registry.source_agrees(client, fill.trade_id, terms))
                    && active.remove(&fill.trade_id)
                {
                    covered = add(covered, fill.last_qty.as_decimal())?;
                }
            }
        }
        Ok(covered < order.fill_count_fp.0)
    }

    fn finish_recovery(mut self) -> (Vec<Fill>, OrderFillIndices) {
        for indices in self.by_order.values_mut() {
            indices.sort_unstable_by_key(|&index| self.rows[index].0.fill_id.as_str());
        }
        (
            self.rows.into_iter().map(|(fill, _)| fill).collect(),
            self.by_order,
        )
    }
}

pub(super) struct FillReader<'a, H> {
    http: &'a KalshiHttpClient,
    cutoff: &'a HistoricalCutoff,
    max_pages: u32,
    ts_init: UnixNanos,
    requested_end: Option<UnixNanos>,
    index: FillIndex,
    on_page: H,
    recovery: Option<&'a Mutex<FillRegistry>>,
}

impl<H: FnMut(FillPage<'_>)> FillReader<'_, H> {
    pub(super) fn into_sorted(self) -> Vec<Fill> {
        let mut retained_fills = self.index.rows;
        retained_fills.sort_by(|a, b| a.1.cmp(&b.1).then_with(|| a.0.fill_id.cmp(&b.0.fill_id)));
        retained_fills.into_iter().map(|(fill, _)| fill).collect()
    }

    fn reconsider_attribution(&mut self) {
        if let Some(recovery) = self.recovery {
            self.index
                .reconsider_attribution(&mut recovery.lock().expect("fill registry"));
        }
    }

    async fn read(
        &mut self,
        query: &FillsQuery,
        lookback_start: Option<UnixNanos>,
        archived: bool,
        targets: Option<&BTreeMap<&str, UnixNanos>>,
    ) -> Result<(), KalshiHttpError> {
        let ts_init = self.ts_init;
        let end = self.requested_end.unwrap_or(ts_init).min(ts_init);
        if !archived
            && self.requested_end.is_some()
            && i128::from(end.as_u64()) < self.cutoff.trades_created_ts.as_nanosecond()
        {
            return Ok(());
        }

        let account = AccountQuery {
            subaccount: query.subaccount,
            exchange_index: query.exchange_index,
        };
        let start = lookback_start.map(|value| (value.as_u64() / NANOSECONDS_IN_SECOND) as i64);
        let max_ts = Some(widened_max_ts(end));
        let live_start = Some(
            start
                .unwrap_or(0)
                .max(self.cutoff.trades_created_ts.as_second())
                .saturating_sub(1)
                .max(0),
        );
        let http = self.http;
        read_pages(
            self.max_pages,
            |cursor| async move {
                let page = if archived {
                    http.get_historical_fills(&HistoryQuery {
                        ticker: query.ticker.clone(),
                        cursor,
                        limit: Some(1000),
                        min_ts: start.map(|start| start.saturating_sub(1).max(0)),
                        max_ts,
                        subaccount: account.subaccount,
                    })
                    .await?
                } else {
                    http.get_fills(&FillsQuery {
                        cursor,
                        limit: Some(1000),
                        min_ts: live_start,
                        max_ts,
                        ..query.clone()
                    })
                    .await?
                };
                let empty = page.fills.is_empty();
                Ok((page.fills, page.cursor, empty))
            },
            |page| {
                self.index.admit(
                    page,
                    &account,
                    query,
                    (lookback_start, end),
                    archived,
                    targets,
                    &mut self.on_page,
                    self.recovery,
                )
            },
        )
        .await
    }
}

impl FillIndex {
    fn reconsider_attribution(&mut self, registry: &mut FillRegistry) {
        let mut index = 0;
        while index < self.rows.len() {
            let (fill, ts) = &self.rows[index];
            if observe_recovery_attribution(registry, fill, *ts) {
                index += 1;
                continue;
            }

            let (removed, _) = self.rows.swap_remove(index);
            let indices = self
                .by_order
                .get_mut(&removed.order_id)
                .expect("selected order");
            indices.retain(|&i| i != index);
            if indices.is_empty() {
                self.by_order.remove(&removed.order_id);
            }
            if let Some((moved, _)) = self.rows.get(index) {
                let old_index = self.rows.len();
                let indices = self.by_order.get_mut(&moved.order_id).expect("moved order");
                *indices
                    .iter_mut()
                    .find(|i| **i == old_index)
                    .expect("moved fill") = index;
                self.seen
                    .insert(moved.fill_id.clone(), FillEvidence::Selected(index));
            }
            self.seen.insert(
                removed.fill_id.clone(),
                FillEvidence::Withheld(Box::new(removed)),
            );
        }
    }

    fn insert_recovery(
        &mut self,
        fill: Fill,
        ts: UnixNanos,
        registry: &mut FillRegistry,
    ) -> Result<(), KalshiHttpError> {
        let trade = TradeId::new_checked(&fill.trade_id).ok();
        let Some(trade) = trade.filter(|_| fill.fill_id == fill.trade_id) else {
            registry.retain_rest(
                &fill.fill_id,
                &fill.trade_id,
                &fill.ticker,
                &fill.order_id,
                ts,
                None,
            );
            return Err(KalshiHttpError::Parse("fill identity conflict".into()));
        };
        let expected = registry.expected_notice_order(trade, &fill.ticker);
        if let Some(expected) = expected
            && expected.as_str() != fill.order_id
            && registry.notices()[&trade]
                .disputed_order
                .is_some_and(|(venue, _)| venue.as_str() != fill.order_id)
        {
            return Err(conflicting_record());
        }
        let id = &fill.fill_id;
        if let Some(evidence) = self.seen.get(id) {
            let previous = match evidence {
                FillEvidence::Selected(i) => &self.rows[*i].0,
                FillEvidence::Excluded(previous) | FillEvidence::Withheld(previous) => {
                    previous.as_ref()
                }
            };
            if *previous != fill {
                if matches!(evidence, FillEvidence::Excluded(_)) {
                    return Err(conflicting_record());
                }
                let mut normalized = previous.clone();
                normalized.order_id.clone_from(&fill.order_id);
                normalized
                    .subaccount_number
                    .clone_from(&fill.subaccount_number);
                let previous_expected = expected.is_some_and(|id| id.as_str() == previous.order_id);
                let current_expected = expected.is_some_and(|id| id.as_str() == fill.order_id);
                if normalized != fill
                    || previous_expected == current_expected
                    || fill.ticker != fill.market_ticker
                {
                    return Err(conflicting_record());
                }
                if previous_expected {
                    observe_recovery_attribution(registry, &fill, ts);
                    return Ok(());
                }
                if !matches!(evidence, FillEvidence::Withheld(_)) {
                    return Err(conflicting_record());
                }
                self.seen.remove(id);
            }
        }
        if observe_recovery_attribution(registry, &fill, ts) {
            registry.retain_recovery_fill(trade, &fill.ticker, &fill.order_id, ts, fill.count_fp.0);
            self.insert(fill, Some(ts))
        } else {
            self.seen
                .entry(fill.fill_id.clone())
                .or_insert_with(|| FillEvidence::Withheld(Box::new(fill)));
            Ok(())
        }
    }

    fn admit(
        &mut self,
        page: Vec<Fill>,
        account: &AccountQuery,
        query: &FillsQuery,
        (start, end): (Option<UnixNanos>, UnixNanos),
        archived: bool,
        targets: Option<&BTreeMap<&str, UnixNanos>>,
        on_page: impl FnOnce(FillPage<'_>),
        recovery: Option<&Mutex<FillRegistry>>,
    ) -> Result<(), KalshiHttpError> {
        let mut registry = recovery.map(|registry| registry.lock().expect("fill registry"));
        if let Some(registry) = registry.as_deref_mut() {
            self.reconsider_attribution(registry);
        }
        let mut error = None;
        let mut selected = Vec::new();
        for fill in page {
            let result = (|| {
                if !validate_fill_scope(&fill, account, archived)? {
                    return Ok(());
                }
                let floor = targets.map_or(Some(start), |ids| {
                    ids.get(fill.order_id.as_str()).copied().map(Some)
                });
                if let Some(floor) = floor
                    && fill_in_request(&fill, query)
                {
                    let ts = timestamp(&fill.created_time)?;
                    if floor.is_none_or(|start| start <= ts) && ts <= end {
                        if let Some(registry) = registry.as_deref_mut() {
                            return self.insert_recovery(fill, ts, registry);
                        }
                        selected.push((fill, ts));
                        return Ok(());
                    }
                }
                self.insert(fill, None)
            })();
            error = error.or(result.err());
        }
        // Retain selected evidence before returning a page error or advancing its cursor.
        on_page(&selected);
        for (fill, ts) in selected {
            if fill.fill_id != fill.trade_id || TradeId::new_checked(&fill.trade_id).is_err() {
                error
                    .get_or_insert_with(|| KalshiHttpError::Parse("fill identity conflict".into()));
            } else if let Err(e) = self.insert(fill, Some(ts)) {
                error.get_or_insert(e);
            }
        }
        error.map_or(Ok(()), Err)
    }
}

pub(super) fn observe_attribution(registry: &mut FillRegistry, fill: &Fill, ts: UnixNanos) -> bool {
    if fill.fill_id != fill.trade_id || fill.market_ticker != fill.ticker {
        return true; // Identity and market validation follows its existing error path.
    }
    match (
        TradeId::new_checked(&fill.trade_id),
        VenueOrderId::new_checked(&fill.order_id),
    ) {
        (Ok(trade), Ok(venue)) => {
            registry.observe_rest_attribution(trade, &fill.ticker, venue, ts, fill.count_fp.0)
        }
        _ => true,
    }
}

pub(super) fn observe_recovery_attribution(
    registry: &mut FillRegistry,
    fill: &Fill,
    ts: UnixNanos,
) -> bool {
    match (
        TradeId::new_checked(&fill.trade_id),
        VenueOrderId::new_checked(&fill.order_id),
    ) {
        (Ok(trade), Ok(venue)) if fill.fill_id == fill.trade_id => {
            if fill.market_ticker != fill.ticker {
                return !registry.conflicts_with_notice(trade, &fill.ticker, &fill.order_id);
            }
            registry.observe_recovery_attribution(trade, &fill.ticker, venue, ts, fill.count_fp.0)
        }
        _ => true, // Identity validation follows its existing error path.
    }
}

pub(super) async fn collect_positions_current(
    http: &KalshiHttpClient,
    account: &AccountQuery,
    ticker: Option<&str>,
    max_pages: u32,
) -> Result<Vec<MarketPosition>, KalshiHttpError> {
    collect_positions_current_scoped(http, account, ticker, max_pages, &[]).await
}

async fn collect_positions_current_scoped(
    http: &KalshiHttpClient,
    account: &AccountQuery,
    ticker: Option<&str>,
    max_pages: u32,
    instrument_ids: &[InstrumentId],
) -> Result<Vec<MarketPosition>, KalshiHttpError> {
    let mut positions = HashMap::new();
    collect_pages(
        max_pages,
        &mut positions,
        |position: &MarketPosition| position.ticker.clone(),
        |cursor| async move {
            let page = http
                .get_positions(&PositionsQuery {
                    ticker: ticker.map(String::from),
                    cursor,
                    limit: Some(1000),
                    subaccount: account.subaccount,
                    exchange_index: account.exchange_index,
                    ..Default::default()
                })
                .await?;

            Ok(position_page(page, instrument_ids))
        },
    )
    .await?;

    if positions
        .values()
        .any(|p| i64::from(p.exchange_index) != i64::from(account.exchange_index))
    {
        return Err(KalshiHttpError::Parse(
            "current position shard mismatch".into(),
        ));
    }

    let mut positions: Vec<_> = positions.into_values().collect();
    positions.sort_by(|a, b| a.ticker.cmp(&b.ticker));
    Ok(positions)
}

async fn collect_positions(
    http: &KalshiHttpClient,
    account: &AccountQuery,
    ticker: Option<&str>,
    max_pages: u32,
) -> Result<(Vec<MarketPosition>, Vec<MarketPosition>), KalshiHttpError> {
    let positions = collect_positions_current(http, account, ticker, max_pages).await?;
    let positions_settled =
        collect_positions_settled(http, account, ticker, max_pages, &[]).await?;
    Ok((positions, positions_settled))
}

async fn collect_positions_settled(
    http: &KalshiHttpClient,
    account: &AccountQuery,
    ticker: Option<&str>,
    max_pages: u32,
    instrument_ids: &[InstrumentId],
) -> Result<Vec<MarketPosition>, KalshiHttpError> {
    let mut positions_settled = HashMap::new();
    collect_pages(
        max_pages,
        &mut positions_settled,
        |position: &MarketPosition| format!("{}:{}", position.exchange_index, position.ticker),
        |cursor| async move {
            let page = http
                .get_positions(&PositionsQuery {
                    ticker: ticker.map(String::from),
                    cursor,
                    limit: Some(1000),
                    settlement_status: Some(PositionSettlementStatus::Settled),
                    subaccount: account.subaccount,
                    exchange_index: account.exchange_index,
                    ..Default::default()
                })
                .await?;

            Ok(position_page(page, instrument_ids))
        },
    )
    .await?;

    if positions_settled
        .values()
        .any(|p| i64::from(p.exchange_index) != i64::from(account.exchange_index))
    {
        return Err(KalshiHttpError::Parse(
            "settled position shard mismatch".into(),
        ));
    }

    collect_pages(
        max_pages,
        &mut positions_settled,
        |position: &MarketPosition| format!("{}:{}", position.exchange_index, position.ticker),
        |cursor| async move {
            let page = http
                .get_historical_positions(&HistoricalPositionsQuery {
                    ticker: ticker.map(String::from),
                    cursor,
                    limit: Some(1000),
                    subaccount: account.subaccount,
                    ..Default::default()
                })
                .await?;

            Ok(position_page(page, instrument_ids))
        },
    )
    .await?;

    let mut positions_settled: Vec<_> = positions_settled
        .into_values()
        .filter(|p| i64::from(p.exchange_index) == i64::from(account.exchange_index))
        .collect();
    positions_settled.sort_by(|a, b| a.ticker.cmp(&b.ticker));
    Ok(positions_settled)
}

pub(super) async fn collect_settlement(
    http: &KalshiHttpClient,
    account: &AccountQuery,
    ticker: &str,
) -> Result<Option<Settlement>, KalshiHttpError> {
    let mut records = HashMap::new();
    collect_pages(
        RECOVERY_MAX_PAGES,
        &mut records,
        |record: &Settlement| record.ticker.clone(),
        |cursor| async move {
            let mut page = http
                .get_settlements(&SettlementsQuery {
                    ticker: Some(ticker.to_owned()),
                    cursor,
                    subaccount: account.subaccount,
                    ..Default::default()
                })
                .await?;

            let empty = page.settlements.is_empty();
            // The venue provides no shard filter for settlements.
            page.settlements.retain(|record| {
                record.ticker == ticker
                    && i64::from(record.exchange_index) == i64::from(account.exchange_index)
            });
            Ok((page.settlements, page.cursor, empty))
        },
    )
    .await?;

    Ok(records.remove(ticker))
}

fn position_page(
    mut page: PositionsResponse,
    instrument_ids: &[InstrumentId],
) -> (Vec<MarketPosition>, Field<String>, bool) {
    let empty = page.market_positions.is_empty() && page.event_positions.is_empty();
    page.market_positions
        .retain(|position| !position_excluded(instrument_ids, &position.ticker));
    (page.market_positions, page.cursor, empty)
}

async fn collect_pages<T, F, Fut>(
    max_pages: u32,
    records: &mut HashMap<String, T>,
    identity: fn(&T) -> String,
    fetch: F,
) -> Result<(), KalshiHttpError>
where
    T: PartialEq,
    F: FnMut(Option<String>) -> Fut,
    Fut: Future<Output = Result<(Vec<T>, Field<String>, bool), KalshiHttpError>>,
{
    read_pages(max_pages, fetch, |page| {
        for record in page {
            let key = identity(&record);
            if key.is_empty() {
                return Err(KalshiHttpError::Parse(
                    "missing execution record identity".into(),
                ));
            }
            merge(records, key, record)?;
        }
        Ok(())
    })
    .await
}

async fn read_pages<T, F, Fut>(
    max_pages: u32,
    mut fetch: F,
    mut admit: impl FnMut(Vec<T>) -> Result<(), KalshiHttpError>,
) -> Result<(), KalshiHttpError>
where
    F: FnMut(Option<String>) -> Fut,
    Fut: Future<Output = Result<(Vec<T>, Field<String>, bool), KalshiHttpError>>,
{
    let mut cursor = None;
    let mut pagination = Pagination::new(None);
    for _ in 0..max_pages {
        let (page, next, empty) = fetch(cursor).await?;
        admit(page)?;
        cursor = pagination.advance(next, empty)?;
        if cursor.is_none() {
            return Ok(());
        }
    }
    Err(KalshiHttpError::Pagination(
        "execution snapshot page budget exhausted",
    ))
}

fn fill_in_request(fill: &Fill, query: &FillsQuery) -> bool {
    query
        .ticker
        .as_ref()
        .is_none_or(|ticker| fill.ticker == *ticker)
        && query
            .order_id
            .as_ref()
            .is_none_or(|order| fill.order_id == *order)
}

pub(super) type FillPage<'a> = &'a [(Fill, UnixNanos)];

fn merge<T: PartialEq>(
    records: &mut HashMap<String, T>,
    key: String,
    record: T,
) -> Result<(), KalshiHttpError> {
    if let Some(existing) = records.get(&key) {
        if *existing != record {
            return Err(conflicting_record());
        }
    } else {
        records.insert(key, record);
    }

    Ok(())
}

fn conflicting_record() -> KalshiHttpError {
    KalshiHttpError::Parse("conflicting execution record".into())
}

pub(super) fn validate_order_scope(
    order: &Order,
    account: &AccountQuery,
    archived: bool,
) -> Result<bool, KalshiHttpError> {
    if VenueOrderId::new_checked(&order.order_id).is_err() {
        return Err(KalshiHttpError::Parse(
            "missing execution record identity".into(),
        ));
    }
    if matches!(order.subaccount_number, Field::Value(value) if i64::from(value) != i64::from(account.subaccount))
    {
        return Err(KalshiHttpError::Parse("order subaccount mismatch".into()));
    }

    if account.subaccount != 0 && !matches!(order.subaccount_number, Field::Value(_)) {
        return Err(KalshiHttpError::Parse(
            "missing order subaccount identity".into(),
        ));
    }

    let Field::Value(shard) = order.exchange_index else {
        return Err(KalshiHttpError::Parse(
            "missing order shard identity".into(),
        ));
    };

    if i64::from(shard) == i64::from(account.exchange_index) {
        Ok(true)
    } else if archived {
        Ok(false)
    } else {
        Err(KalshiHttpError::Parse("live order shard mismatch".into()))
    }
}

fn validate_fill_scope(
    fill: &Fill,
    account: &AccountQuery,
    archived: bool,
) -> Result<bool, KalshiHttpError> {
    if fill.fill_id.is_empty()
        || VenueOrderId::new_checked(&fill.order_id).is_err()
        || fill.trade_id.is_empty()
    {
        return Err(KalshiHttpError::Parse("missing fill identity".into()));
    }

    if matches!(fill.subaccount_number, Field::Value(value) if i64::from(value) != i64::from(account.subaccount))
    {
        return Err(KalshiHttpError::Parse("fill subaccount mismatch".into()));
    }

    if account.subaccount != 0 && !matches!(fill.subaccount_number, Field::Value(_)) {
        return Err(KalshiHttpError::Parse(
            "missing fill subaccount identity".into(),
        ));
    }

    if i64::from(fill.exchange_index) == i64::from(account.exchange_index) {
        Ok(true)
    } else if archived {
        Ok(false)
    } else {
        Err(KalshiHttpError::Parse("live fill shard mismatch".into()))
    }
}

pub(super) fn timestamp(value: &Field<jiff::Timestamp>) -> Result<UnixNanos, KalshiHttpError> {
    let Field::Value(value) = value else {
        return Err(KalshiHttpError::Parse("missing execution timestamp".into()));
    };

    let timestamp = try_datetime_to_unix_nanos(*value)
        .map_err(|_| KalshiHttpError::Parse("invalid execution timestamp".into()))?;

    if timestamp == UnixNanos::default() {
        return Err(KalshiHttpError::Parse("invalid execution timestamp".into()));
    }

    Ok(timestamp)
}

pub(super) async fn load_definition(
    http: &KalshiHttpClient,
    ticker: &str,
    ts_init: UnixNanos,
) -> anyhow::Result<BinaryOption> {
    let market = crate::providers::KalshiInstrumentProvider::load_market(http, ticker).await?;
    anyhow::ensure!(
        market.ticker == ticker,
        "requested market identity mismatch"
    );

    load_market_definition(http, &market, ts_init).await
}

pub(super) async fn load_market_definition(
    http: &KalshiHttpClient,
    market: &Market,
    ts_init: UnixNanos,
) -> anyhow::Result<BinaryOption> {
    let event = http
        .get_event(
            &market.event_ticker,
            &crate::http::query::EventQuery {
                exclude_markets: Some(true),
                ..Default::default()
            },
        )
        .await?
        .event;

    let series = http.get_series(&event.series_ticker).await?.series;
    crate::providers::KalshiInstrumentProvider::parse(market, &event, &series, ts_init)
}

pub(crate) fn validate_definition(
    instrument: &BinaryOption,
    exchange_index: u32,
) -> anyhow::Result<()> {
    let shard = instrument
        .info
        .as_ref()
        .and_then(|info| info.get("market"))
        .and_then(|market| market.get("exchange_index"))
        .and_then(serde_json::Value::as_u64);
    anyhow::ensure!(
        shard == Some(u64::from(exchange_index)),
        "report instrument shard mismatch"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;

    #[rstest]
    #[case(Field::Value(7), None)]
    #[case(Field::Value(0), Some("subaccount mismatch"))]
    #[case(Field::Value(-1), Some("subaccount mismatch"))]
    #[case(Field::Missing, Some("missing"))]
    #[case(Field::Null, Some("missing"))]
    fn numbered_records_require_matching_account(
        #[case] identity: Field<i32>,
        #[case] error: Option<&str>,
    ) {
        let f: serde_json::Value =
            serde_json::from_str(include_str!("../../test_data/rest_responses.json")).unwrap();
        let mut order: Order = serde_json::from_value(f["order"]["order"].clone()).unwrap();
        let mut fill: Fill = serde_json::from_value(f["fills"]["fills"][0].clone()).unwrap();
        order.subaccount_number = identity.clone();
        fill.subaccount_number = identity;

        let account = AccountQuery {
            subaccount: 7,
            exchange_index: 3,
        };

        for (kind, result) in [
            ("order", validate_order_scope(&order, &account, false)),
            ("fill", validate_fill_scope(&fill, &account, false)),
        ] {
            match error {
                None => assert!(result.unwrap()),
                Some("missing") => assert_eq!(
                    result.unwrap_err().to_string(),
                    format!("parse error: missing {kind} subaccount identity")
                ),
                Some(_) => assert_eq!(
                    result.unwrap_err().to_string(),
                    format!("parse error: {kind} subaccount mismatch")
                ),
            }
        }
    }

    fn fill_fixture() -> Fill {
        let fixtures: serde_json::Value =
            serde_json::from_str(include_str!("../../test_data/rest_responses.json")).unwrap();
        serde_json::from_value(fixtures["fills"]["fills"][0].clone()).unwrap()
    }

    #[rstest]
    fn selected_invalid_trade_identity_retains_conflict() {
        let first = fill_fixture();
        let start = timestamp(&first.created_time).unwrap();
        let end = UnixNanos::from(start.as_u64() + 2);
        let account = AccountQuery {
            subaccount: 0,
            exchange_index: first.exchange_index.try_into().unwrap(),
        };
        let mut last = first.clone();
        last.fill_id = "last-fill".into();
        last.trade_id.clone_from(&last.fill_id);
        last.created_time =
            Field::Value(jiff::Timestamp::from_nanosecond(i128::from(end.as_u64())).unwrap());
        let long = "x".repeat(37);
        for (fill_id, trade_id) in [(&*long, &*long), ("different-fill", "different-trade")] {
            let mut invalid = last.clone();
            invalid.fill_id = fill_id.into();
            invalid.trade_id = trade_id.into();
            let registry = FillRegistry::shared();
            let mut index = FillIndex::default();
            let error = index
                .admit(
                    vec![first.clone(), invalid, last.clone()],
                    &account,
                    &FillsQuery::default(),
                    (Some(start), end),
                    false,
                    None,
                    |_| {},
                    Some(&registry),
                )
                .unwrap_err();
            assert_eq!(error.to_string(), "parse error: fill identity conflict");
            let registry = registry.lock().unwrap();
            assert!(registry.has_identity_conflict());
            assert_eq!(registry.rest_rows().len(), 2);
            assert_eq!(
                registry.rest_rows()[&TradeId::from(first.trade_id.as_str())].ts_event,
                start
            );
            assert_eq!(
                registry.rest_rows()[&TradeId::from(last.trade_id.as_str())].ts_event,
                end
            );
            assert_eq!(registry.obligation_floor(), Some(start));
            assert_eq!(index.rows.len(), 2);
            assert_eq!(index.by_order[&first.order_id], [0, 1]);
            assert!(index.selected(fill_id).is_none());
        }
    }

    #[rstest]
    fn excluded_recovery_fills_are_comparison_only() {
        use super::super::fill_registry::FillNotice;

        let selected = fill_fixture();
        let ts = timestamp(&selected.created_time).unwrap();
        let floor = UnixNanos::from(ts.as_u64() + 1);
        let trade = TradeId::from(selected.trade_id.as_str());
        let venue = VenueOrderId::from(selected.order_id.as_str());
        let instrument = crate::common::parse::parse_instrument_id(&selected.ticker).unwrap();
        let account = AccountQuery {
            subaccount: 0,
            exchange_index: selected.exchange_index.try_into().unwrap(),
        };
        let registry = FillRegistry::shared();
        let version = registry
            .lock()
            .unwrap()
            .record_ws_notice(
                trade,
                FillNotice {
                    instrument: Some(instrument),
                    order: Some(venue),
                    conflicting_order: None,
                    disputed_order: None,
                    ticker: selected.ticker.clone(),
                    ts_event: floor,
                    sequence: 1,
                    version: 0,
                    malformed_order: false,
                    contributed: None,
                },
            )
            .unwrap()
            .unwrap();
        let mut wrong = selected.clone();
        wrong.order_id = "order-b".into();
        let scoped = FillsQuery {
            order_id: Some(selected.order_id.clone()),
            ..Default::default()
        };
        let unscoped = FillsQuery::default();
        let mut malformed = wrong.clone();
        malformed.fill_id = "x".repeat(37);
        malformed.trade_id.clone_from(&malformed.fill_id);
        let mut unequal = wrong.clone();
        unequal.fill_id = "unselected-fill".into();
        unequal.trade_id = "unselected-trade".into();
        let admit = |index: &mut FillIndex, page, query, bounds| {
            index.admit(
                page,
                &account,
                query,
                bounds,
                false,
                None,
                |_| {},
                Some(&registry),
            )
        };
        for (query, bounds) in [(&scoped, (None, ts)), (&unscoped, (Some(floor), floor))] {
            let mut index = FillIndex::default();
            admit(
                &mut index,
                vec![malformed.clone(), unequal.clone(), wrong.clone()],
                query,
                bounds,
            )
            .unwrap();
            assert!(index.rows.is_empty());
            assert!(index.by_order.is_empty());
            assert!(index.selected(&wrong.fill_id).is_none());
            let registry = registry.lock().unwrap();
            assert!(registry.rest_rows().is_empty());
            assert!(!registry.has_identity_conflict());
            let notice = &registry.notices()[&trade];
            assert_eq!(
                (notice.version, notice.sequence, notice.ts_event),
                (version, 1, floor)
            );
            assert_eq!(notice.order, Some(venue));
            assert_eq!(notice.instrument, Some(instrument));
            assert_eq!(notice.ticker, selected.ticker);
            assert_eq!(notice.conflicting_order, None);
            assert_eq!(notice.disputed_order, None);
            assert_eq!(registry.obligation_floor(), Some(floor));
        }

        for excluded_first in [true, false] {
            let mut index = FillIndex::default();
            let selected_page = (&selected, &unscoped);
            let excluded_page = (&wrong, &scoped);
            let (first, second) = if excluded_first {
                (excluded_page, selected_page)
            } else {
                (selected_page, excluded_page)
            };
            admit(&mut index, vec![first.0.clone()], first.1, (None, ts)).unwrap();
            let error =
                admit(&mut index, vec![second.0.clone()], second.1, (None, ts)).unwrap_err();
            assert_eq!(
                error.to_string(),
                "parse error: conflicting execution record"
            );
            assert_eq!(
                index.selected(&selected.fill_id),
                (!excluded_first).then_some(&selected)
            );
            let registry = registry.lock().unwrap();
            assert!(!registry.has_identity_conflict());
            assert_eq!(registry.notices()[&trade].disputed_order, None);
        }
    }

    #[test]
    fn conflicting_fill_duplicates_straddle_selection_in_both_arrival_orders() {
        let selected = fill_fixture();
        let start = timestamp(&selected.created_time).unwrap();
        let mut excluded = selected.clone();
        excluded.created_time =
            Field::Value(jiff::Timestamp::from_nanosecond(i128::from(start.as_u64() - 1)).unwrap());
        for pages in [[&selected, &excluded], [&excluded, &selected]] {
            let mut intake = Vec::new();
            let mut index = FillIndex::default();
            let mut admit = |fill: &Fill, archived| {
                let account = AccountQuery {
                    exchange_index: fill.exchange_index.try_into().unwrap(),
                    subaccount: 0,
                };
                index.admit(
                    vec![fill.clone()],
                    &account,
                    &FillsQuery::default(),
                    (Some(start), start),
                    archived,
                    None,
                    |page| intake.extend(page.iter().map(|(_, ts)| *ts)),
                    None,
                )
            };
            admit(pages[0], false).unwrap();
            let error = admit(pages[1], true).unwrap_err();
            assert!(error.to_string().contains("conflicting execution record"));
            assert_eq!(intake, [start]);
        }
    }

    #[rstest]
    fn archived_foreign_shard_does_not_enter_intake() {
        use std::sync::atomic::{AtomicBool, Ordering};

        use nautilus_model::identifiers::TradeId;

        let local = fill_fixture();
        let mut foreign = local.clone();
        foreign.exchange_index = local.exchange_index + 1;
        foreign.fill_id = "fill-u".into();
        foreign.trade_id = "fill-u".into();
        foreign.order_id = "order-b".into();
        let account = AccountQuery {
            subaccount: 0,
            exchange_index: u32::try_from(local.exchange_index).unwrap(),
        };
        let registry = FillRegistry::shared();
        let ts = timestamp(&local.created_time).unwrap();
        let earlier = UnixNanos::from(ts.as_u64() - 1);
        registry.lock().unwrap().retain_rest(
            "earlier-fill",
            "earlier-fill",
            &local.ticker,
            "earlier-order",
            earlier,
            None,
        );
        let ready = AtomicBool::new(true);
        let retain = |rows: &[Fill], archived| -> Result<(), KalshiHttpError> {
            let mut registry = registry.lock().unwrap();
            FillIndex::default().admit(
                rows.to_vec(),
                &account,
                &FillsQuery::default(),
                (None, UnixNanos::from(u64::MAX)),
                archived,
                None,
                |page| {
                    for (fill, ts) in page {
                        use super::super::retain_report_evidence;
                        retain_report_evidence(&mut registry, &ready, fill, *ts, true);
                    }
                },
                None,
            )
        };
        retain(&[foreign.clone(), local.clone()], true).unwrap();

        let guard = registry.lock().unwrap();
        assert!(guard.rest_rows().contains_key(&TradeId::from("fill-a")));
        assert!(!guard.rest_rows().contains_key(&TradeId::from("fill-u")));
        assert!(!guard.has_identity_conflict());
        assert_eq!(guard.obligation_floor(), Some(earlier));
        drop(guard);
        assert!(
            !ready.load(Ordering::Acquire),
            "new local debt revokes ready"
        );

        ready.store(true, Ordering::Release);
        retain(&[local], true).unwrap();
        assert!(
            !ready.load(Ordering::Acquire),
            "pending intake does not prove prior delivery"
        );

        let error = retain(&[foreign], false).unwrap_err();
        assert!(error.to_string().contains("live fill shard mismatch"));
        assert!(!ready.load(Ordering::Acquire));
        assert!(
            !registry
                .lock()
                .unwrap()
                .rest_rows()
                .contains_key(&TradeId::from("fill-u"))
        );
    }
}

#[cfg(test)]
mod position_scope_tests {
    use super::*;

    #[tokio::test]
    async fn scoped_pagination_keeps_the_raw_page_termination_signal() {
        let ids = [
            InstrumentId::from("KXBTC15M-26DEC131545.KALSHI"),
            InstrumentId::from("KXETH15M-26DEC131545.KALSHI"),
        ];
        let fixture: serde_json::Value =
            serde_json::from_str(include_str!("../../test_data/rest_responses.json")).unwrap();
        let mut source: PositionsResponse =
            serde_json::from_value(fixture["positions"].clone()).unwrap();
        source.market_positions[0].ticker = "KXBTC15M-26DEC131530".to_string();
        source.event_positions.clear();
        source.cursor = Field::Value("next".to_string());
        let mut selected = source.market_positions[0].clone();
        selected.ticker = ids[1].symbol.to_string();
        let mut seen = Vec::new();
        let mut collected = HashMap::new();
        collect_pages(
            2,
            &mut collected,
            |row: &MarketPosition| row.ticker.clone(),
            |cursor| {
                seen.push(cursor.clone());
                let page = if cursor.is_none() {
                    position_page(source.clone(), &ids)
                } else {
                    position_page(
                        PositionsResponse {
                            market_positions: vec![selected.clone()],
                            event_positions: Vec::new(),
                            cursor: Field::Value(String::new()),
                        },
                        &ids,
                    )
                };
                std::future::ready(Ok(page))
            },
        )
        .await
        .unwrap();
        assert_eq!(seen, [None, Some("next".to_string())]);
        assert_eq!(collected.into_values().collect::<Vec<_>>(), [selected]);
    }
}
