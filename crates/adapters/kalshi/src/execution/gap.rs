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

use std::collections::{BTreeMap, HashMap, HashSet};

use anyhow::Context;
use nautilus_common::live::dst::time::{Duration, Instant};
use nautilus_core::UnixNanos;
use nautilus_model::{
    enums::OrderSide,
    identifiers::{InstrumentId, VenueOrderId},
    reports::FillReport,
};
use rust_decimal::Decimal;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Coverage {
    pub(super) through: UnixNanos,
    pub(super) filled: Decimal,
}

impl Coverage {
    pub(super) fn covers(self, required: Self) -> bool {
        self.through >= required.through && self.filled >= required.filled
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub(super) enum GapReason {
    MissingOrder,
    OrderBehind,
    MissingFills,
    MissingSettlementCounts,
}

impl GapReason {
    pub(super) fn description(self) -> &'static str {
        match self {
            Self::MissingOrder => "missing order report",
            Self::OrderBehind => "order report does not cover fill timestamp or cumulative count",
            Self::MissingFills => "missing fill evidence",
            Self::MissingSettlementCounts => "missing settlement contract counts",
        }
    }
}

#[derive(Clone)]
pub(super) struct FillGap {
    pub(super) venue_order_id: VenueOrderId,
    pub(super) instrument_id: InstrumentId,
    pub(super) reported: Option<Coverage>,
    pub(super) reason: GapReason,
    pub(super) retry_from: UnixNanos,
    pub(super) required: Coverage,
    pub(super) fills: Vec<FillReport>,
    pub(super) quantity: Decimal,
    // The order count can make a position difference retryable, but cannot supply a fill
    pub(super) missing_qty: Decimal,
}

impl FillGap {
    fn key(&self) -> (VenueOrderId, GapReason, Decimal) {
        // A later cumulative count can coexist with an earlier unresolved shortfall
        let count = if self.reason == GapReason::MissingFills {
            self.required.filled
        } else {
            Decimal::ZERO
        };
        (self.venue_order_id, self.reason, count)
    }

    pub(super) fn shortfall_side(&self) -> Option<OrderSide> {
        if self.missing_qty.is_zero() {
            None
        } else if self.missing_qty.is_sign_negative() {
            Some(OrderSide::Sell)
        } else {
            Some(OrderSide::Buy)
        }
    }
}

pub(super) fn check_fill_evidence(
    previous: &FillReport,
    current: &FillReport,
) -> anyhow::Result<()> {
    anyhow::ensure!(
        previous.venue_order_id == current.venue_order_id
            && previous.instrument_id == current.instrument_id
            && previous.account_id == current.account_id
            && previous.order_side == current.order_side
            && previous.ts_event == current.ts_event
            && previous.last_qty == current.last_qty
            && previous.last_px == current.last_px
            && previous.commission == current.commission
            && previous.liquidity_side == current.liquidity_side,
        "deferred REST fill conflicts with current evidence"
    );
    Ok(())
}

pub(super) type PositionGaps = HashMap<InstrumentId, PositionGap>;

#[derive(Default)]
pub(super) struct PositionGap {
    pub(super) fills: BTreeMap<UnixNanos, Vec<Decimal>>,
    shortfalls: Vec<(UnixNanos, Decimal)>,
}

pub(super) fn position_gaps(
    gaps: &[FillGap],
    filled_through: impl Fn(VenueOrderId, UnixNanos) -> Decimal,
    in_filled_qty: impl Fn(&FillReport) -> bool,
) -> anyhow::Result<PositionGaps> {
    let mut positions = PositionGaps::new();
    let mut seen = HashSet::new();
    let mut observed: HashMap<_, Vec<_>> = HashMap::new();

    for gap in gaps {
        let position = positions.entry(gap.instrument_id).or_default();

        for fill in &gap.fills {
            if seen.insert(fill.trade_id) {
                let qty = fill.last_qty.as_decimal();
                let signed = if fill.order_side == OrderSide::Buy {
                    qty
                } else {
                    -qty
                };
                position
                    .fills
                    .entry(fill.ts_event)
                    .or_default()
                    .push(signed);

                if !in_filled_qty(fill) {
                    observed
                        .entry(gap.venue_order_id)
                        .or_default()
                        .push((fill.ts_event, qty));
                }
            }
        }
    }

    let mut shortfalls: Vec<_> = gaps
        .iter()
        .filter(|gap| !gap.missing_qty.is_zero())
        .collect();
    shortfalls.sort_unstable_by_key(|gap| (gap.retry_from, gap.required.through));
    let mut remaining_by_order = HashMap::new();

    for gap in shortfalls {
        // A trade observed after the shortage was recorded can cover part of that
        // order's old cumulative count. Count it only as whole-fill evidence.
        let filled = observed
            .get(&gap.venue_order_id)
            .into_iter()
            .flatten()
            .filter(|(ts, _)| *ts <= gap.required.through)
            .try_fold(
                filled_through(gap.venue_order_id, gap.required.through),
                |sum, (_, qty)| {
                    sum.checked_add(*qty)
                        .context("deferred order count overflow")
                },
            )?;
        let remaining = (gap.required.filled - filled)
            .max(Decimal::ZERO)
            .min(gap.missing_qty.abs());
        let previous = remaining_by_order
            .entry(gap.venue_order_id)
            .or_insert(Decimal::ZERO);
        let additional = (remaining - *previous).max(Decimal::ZERO);
        *previous = (*previous).max(remaining);
        let signed = if gap.missing_qty.is_sign_negative() {
            -additional
        } else {
            additional
        };
        positions
            .entry(gap.instrument_id)
            .or_default()
            .shortfalls
            .push((gap.retry_from, signed));
    }

    Ok(positions)
}

pub(super) fn explains_position(
    gaps: &PositionGaps,
    id: InstrumentId,
    difference: Decimal,
    through: UnixNanos,
) -> anyhow::Result<bool> {
    let Some(gap) = gaps.get(&id) else {
        return Ok(false);
    };
    let (minimum, maximum) = signed_bounds(
        gap.shortfalls
            .iter()
            .filter_map(|&(when, qty)| (when <= through).then_some(qty)),
    )?;
    let lower = difference
        .checked_sub(maximum)
        .context("deferred position delta overflow")?;
    let upper = difference
        .checked_sub(minimum)
        .context("deferred position delta overflow")?;
    let mut prefix = Decimal::ZERO;

    if (lower..=upper).contains(&prefix) {
        return Ok(true);
    }

    for (_, deltas) in gap.fills.range(..=through) {
        let before = prefix;
        prefix = deltas.iter().try_fold(prefix, |sum, delta| {
            sum.checked_add(*delta)
                .context("deferred position delta overflow")
        })?;

        if (lower..=upper).contains(&prefix) {
            return Ok(true);
        }

        if deltas.len() > 1 {
            // A position read can include part of a tied group, but each observed
            // trade must count whole. Only the unseen shortfall supplies a range.
            let lower = lower
                .checked_sub(before)
                .context("deferred position delta overflow")?;
            let upper = upper
                .checked_sub(before)
                .context("deferred position delta overflow")?;

            if has_whole_fill_sum(deltas, lower, upper)? {
                return Ok(true);
            }
        }
    }

    Ok(false)
}

fn signed_bounds(mut deltas: impl Iterator<Item = Decimal>) -> anyhow::Result<(Decimal, Decimal)> {
    deltas.try_fold((Decimal::ZERO, Decimal::ZERO), |(min, max), delta| {
        let bounds = if delta < Decimal::ZERO {
            min.checked_add(delta).map(|min| (min, max))
        } else {
            max.checked_add(delta).map(|max| (min, max))
        };
        bounds.context("deferred position delta overflow")
    })
}

fn has_whole_fill_sum(deltas: &[Decimal], lower: Decimal, upper: Decimal) -> anyhow::Result<bool> {
    let (min, max) = signed_bounds(deltas.iter().copied())?;

    if upper < min || lower > max {
        return Ok(false);
    }

    // Including a sell is equivalent to starting with it included and omitting
    // its magnitude. From either extreme all steps have the same sign.
    let lower = lower.max(min);
    let upper = upper.min(max);

    if lower == min || upper == max {
        return Ok(true);
    }

    let distance = |from: Decimal, to: Decimal| {
        to.checked_sub(from)
            .context("deferred position delta overflow")
    };
    let (start, end) = if distance(min, lower)? <= distance(upper, max)? {
        (distance(min, lower)?, distance(min, upper)?)
    } else {
        (distance(upper, max)?, distance(lower, max)?)
    };
    let mut sums = HashSet::from([Decimal::ZERO]);
    let mut next = Vec::new();

    for qty in deltas.iter().map(Decimal::abs) {
        if qty > end {
            continue;
        }

        let remaining = end - qty;

        for &sum in sums.iter().filter(|&&sum| sum <= remaining) {
            let sum = sum + qty;

            if sum >= start {
                return Ok(true);
            }

            next.push(sum);
        }

        sums.extend(next.drain(..));
    }

    Ok(false)
}

/// Returns the fills present in every whole-fill match, or `None` if there is no match.
pub(super) fn confirmed_fills(
    quantities: impl DoubleEndedIterator<Item = Decimal> + ExactSizeIterator + Clone,
    total: Decimal,
    covered: Decimal,
) -> Option<Vec<bool>> {
    // Searching for the smaller side also handles nearly covered groups efficiently.
    let uncovered = total - covered;
    let find_uncovered = uncovered < covered;
    let target = covered.min(uncovered);
    let mut confirmed = vec![find_uncovered; quantities.len()];

    // Store the shortest prefix that reaches each sum. A longer prefix can
    // reach the same sum by leaving out the extra fills.
    let mut prefixes = HashMap::from([(Decimal::ZERO, 0)]);
    let mut next = Vec::new();

    for (index, qty) in quantities.clone().enumerate() {
        if qty > target {
            continue;
        }
        let remaining = target - qty;
        next.extend(
            prefixes
                .keys()
                .filter(|&&sum| sum <= remaining)
                .map(|&sum| sum + qty),
        );

        for sum in next.drain(..) {
            prefixes.entry(sum).or_insert(index + 1);
        }
    }
    prefixes.get(&target)?;

    // Walk back from the target through every feasible choice. When searching
    // the uncovered side, a fill is confirmed if that side can never include it.
    let mut remainders = HashSet::from([target]);
    let mut prior = HashSet::new();

    for (index, qty) in quantities.enumerate().rev() {
        if qty > target {
            continue;
        }
        let reachable = |sum| prefixes.get(&sum).is_some_and(|&len| len <= index);
        let mut can_include = false;
        let mut can_omit = false;

        for sum in remainders.drain() {
            if reachable(sum) {
                prior.insert(sum);
                can_omit = true;
            }

            if sum >= qty && reachable(sum - qty) {
                prior.insert(sum - qty);
                can_include = true;
            }
        }
        confirmed[index] = if find_uncovered {
            !can_include
        } else {
            !can_omit
        };
        std::mem::swap(&mut remainders, &mut prior);
    }
    Some(confirmed)
}

const GAP_TIMEOUT: Duration = Duration::from_secs(10);

/// Stores order coverage bounds and observation times for diagnostics only.
type GapObservations = HashMap<(VenueOrderId, GapReason), Vec<(Coverage, Instant)>>;

#[derive(Default)]
pub(super) struct GapAges {
    observations: GapObservations,
    pending: HashMap<(VenueOrderId, GapReason, Decimal), FillGap>,
}

impl GapAges {
    pub(super) fn pending(&self) -> impl Iterator<Item = &FillGap> {
        self.pending.values()
    }

    pub(super) fn remember(&mut self, gaps: Vec<FillGap>) -> anyhow::Result<()> {
        let mut instruments = HashMap::new();
        let mut sides = HashMap::new();
        let mut trades = HashMap::new();

        for gap in self.pending().chain(&gaps) {
            let id = gap.venue_order_id;
            anyhow::ensure!(
                *instruments.entry(id).or_insert(gap.instrument_id) == gap.instrument_id,
                "deferred fills disagree on the instrument for {id}"
            );

            for side in gap
                .shortfall_side()
                .into_iter()
                .chain(gap.fills.iter().map(|fill| fill.order_side))
            {
                anyhow::ensure!(
                    *sides.entry(id).or_insert(side) == side,
                    "deferred fills disagree on the side for {id}"
                );
            }

            for fill in &gap.fills {
                if let Some(previous) = trades.insert(fill.trade_id, fill) {
                    check_fill_evidence(previous, fill)?;
                }
            }
        }

        for mut gap in gaps {
            let key = gap.key();
            if let Some(previous) = self.pending.remove(&key) {
                if gap.reason == GapReason::MissingFills {
                    if previous.required.through <= gap.required.through {
                        gap.required = previous.required;
                        gap.missing_qty = previous.missing_qty;
                    }
                } else {
                    gap.required.through = gap.required.through.max(previous.required.through);
                    gap.required.filled = gap.required.filled.max(previous.required.filled);
                }

                gap.retry_from = gap.retry_from.min(previous.retry_from);
                let seen: HashSet<_> = gap.fills.iter().map(|fill| fill.trade_id).collect();
                gap.fills.extend(
                    previous
                        .fills
                        .into_iter()
                        .filter(|fill| !seen.contains(&fill.trade_id)),
                );
            }
            self.pending.insert(key, gap);
        }
        Ok(())
    }

    pub(super) fn unresolved(
        &self,
        reported: &HashMap<VenueOrderId, Coverage>,
        filled_through: impl Fn(VenueOrderId, UnixNanos) -> Decimal,
        mut fill_covered: impl FnMut(&FillReport) -> anyhow::Result<bool>,
    ) -> anyhow::Result<Vec<FillGap>> {
        let mut unresolved = Vec::new();

        for gap in self.pending.values() {
            let mut gap = gap.clone();
            gap.reported = reported.get(&gap.venue_order_id).copied();
            if gap
                .reported
                .is_some_and(|evidence| evidence.covers(gap.required))
                && filled_through(gap.venue_order_id, gap.required.through) >= gap.required.filled
            {
                gap.missing_qty = Decimal::ZERO;
            }
            let mut fills = Vec::new();
            for fill in gap.fills {
                if !fill_covered(&fill)? {
                    fills.push(fill);
                }
            }
            gap.fills = fills;
            if !gap.fills.is_empty() || !gap.missing_qty.is_zero() {
                unresolved.push(gap);
            }
        }
        unresolved.sort_by_key(FillGap::key);
        Ok(unresolved)
    }

    pub(super) fn observe(&mut self, gaps: &[FillGap], now: Instant) {
        for gap in gaps {
            let latest = gap.required;
            let (first, expired) =
                self.observe_order((gap.venue_order_id, gap.reason), latest, now);
            let reason = gap.reason.description();

            if let Some((required, duration)) = expired {
                log::error!(
                    "Kalshi REST order {} recovery gap persists after {duration:?} ({reason}): reported {:?}, needs {:?}",
                    gap.venue_order_id,
                    gap.reported,
                    required,
                );
            } else if first {
                log::warn!(
                    "Kalshi REST order {} recovery gap ({reason}): reported {:?}, needs {:?}",
                    gap.venue_order_id,
                    gap.reported,
                    latest,
                );
            }
        }
    }

    pub(super) fn commit(
        &mut self,
        reported: &HashMap<VenueOrderId, Coverage>,
        gaps: Vec<FillGap>,
    ) {
        self.pending = gaps.into_iter().map(|gap| (gap.key(), gap)).collect();
        self.clear_covered(reported);
        self.observations.retain(|key, _| {
            self.pending
                .keys()
                .any(|(id, reason, _)| (*id, *reason) == *key)
        });
    }

    fn clear_covered(&mut self, reported: &HashMap<VenueOrderId, Coverage>) {
        self.observations.retain(|key, observations| {
            // A cumulative count can clear a diagnostic bound only after its specific fills clear
            if self.pending.values().all(|gap| {
                (gap.venue_order_id, gap.reason) != *key
                    || gap.fills.is_empty() && gap.missing_qty.is_zero()
            }) && let Some(evidence) = reported.get(&key.0)
            {
                observations.retain(|(required, _)| !evidence.covers(*required));
            }
            !observations.is_empty()
        });
    }

    fn observe_order(
        &mut self,
        key: (VenueOrderId, GapReason),
        current: Coverage,
        now: Instant,
    ) -> (bool, Option<(Coverage, Duration)>) {
        let observations = self.observations.entry(key).or_default();
        let first = observations.is_empty();
        if !observations.iter().any(|(seen, _)| *seen == current) {
            observations.push((current, now));
        }
        let expired = observations
            .iter()
            .map(|(required, since)| (*required, now.duration_since(*since)))
            .filter(|(required, duration)| *duration >= GAP_TIMEOUT && current.covers(*required))
            .max_by_key(|(required, _)| (required.through, required.filled));
        if let Some((required, _)) = expired {
            // The furthest expired bound also proves all earlier expired bounds it covers.
            observations.retain(|(other, seen)| {
                *other == required
                    || now.duration_since(*seen) < GAP_TIMEOUT
                    || !required.covers(*other)
            });
        }
        (first, expired)
    }
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;

    #[rstest]
    #[case::market_conflict("B.KALSHI", OrderSide::Buy, false)]
    #[case::side_conflict("A.KALSHI", OrderSide::Sell, false)]
    #[case::same_market_and_side("A.KALSHI", OrderSide::Buy, true)]
    fn retained_fills_require_consistent_order_identity(
        #[case] market: &str,
        #[case] side: OrderSide,
        #[case] consistent: bool,
    ) {
        use nautilus_model::{
            enums::LiquiditySide,
            identifiers::{AccountId, TradeId},
            types::{Currency, Money, Price, Quantity},
        };

        let first_market = InstrumentId::from("A.KALSHI");
        let order_id = VenueOrderId::from("order-a");
        let half = Decimal::new(50, 2);
        let make_gap = |instrument_id, order_side, trade_id, through| FillGap {
            venue_order_id: order_id,
            instrument_id,
            reported: None,
            reason: GapReason::MissingOrder,
            retry_from: through,
            required: Coverage {
                through,
                filled: half,
            },
            fills: vec![FillReport::new(
                AccountId::from("KALSHI-001"),
                instrument_id,
                order_id,
                TradeId::from(trade_id),
                order_side,
                Quantity::from("0.50"),
                Price::from("0.60"),
                Money::from_decimal_exact(Decimal::ZERO, Currency::USD()).unwrap(),
                LiquiditySide::Maker,
                None,
                None,
                through,
                through,
                None,
            )],
            quantity: half,
            missing_qty: Decimal::ZERO,
        };

        let mut ages = GapAges::default();
        let first = make_gap(first_market, OrderSide::Buy, "first", 1.into());
        let next = make_gap(InstrumentId::from(market), side, "second", 2.into());
        ages.remember(vec![first.clone()]).unwrap();
        assert_eq!(ages.remember(vec![next]).is_ok(), consistent);
        ages.remember(vec![first]).unwrap();

        let gaps = ages
            .unresolved(&HashMap::new(), |_, _| Decimal::ZERO, |_| Ok(false))
            .unwrap();
        assert_eq!(gaps.len(), 1);
        assert_eq!(gaps[0].fills.len(), if consistent { 2 } else { 1 });
        let positions = position_gaps(&gaps, |_, _| Decimal::ZERO, |_| false).unwrap();
        assert_eq!(positions.len(), 1);
        assert!(explains_position(&positions, first_market, half, 1.into()).unwrap());
        assert_eq!(
            explains_position(&positions, first_market, Decimal::ONE, 2.into()).unwrap(),
            consistent
        );
    }

    #[rstest]
    fn test_issue_249_position_difference_requires_whole_fills_at_the_boundary() {
        let id = InstrumentId::from("TEST.KALSHI");
        let gaps = HashMap::from([(
            id,
            PositionGap {
                fills: BTreeMap::from([
                    (1.into(), vec![Decimal::ONE]),
                    (
                        2.into(),
                        vec![Decimal::TWO, Decimal::new(-3, 0), Decimal::new(4, 0)],
                    ),
                ]),
                ..PositionGap::default()
            },
        )]);

        // The earlier group plus the sell and the larger buy in the tied group.
        assert!(explains_position(&gaps, id, Decimal::TWO, 2.into()).unwrap());
        assert!(!explains_position(&gaps, id, Decimal::TWO, 1.into()).unwrap());
        assert!(!explains_position(&gaps, id, Decimal::new(6, 0), 2.into()).unwrap());
    }

    #[rstest]
    fn position_shortfall_excludes_already_observed_trades_for_the_same_order() {
        use nautilus_model::{
            enums::LiquiditySide,
            identifiers::{AccountId, TradeId},
            types::{Currency, Money, Price, Quantity},
        };

        let id = InstrumentId::from("TEST.KALSHI");
        let order_id = VenueOrderId::from("order-a");
        let when = UnixNanos::from(2);
        let fill = FillReport::new(
            AccountId::from("KALSHI-001"),
            id,
            order_id,
            TradeId::from("fill-a"),
            OrderSide::Buy,
            Quantity::from("0.25"),
            Price::from("0.60"),
            Money::from_decimal_exact(Decimal::ZERO, Currency::USD()).unwrap(),
            LiquiditySide::Maker,
            None,
            None,
            when,
            when,
            None,
        );
        let observed = FillGap {
            venue_order_id: order_id,
            instrument_id: id,
            reported: None,
            reason: GapReason::MissingOrder,
            retry_from: when,
            required: Coverage {
                through: when,
                filled: Decimal::new(25, 2),
            },
            fills: vec![fill],
            quantity: Decimal::new(25, 2),
            missing_qty: Decimal::ZERO,
        };
        let shortage = FillGap {
            required: Coverage {
                through: when,
                filled: Decimal::new(50, 2),
            },
            reason: GapReason::MissingFills,
            fills: Vec::new(),
            quantity: Decimal::ZERO,
            missing_qty: Decimal::new(50, 2),
            ..observed
        };

        for already_counted in [false, true] {
            let filled = if already_counted {
                Decimal::new(25, 2)
            } else {
                Decimal::ZERO
            };
            let gaps = position_gaps(
                &[observed.clone(), observed.clone(), shortage.clone()],
                |_, _| filled,
                |_| already_counted,
            )
            .unwrap();

            assert!(explains_position(&gaps, id, Decimal::new(50, 2), when).unwrap());
            assert!(!explains_position(&gaps, id, Decimal::new(75, 2), when).unwrap());
            assert!(!explains_position(&gaps, id, Decimal::new(50, 2), 1.into()).unwrap());
        }
    }

    #[rstest]
    #[case(&[2, 5, 3], 5, Some(vec![false; 3]))]
    #[case(&[2, 5, 3], 4, None)]
    #[case(&[2, 2], 2, Some(vec![false; 2]))]
    #[case(&[3, 1, 1], 4, Some(vec![true, false, false]))]
    #[case(&[1, 3, 3, 5], 4, Some(vec![true, false, false, false]))]
    #[case(&[2, 2, 2], 3, None)]
    #[case(&[2, 2], 1, None)]
    #[case(&[2, 5, 3], 2, Some(vec![true, false, false]))]
    #[case(&[2, 6, 3], 5, Some(vec![true, false, true]))]
    #[case(&[2, 6, 3], 6, Some(vec![false, true, false]))]
    fn test_issue_249_tied_order_fills_confirm_only_fills_common_to_all_matches(
        #[case] lots: &[i64],
        #[case] covered: i64,
        #[case] expected: Option<Vec<bool>>,
    ) {
        // Use fractional contracts to verify the matching keeps fixed-point precision.
        let quantities = lots.iter().map(|&qty| Decimal::new(qty, 2));
        let total = quantities.clone().sum();
        assert_eq!(
            confirmed_fills(quantities, total, Decimal::new(covered, 2)),
            expected
        );
    }

    #[rstest]
    fn test_issue_249_gap_expires_at_ten_seconds_and_catchup_clears_its_age() {
        let now = Instant::now();
        let order_id = VenueOrderId::from("order-a");
        let first = Coverage {
            through: 2.into(),
            filled: Decimal::ONE,
        };
        let second = Coverage {
            through: 3.into(),
            filled: Decimal::TWO,
        };
        let mut ages = GapAges::default();

        assert_eq!(
            ages.observe_order((order_id, GapReason::OrderBehind), first, now),
            (true, None)
        );
        let new_gap_at = now + Duration::from_millis(9999);
        assert_eq!(
            ages.observe_order((order_id, GapReason::OrderBehind), second, new_gap_at),
            (false, None)
        );
        let deadline = now + Duration::from_secs(10);
        assert_eq!(
            ages.observe_order((order_id, GapReason::OrderBehind), second, deadline),
            (false, Some((first, GAP_TIMEOUT)))
        );

        ages.clear_covered(&HashMap::from([(order_id, first)]));
        assert_eq!(
            ages.observe_order((order_id, GapReason::OrderBehind), second, deadline),
            (false, None)
        );
        assert_eq!(
            ages.observe_order(
                (order_id, GapReason::OrderBehind),
                second,
                new_gap_at + GAP_TIMEOUT
            ),
            (false, Some((second, GAP_TIMEOUT)))
        );
        ages.clear_covered(&HashMap::from([(order_id, second)]));
        assert!(ages.observations.is_empty());
    }
}
