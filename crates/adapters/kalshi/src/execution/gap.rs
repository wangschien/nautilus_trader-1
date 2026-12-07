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
use nautilus_model::identifiers::{InstrumentId, VenueOrderId};
use rust_decimal::Decimal;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Coverage {
    pub(super) through: UnixNanos,
    pub(super) filled: Decimal,
}

impl Coverage {
    fn covers(self, required: Self) -> bool {
        self.through >= required.through && self.filled >= required.filled
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub(super) enum GapReason {
    MissingOrder,
    OrderBehind,
    MissingFills,
}

impl GapReason {
    pub(super) fn description(self) -> &'static str {
        match self {
            Self::MissingOrder => "missing order report",
            Self::OrderBehind => "order report does not cover fill timestamp or cumulative count",
            Self::MissingFills => "missing fill evidence",
        }
    }
}

pub(super) struct FillGap {
    pub(super) venue_order_id: VenueOrderId,
    pub(super) instrument_id: InstrumentId,
    pub(super) reported: Option<Coverage>,
    pub(super) reason: GapReason,
    pub(super) retry_from: UnixNanos,
    pub(super) required: Coverage,
    // Keep whole signed fills at each order coverage bound for position checks.
    pub(super) groups: Vec<(Coverage, Vec<Decimal>)>,
    pub(super) quantity: Decimal,
}

pub(super) type PositionGaps = HashMap<InstrumentId, BTreeMap<UnixNanos, Vec<Decimal>>>;

pub(super) fn explains_position(
    gaps: &PositionGaps,
    id: InstrumentId,
    difference: Decimal,
    through: UnixNanos,
) -> anyhow::Result<bool> {
    let Some(groups) = gaps.get(&id) else {
        return Ok(false);
    };
    let mut prefix = Decimal::ZERO;
    for (_, deltas) in groups.range(..=through) {
        let before = prefix;
        prefix = deltas.iter().try_fold(prefix, |sum, delta| {
            sum.checked_add(*delta)
                .context("deferred position delta overflow")
        })?;
        if prefix == difference {
            return Ok(true);
        }
        if deltas.len() > 1 {
            // The position read can end within this timestamp group. Every earlier
            // group must be covered, and every included fill must be counted whole.
            let remaining = difference
                .checked_sub(before)
                .context("deferred position delta overflow")?;
            if has_whole_fill_sum(deltas, remaining)? {
                return Ok(true);
            }
        }
    }
    Ok(false)
}

fn has_whole_fill_sum(deltas: &[Decimal], difference: Decimal) -> anyhow::Result<bool> {
    let (min, max) =
        deltas
            .iter()
            .try_fold((Decimal::ZERO, Decimal::ZERO), |(min, max), &delta| {
                let bounds = if delta < Decimal::ZERO {
                    min.checked_add(delta).map(|min| (min, max))
                } else {
                    max.checked_add(delta).map(|max| (min, max))
                };
                bounds.context("deferred position delta overflow")
            })?;
    if difference < min || difference > max {
        return Ok(false);
    }

    // Including a sell is equivalent to starting with it included and omitting
    // its magnitude. From either extreme all steps have the same sign.
    let from_min = difference
        .checked_sub(min)
        .context("deferred position delta overflow")?;
    let from_max = max
        .checked_sub(difference)
        .context("deferred position delta overflow")?;
    let target = from_min.min(from_max);
    if target.is_zero() {
        return Ok(true);
    }
    let mut sums = HashSet::from([Decimal::ZERO]);
    let mut next = Vec::new();
    for qty in deltas.iter().map(Decimal::abs) {
        if qty > target {
            continue;
        }

        let remaining = target - qty;
        next.extend(
            sums.iter()
                .filter(|&&sum| sum <= remaining)
                .map(|sum| sum + qty),
        );
        sums.extend(next.drain(..));
        if sums.contains(&target) {
            return Ok(true);
        }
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
pub(super) struct GapAges(GapObservations);

impl GapAges {
    pub(super) fn observe(
        &mut self,
        reported: &HashMap<VenueOrderId, Coverage>,
        gaps: &[FillGap],
        now: Instant,
    ) {
        self.clear_covered(reported);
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

    fn clear_covered(&mut self, reported: &HashMap<VenueOrderId, Coverage>) {
        self.0.retain(|(id, _), observations| {
            if let Some(evidence) = reported.get(id) {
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
        let observations = self.0.entry(key).or_default();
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
    fn test_issue_249_position_difference_requires_whole_fills_at_the_boundary() {
        let id = InstrumentId::from("TEST.KALSHI");
        let gaps = HashMap::from([(
            id,
            BTreeMap::from([
                (1.into(), vec![Decimal::ONE]),
                (
                    2.into(),
                    vec![Decimal::TWO, Decimal::new(-3, 0), Decimal::new(4, 0)],
                ),
            ]),
        )]);

        // The earlier group plus the sell and the larger buy in the tied group.
        assert!(explains_position(&gaps, id, Decimal::TWO, 2.into()).unwrap());
        assert!(!explains_position(&gaps, id, Decimal::TWO, 1.into()).unwrap());
        assert!(!explains_position(&gaps, id, Decimal::new(6, 0), 2.into()).unwrap());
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
        assert!(ages.0.is_empty());
    }
}
