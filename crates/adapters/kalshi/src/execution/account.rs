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
use nautilus_common::live::dst::time::{self, Instant};
use nautilus_core::{UnixNanos, time::get_atomic_clock_realtime};
use nautilus_live::ExecutionEventEmitter;
use nautilus_model::{
    enums::OrderSide,
    identifiers::{ClientOrderId, TradeId, VenueOrderId},
    types::{AccountBalance, Currency, Money},
};
use rust_decimal::{Decimal, RoundingStrategy};
use tokio_util::sync::CancellationToken;

use super::{context::PrivateState, fill_registry::FillTerms};
use crate::{
    config::KalshiExecutionClientConfig, http::client::KalshiHttpClient,
    websocket::client::KalshiWebSocketClient,
};

const BALANCE_INTERVAL: Duration = Duration::from_secs(60);

#[derive(Clone)]
pub(super) struct AccountRefresh {
    pub(super) config: KalshiExecutionClientConfig,
    pub(super) http: KalshiHttpClient,
    pub(super) emitter: ExecutionEventEmitter,
    pub(super) state: Arc<Mutex<PrivateState>>,
    pub(super) ws: KalshiWebSocketClient,
    pub(super) cancellation: CancellationToken,
    pub(super) ready: Arc<AtomicBool>,
}

impl AccountRefresh {
    /// Returns whether a new authoritative observation was installed.
    pub(super) async fn refresh(&self, opening: bool) -> anyhow::Result<bool> {
        let query = self.config.account_query();
        let (permit, base, epoch, sampled_at, eligible) = {
            let mut state = self.state.lock().expect("private state lock");
            if self.cancellation.is_cancelled()
                || !opening && state.startup_cash.is_some()
                || state
                    .next_balance_attempt
                    .is_some_and(|next| Instant::now() < next)
            {
                return Ok(false);
            }
            let Ok(permit) = Arc::clone(&state.balance_permit).try_acquire_owned() else {
                return Ok(false);
            };
            state.next_balance_attempt = Some(Instant::now() + BALANCE_INTERVAL);
            let epoch = self
                .ws
                .connection_epoch()
                .context("Kalshi account transport is inactive")?;
            (
                permit,
                state.accounting_base(),
                epoch,
                get_atomic_clock_realtime().get_time_ns(),
                state.ledger.outstanding_trades(),
            )
        };

        let state = Arc::clone(&self.state);
        let ws = self.ws.clone();
        let http = self
            .http
            .clone()
            .with_dispatch_check(self.cancellation.clone(), move || {
                let mut state = state.lock().expect("private state lock");
                if state.accounting_base() != base || ws.connection_epoch() != Some(epoch) {
                    return false;
                }
                let deadline = Instant::now() + BALANCE_INTERVAL;
                state.next_balance_attempt = Some(
                    state
                        .next_balance_attempt
                        .map_or(deadline, |next| next.max(deadline)),
                );
                true
            });
        let response = http.get_account_balance(&query).await?;
        let total = response.balance_dollars.0;
        anyhow::ensure!(
            total >= Decimal::ZERO && total.normalize().scale() <= 4,
            "invalid Direct cash precision"
        );
        let seconds = u64::try_from(response.updated_ts).context("negative account timestamp")?;
        let nanos = seconds
            .checked_mul(1_000_000_000)
            .context("account timestamp overflow")?;
        let source = UnixNanos::from(nanos);

        let mut state = self.state.lock().expect("private state lock");
        anyhow::ensure!(
            !self.cancellation.is_cancelled() && state.accounting_base() == base,
            "Kalshi account refresh context changed"
        );
        self.ws.with_producer_epoch(|live| {
            anyhow::ensure!(live == Some(epoch), "Kalshi account transport changed");
            anyhow::ensure!(
                state
                    .startup_cash
                    .as_ref()
                    .is_none_or(|cash| cash.covers(seconds)),
                "Kalshi startup balance predates a recovered fill"
            );
            let observation = BalanceObservation {
                source,
                observed_at: get_atomic_clock_realtime().get_time_ns(),
                sampled_at,
            };
            let amounts = state.ledger.validate_total(total, source, &eligible)?;
            let replacement = opening || state.account_observation_required(epoch);
            state.send_balance(&self.emitter, observation, amounts, true, replacement)?;
            state.ledger.commit_total(total, observation, &eligible);
            if replacement {
                self.ready.store(false, Ordering::Release);
            }
            Ok::<_, anyhow::Error>(())
        })?;
        drop(permit);
        Ok(true)
    }

    pub(super) async fn run_idle(self) {
        loop {
            // Refresh holds the same permit as an explicit query. Wait for that operation
            // before selecting the next deadline, including an adjustment at dispatch.
            let (permit, deadline) = {
                let state = self.state.lock().expect("private state lock");
                (
                    Arc::clone(&state.balance_permit),
                    state.next_balance_attempt,
                )
            };
            let Some(deadline) = deadline else { return };
            tokio::select! {
                biased;
                () = self.cancellation.cancelled() => return,
                () = time::sleep_until(deadline) => {}
            }
            let result = tokio::select! {
                biased;
                () = self.cancellation.cancelled() => return,
                result = async {
                    let permit = permit.acquire_owned().await?;
                    drop(permit);
                    self.refresh(false).await
                } => result,
            };
            if let Err(e) = result {
                log::debug!("Kalshi account refresh failed: {e:#}");
            }
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub(super) struct BalanceObservation {
    pub(super) source: UnixNanos,
    pub(super) observed_at: UnixNanos,
    pub(super) sampled_at: UnixNanos,
}

pub(super) struct BalanceAmounts {
    pub(super) balance: AccountBalance,
    pub(super) working: Decimal,
    pub(super) unsettled: Decimal,
}

#[derive(Clone, Debug)]
pub(super) struct AccountLedger {
    total: Option<Decimal>,
    observation: Option<BalanceObservation>,
    unsettled: HashMap<TradeId, Option<(u64, Decimal)>>,
    reservations: HashMap<ReservationId, Decimal>,
}

impl AccountLedger {
    pub(super) fn new() -> Self {
        Self {
            total: None,
            observation: None,
            unsettled: HashMap::new(),
            reservations: HashMap::new(),
        }
    }

    pub(super) fn total_is_unknown(&self) -> bool {
        self.total.is_none()
    }

    pub(super) fn rebase(&mut self) {
        self.total = None;
    }

    #[cfg(test)]
    pub(super) fn install_total(
        &mut self,
        total: Decimal,
        source: UnixNanos,
        observed_at: UnixNanos,
        sampled_at: UnixNanos,
        eligible: &HashSet<TradeId>,
    ) -> anyhow::Result<()> {
        self.validate_total(total, source, eligible)?;
        self.commit_total(
            total,
            BalanceObservation {
                source,
                observed_at,
                sampled_at,
            },
            eligible,
        );
        Ok(())
    }

    pub(super) fn validate_total(
        &self,
        total: Decimal,
        source: UnixNanos,
        eligible: &HashSet<TradeId>,
    ) -> anyhow::Result<BalanceAmounts> {
        anyhow::ensure!(
            self.observation
                .is_none_or(|observation| source >= observation.source),
            "older Kalshi balance response"
        );
        let seconds = source.as_seconds();
        let unsettled = sum_amounts(self.unsettled.iter().filter_map(|(id, value)| {
            let (fill_second, amount) = (*value)?;
            (!(eligible.contains(id) && seconds > fill_second)).then_some(amount)
        }))?;
        let working = self.working_amount()?;
        Ok(BalanceAmounts {
            balance: balance(total, working, unsettled)?,
            working,
            unsettled,
        })
    }

    pub(super) fn commit_total(
        &mut self,
        total: Decimal,
        observation: BalanceObservation,
        eligible: &HashSet<TradeId>,
    ) {
        let seconds = observation.source.as_seconds();
        for id in eligible {
            if let Some(value) = self.unsettled.get_mut(id)
                && value.is_some_and(|(fill_second, _)| seconds > fill_second)
            {
                *value = None;
            }
        }
        self.total = Some(total);
        self.observation = Some(observation);
    }

    pub(super) fn install_reservations(
        &mut self,
        reservations: HashMap<ReservationId, Decimal>,
    ) -> anyhow::Result<()> {
        let working = sum_amounts(reservations.values().copied())?;
        let unsettled = self.unsettled_amount()?;
        if let Some(total) = self.total {
            balance(total, working, unsettled)?;
        }
        self.reservations = reservations;
        Ok(())
    }

    pub(super) fn observation(&self) -> Option<BalanceObservation> {
        self.observation.filter(|_| self.total.is_some())
    }

    fn outstanding_trades(&self) -> HashSet<TradeId> {
        self.unsettled
            .iter()
            .filter_map(|(id, charge)| charge.is_some().then_some(*id))
            .collect()
    }

    pub(super) fn prepare_fill(
        &self,
        trade: TradeId,
        terms: FillTerms,
    ) -> anyhow::Result<Option<(u64, Decimal)>> {
        if self.unsettled.contains_key(&trade) {
            return Ok(None);
        }
        let fee = terms.commission.as_decimal();
        anyhow::ensure!(
            terms.commission.currency == Currency::USD() && fee >= Decimal::ZERO,
            "invalid Kalshi fill commission"
        );
        let amount = hold(
            terms.side,
            terms.quantity.as_decimal(),
            terms.price.as_decimal(),
        )?
        .checked_add(fee)
        .context("Kalshi unsettled hold overflow")?
        .round_dp_with_strategy(4, RoundingStrategy::ToPositiveInfinity);
        let unsettled = self
            .unsettled_amount()?
            .checked_add(amount)
            .context("Kalshi unsettled hold overflow")?;
        if let Some(total) = self.total {
            balance(total, self.working_amount()?, unsettled)?;
        }
        Ok(Some((terms.ts_event.as_seconds(), amount)))
    }

    pub(super) fn install_fill(&mut self, trade: TradeId, charge: Option<(u64, Decimal)>) {
        if let Some(charge) = charge {
            self.unsettled.entry(trade).or_insert(Some(charge));
        }
    }

    pub(super) fn working_amount(&self) -> anyhow::Result<Decimal> {
        sum_amounts(self.reservations.values().copied())
    }

    pub(super) fn unsettled_amount(&self) -> anyhow::Result<Decimal> {
        sum_amounts(
            self.unsettled
                .values()
                .filter_map(|entry| entry.map(|(_, amount)| amount)),
        )
    }

    pub(super) fn reserve(&mut self, id: ClientOrderId, amount: Decimal) -> anyhow::Result<()> {
        anyhow::ensure!(
            !self.reservations.contains_key(&ReservationId::Client(id)),
            "Kalshi command already owns funds"
        );
        self.reservations.insert(ReservationId::Client(id), amount);
        Ok(())
    }

    #[cfg(test)]
    pub(super) fn balance(&self) -> anyhow::Result<AccountBalance> {
        Ok(self.amounts()?.balance)
    }

    pub(super) fn amounts(&self) -> anyhow::Result<BalanceAmounts> {
        let total = self.total.context("Kalshi cash is not initialized")?;
        let working = self.working_amount()?;
        let unsettled = self.unsettled_amount()?;
        Ok(BalanceAmounts {
            balance: balance(total, working, unsettled)?,
            working,
            unsettled,
        })
    }

    pub(super) fn release(&mut self, client_order_id: ClientOrderId) {
        self.reservations
            .remove(&ReservationId::Client(client_order_id));
    }

    /// An open guard child still has its reservation. Design:70, root 5.
    pub(super) fn holds_client(&self, id: ClientOrderId) -> bool {
        self.reservations.contains_key(&ReservationId::Client(id))
    }

    /// This client's reserved USD. Absent when the order is closed or unreserved.
    ///
    /// Guard proof reads the installed amount. The ledger math is unchanged.
    pub(super) fn client_reservation(&self, id: ClientOrderId) -> Option<Decimal> {
        self.reservations.get(&ReservationId::Client(id)).copied()
    }

    pub(super) fn external_reservations(
        &self,
    ) -> impl Iterator<Item = (VenueOrderId, Decimal)> + '_ {
        self.reservations
            .iter()
            .filter_map(|(id, amount)| match id {
                ReservationId::Venue(id) => Some((*id, *amount)),
                ReservationId::Client(_) => None,
            })
    }

    pub(super) fn release_external(&mut self, id: VenueOrderId) {
        self.reservations.remove(&ReservationId::Venue(id));
    }

    pub(super) fn has_external(&self, venue_order_id: VenueOrderId) -> bool {
        self.reservations
            .contains_key(&ReservationId::Venue(venue_order_id))
    }
}

// Holds report order principal; Kalshi charges fees on fills and enforces funding itself
pub(super) fn hold(side: OrderSide, qty: Decimal, price: Decimal) -> anyhow::Result<Decimal> {
    let principal = if side == OrderSide::Buy {
        price
    } else {
        Decimal::ONE
            .checked_sub(price)
            .context("Kalshi admission price overflow")?
    };

    principal
        .checked_mul(qty)
        .context("Kalshi admission hold overflow")
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(super) enum ReservationId {
    Client(ClientOrderId),
    Venue(VenueOrderId),
}

fn sum_amounts(amounts: impl Iterator<Item = Decimal>) -> anyhow::Result<Decimal> {
    let mut sum = Decimal::ZERO;
    for amount in amounts {
        anyhow::ensure!(amount >= Decimal::ZERO, "negative Kalshi admission hold");
        sum = sum.checked_add(amount).context("Kalshi hold overflow")?;
    }
    Ok(sum)
}

fn balance(total: Decimal, working: Decimal, unsettled: Decimal) -> anyhow::Result<AccountBalance> {
    anyhow::ensure!(total >= Decimal::ZERO, "negative Kalshi balance");
    let locked = working
        .checked_add(unsettled)
        .context("Kalshi hold overflow")?;

    // Holds report committed cash; Kalshi rejects an order the venue balance cannot fund
    let locked = locked.min(total);
    let free = total
        .checked_sub(locked)
        .context("Kalshi free cash overflow")?;
    let currency = Currency::USD();
    let total = Money::from_decimal_exact(total, currency)?;
    let locked = Money::from_decimal_exact(locked, currency)?;
    let free = Money::from_decimal_exact(free, currency)?;
    Ok(AccountBalance::new_checked(total, locked, free)?)
}

#[cfg(test)]
pub(super) mod fixtures {
    use super::*;

    impl AccountLedger {
        pub(in crate::execution) fn refresh(
            &mut self,
            total: Decimal,
            reservations: HashMap<ReservationId, Decimal>,
        ) -> anyhow::Result<()> {
            self.install_reservations(reservations)?;
            seed_total(self, total, UnixNanos::default())
        }
    }

    pub(in crate::execution) fn seed_total(
        ledger: &mut AccountLedger,
        total: Decimal,
        source: UnixNanos,
    ) -> anyhow::Result<()> {
        ledger.install_total(total, source, source, source, &HashSet::new())
    }
}

#[cfg(test)]
mod tests {
    use std::str::FromStr;

    use rstest::rstest;

    use super::*;

    fn amount(value: &str) -> Decimal {
        Decimal::from_str(value).unwrap()
    }

    fn initialized() -> AccountLedger {
        let mut ledger = AccountLedger::new();
        fixtures::seed_total(&mut ledger, amount("1.0001"), UnixNanos::default()).unwrap();
        ledger
    }

    fn source_time(seconds: u64) -> UnixNanos {
        UnixNanos::from(seconds * 1_000_000_000)
    }

    fn fill(side: OrderSide, qty: &str, price: &str, commission: &str, second: u64) -> FillTerms {
        use nautilus_model::types::{Price, Quantity};

        FillTerms {
            liquidity_side: nautilus_model::enums::LiquiditySide::Taker,
            side,
            quantity: Quantity::from(qty),
            price: Price::from(price),
            commission: Money::from_decimal_exact(amount(commission), Currency::USD()).unwrap(),
            venue_order_id: "venue-order".into(),
            instrument_id: "MARKET.KALSHI".into(),
            ts_event: source_time(second),
        }
    }

    fn record(ledger: &mut AccountLedger, id: &str, terms: FillTerms) {
        let id = TradeId::from(id);
        let charge = ledger.prepare_fill(id, terms).unwrap();
        ledger.install_fill(id, charge);
    }

    fn observe(ledger: &mut AccountLedger, total: &str, second: u64) {
        let time = source_time(second);
        ledger
            .install_total(
                amount(total),
                time,
                time,
                time,
                &ledger.outstanding_trades(),
            )
            .unwrap();
    }

    fn assert_cash(ledger: &AccountLedger, working: &str, unsettled: &str, tuple: [&str; 3]) {
        assert_eq!(ledger.working_amount().unwrap(), amount(working));
        assert_eq!(ledger.unsettled_amount().unwrap(), amount(unsettled));
        let cash = ledger.balance().unwrap();
        assert_eq!(
            [cash.total, cash.locked, cash.free].map(|money| money.as_decimal()),
            tuple.map(amount),
        );
    }

    #[rstest]
    fn validated_fill_reservations_preserve_exact_cash_matrix() {
        use OrderSide::{Buy, Sell};

        let cases = [
            (
                vec![(Sell, "0.10", "0.60")],
                "0",
                "0.0400",
                "0.0400",
                "0.9601",
                ["0.9601", "0", "0.9601"],
            ),
            (
                vec![(Sell, "0.15", "0.60")],
                "0.1200",
                "0.0600",
                "0.1800",
                "0.8201",
                ["0.9401", "0.1200", "0.8201"],
            ),
            (
                vec![(Buy, "0.20", "0.50"), (Sell, "0.10", "0.60")],
                "0.1700",
                "0.1400",
                "0.3100",
                "0.6901",
                ["0.9601", "0.1700", "0.7901"],
            ),
            (
                vec![(Buy, "0.10", "0.50"), (Sell, "0.10", "0.60")],
                "0.2200",
                "0.0900",
                "0.3100",
                "0.6901",
                ["1.0101", "0.2200", "0.7901"],
            ),
            (
                vec![(Buy, "0.25", "0.50")],
                "0.5000",
                "0.1250",
                "0.6250",
                "0.3751",
                ["0.8751", "0.5000", "0.3751"],
            ),
            (
                vec![(Buy, "0.25", "0.60")],
                "0",
                "0.1500",
                "0.1500",
                "0.8501",
                ["0.8501", "0", "0.8501"],
            ),
        ];
        for (fills, working, unsettled, locked, free, reported) in cases {
            let mut ledger = initialized();
            ledger.reserve("resting".into(), amount(working)).unwrap();
            for (index, (side, qty, price)) in fills.into_iter().enumerate() {
                record(
                    &mut ledger,
                    &format!("fill-{index}"),
                    fill(side, qty, price, "0", 10),
                );
            }
            assert_cash(&ledger, working, unsettled, ["1.0001", locked, free]);
            observe(&mut ledger, reported[0], 11);
            assert_cash(&ledger, working, "0", reported);
        }
    }

    #[rstest]
    fn fill_reservation_rounds_combined_debit_up_once() {
        let mut ledger = initialized();
        ledger
            .reserve("resting".into(), amount("0.001234"))
            .unwrap();
        let execution = fill(OrderSide::Buy, "0.01", "0.1234", "0.000018", 10);
        record(&mut ledger, "trade", execution);
        assert_eq!(execution.commission.as_decimal(), amount("0.000018"));
        assert_cash(
            &ledger,
            "0.001234",
            "0.001300",
            ["1.0001", "0.002534", "0.997566"],
        );
    }

    #[rstest]
    fn balance_releases_only_eligible_earlier_fill_seconds() {
        let mut ledger = initialized();
        ledger.reserve("resting".into(), amount("0.1200")).unwrap();
        observe(&mut ledger, "1.0001", 8);
        let a = fill(OrderSide::Buy, "0.10", "0.60", "0", 10);
        let b = fill(OrderSide::Sell, "0.10", "0.60", "0", 11);
        let c = fill(OrderSide::Buy, "0.10", "0.20", "0", 10);
        record(&mut ledger, "A", a);
        record(&mut ledger, "B", b);
        assert_cash(&ledger, "0.1200", "0.1000", ["1.0001", "0.2200", "0.7801"]);
        let eligible = ledger.outstanding_trades();
        record(&mut ledger, "C", c);
        assert_cash(&ledger, "0.1200", "0.1200", ["1.0001", "0.2400", "0.7601"]);
        let t = source_time(11);
        ledger
            .install_total(amount("0.9401"), t, t, t, &eligible)
            .unwrap();
        record(&mut ledger, "A", a);
        record(&mut ledger, "C", c);
        assert_cash(&ledger, "0.1200", "0.0600", ["0.9401", "0.1800", "0.7601"]);
        assert!(
            ledger
                .install_total(
                    amount("9"),
                    source_time(10),
                    t,
                    t,
                    &ledger.outstanding_trades()
                )
                .is_err()
        );
        assert_eq!(ledger.observation().unwrap().source, t);
        assert_cash(&ledger, "0.1200", "0.0600", ["0.9401", "0.1800", "0.7601"]);
        observe(&mut ledger, "0.9401", 11);
        assert_cash(&ledger, "0.1200", "0.0400", ["0.9401", "0.1600", "0.7801"]);
        record(
            &mut ledger,
            "D",
            fill(OrderSide::Buy, "0.10", "0.10", "0", 9),
        );
        assert_cash(&ledger, "0.1200", "0.0500", ["0.9401", "0.1700", "0.7701"]);
        observe(&mut ledger, "0.9101", 12);
        assert_cash(&ledger, "0.1200", "0", ["0.9101", "0.1200", "0.7901"]);
    }

    #[rstest]
    fn reservations_report_locked_cash_up_to_the_total() {
        let mut ledger = initialized();
        let external = ReservationId::Venue(VenueOrderId::from("external"));
        ledger
            .install_reservations(HashMap::from([(external, amount("0.25"))]))
            .unwrap();
        let id = ClientOrderId::from("pending");
        ledger.reserve(id, amount("0.600001")).unwrap();
        let held = ledger.balance().unwrap();
        assert_eq!(held.total.as_decimal(), amount("1.0001"));
        assert_eq!(held.locked.as_decimal(), amount("0.850001"));
        assert_eq!(held.free.as_decimal(), amount("0.150099"));
        assert_eq!(
            ledger.reserve(id, amount("0.01")).unwrap_err().to_string(),
            "Kalshi command already owns funds"
        );
        let competing = ClientOrderId::from("competing");
        ledger.reserve(competing, amount("0.150100")).unwrap();
        let over = ledger.balance().unwrap();
        assert_eq!(over.locked.as_decimal(), amount("1.0001"));
        assert_eq!(over.free.as_decimal(), Decimal::ZERO);
        ledger.release(competing);
        assert_eq!(ledger.balance().unwrap(), held);
        ledger.release(id);
        let balance = ledger.balance().unwrap();
        assert_eq!(balance.locked.as_decimal(), amount("0.25"));
        assert_eq!(balance.free.as_decimal(), amount("0.7501"));
    }

    #[rstest]
    fn concurrent_reservations_report_locked_cash_up_to_the_total() {
        let ledger = std::sync::Arc::new(std::sync::Mutex::new(initialized()));
        let start = std::sync::Arc::new(std::sync::Barrier::new(3));

        let handles = ["concurrent-a", "concurrent-b"].map(|id| {
            let ledger = std::sync::Arc::clone(&ledger);
            let start = std::sync::Arc::clone(&start);
            std::thread::spawn(move || {
                start.wait();
                ledger
                    .lock()
                    .unwrap()
                    .reserve(ClientOrderId::from(id), amount("0.600001"))
            })
        });

        start.wait();
        let results: Vec<_> = handles
            .into_iter()
            .map(|handle| handle.join().unwrap())
            .collect();
        assert!(results.iter().all(Result::is_ok));
        let ledger = ledger.lock().unwrap();
        assert_eq!(
            ledger.reservations,
            HashMap::from([
                (
                    ReservationId::Client(ClientOrderId::from("concurrent-a")),
                    amount("0.600001")
                ),
                (
                    ReservationId::Client(ClientOrderId::from("concurrent-b")),
                    amount("0.600001")
                ),
            ])
        );
        let balance = ledger.balance().unwrap();
        assert_eq!(balance.total.as_decimal(), amount("1.0001"));
        assert_eq!(balance.locked.as_decimal(), amount("1.0001"));
        assert_eq!(balance.free.as_decimal(), Decimal::ZERO);
    }

    #[rstest]
    fn exact_balance_survives_without_rounding() {
        let mut ledger = initialized();
        let id = ClientOrderId::from("O-003");
        let reservations = HashMap::from([(ReservationId::Client(id), amount("0.123456"))]);
        ledger.install_reservations(reservations).unwrap();
        fixtures::seed_total(&mut ledger, amount("0.900099"), UnixNanos::default()).unwrap();
        let balance = ledger.balance().unwrap();
        assert_eq!(balance.total.as_decimal(), amount("0.900099"));
        assert_eq!(balance.locked.as_decimal(), amount("0.123456"));
        assert_eq!(balance.free.as_decimal(), amount("0.776643"));
        assert_eq!(balance.currency, Currency::USD());
        ledger.release(id);
        assert_eq!(ledger.reservations, HashMap::new());
        assert_eq!(ledger.total, Some(amount("0.900099")));
    }

    #[rstest]
    #[case::negative_hold("1.0001", "-0.300001", "negative Kalshi admission hold")]
    #[case::negative_cash("-0.0001", "0.25", "negative Kalshi balance")]
    fn failed_refresh_leaves_the_ledger_unchanged(
        #[case] total: &str,
        #[case] hold: &str,
        #[case] expected: &str,
    ) {
        let mut ledger = initialized();
        let id = ClientOrderId::from("O-004");
        let reservations = HashMap::from([(ReservationId::Client(id), amount("0.800001"))]);
        ledger.install_reservations(reservations.clone()).unwrap();
        let result = if amount(total) < Decimal::ZERO {
            fixtures::seed_total(&mut ledger, amount(total), UnixNanos::default())
        } else {
            ledger.install_reservations(HashMap::from([
                (ReservationId::Client(id), amount("0.800001")),
                (
                    ReservationId::Client(ClientOrderId::from("O-005")),
                    amount(hold),
                ),
            ]))
        };
        assert_eq!(result.unwrap_err().to_string(), expected);
        assert_eq!(ledger.total, Some(amount("1.0001")));
        assert_eq!(ledger.reservations, reservations);
    }

    #[rstest]
    fn authoritative_cash_change_keeps_existing_holds() {
        let mut ledger = initialized();
        let id = ClientOrderId::from("O-006");
        let holds = HashMap::from([(ReservationId::Client(id), amount("0.123456"))]);
        ledger.install_reservations(holds.clone()).unwrap();
        fixtures::seed_total(&mut ledger, amount("2.0002"), UnixNanos::default()).unwrap();
        let balance = ledger.balance().unwrap();
        assert_eq!(balance.total.as_decimal(), amount("2.0002"));
        assert_eq!(balance.locked.as_decimal(), amount("0.123456"));
        assert_eq!(balance.free.as_decimal(), amount("1.876744"));
        assert_eq!(ledger.reservations, holds);
    }

    #[rstest]
    fn client_release_preserves_an_external_reservation_with_the_same_text() {
        let mut ledger = initialized();
        let id = ClientOrderId::from("same-id");
        let external = ReservationId::Venue(VenueOrderId::from("same-id"));
        let reservations = HashMap::from([
            (ReservationId::Client(id), amount("0.123456")),
            (external, amount("0.234567")),
        ]);
        ledger.install_reservations(reservations).unwrap();
        ledger.release(id);
        let balance = ledger.balance().unwrap();
        assert_eq!(
            ledger.reservations,
            HashMap::from([(external, amount("0.234567"))])
        );
        assert_eq!(balance.total.as_decimal(), amount("1.0001"));
        assert_eq!(balance.locked.as_decimal(), amount("0.234567"));
        assert_eq!(balance.free.as_decimal(), amount("0.765533"));
    }

    #[rstest]
    fn rebase_forgets_cash_without_releasing_holds() {
        let mut ledger = initialized();
        let id = ClientOrderId::from("pending");
        let holds = HashMap::from([(ReservationId::Client(id), amount("0.25"))]);
        ledger.install_reservations(holds.clone()).unwrap();
        record(
            &mut ledger,
            "covered",
            fill(OrderSide::Buy, "0.10", "0.60", "0", 9),
        );
        observe(&mut ledger, "0.9401", 10);
        record(
            &mut ledger,
            "outstanding",
            fill(OrderSide::Sell, "0.10", "0.60", "0", 10),
        );
        ledger.rebase();
        assert!(ledger.total_is_unknown());
        assert_eq!(ledger.unsettled_amount().unwrap(), amount("0.0400"));
        record(
            &mut ledger,
            "covered",
            fill(OrderSide::Buy, "0.10", "0.60", "0", 9),
        );
        assert_eq!(ledger.unsettled_amount().unwrap(), amount("0.0400"));
        assert_eq!(ledger.reservations, holds);
        assert_eq!(
            ledger.balance().unwrap_err().to_string(),
            "Kalshi cash is not initialized"
        );
    }
    #[cfg(not(all(feature = "simulation", madsim)))]
    mod refresh_tests {
        use std::{
            future::Future,
            sync::{atomic::AtomicUsize, mpsc as std_mpsc},
        };

        use axum::{Json, Router, http::StatusCode, routing::get};
        use futures_util::{SinkExt, StreamExt};
        use nautilus_common::messages::ExecutionEvent;
        use nautilus_model::{enums::AccountType, events::AccountState};
        use serde_json::{Value, json};
        use tokio::{
            net::{TcpListener, TcpStream},
            sync::{mpsc, oneshot},
            task::JoinHandle,
        };
        use tokio_tungstenite::{WebSocketStream, accept_async, tungstenite::Message};

        use super::*;
        use crate::{
            common::consts::WS_PING_INTERVAL, config::KalshiDataClientConfig,
            websocket::client::KalshiWsEvent,
        };

        #[allow(dead_code, reason = "shared test key fixtures")]
        mod keys {
            include!(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/tests/integration/keys.rs"
            ));
        }

        type Reply = oneshot::Sender<(StatusCode, Value)>;
        type Attempt = (Instant, Reply);

        struct Peer {
            refresh: AccountRefresh,
            // Closing this receiver stops the handler and invalidates the transport epoch
            _ws_events: mpsc::UnboundedReceiver<KalshiWsEvent>,
            attempts: mpsc::UnboundedReceiver<Attempt>,
            events: mpsc::UnboundedReceiver<ExecutionEvent>,
            wire_count: Arc<AtomicUsize>,
            websocket: WebSocketStream<TcpStream>,
            next_heartbeat: Instant,
            http_task: JoinHandle<()>,
            watchdog: JoinHandle<()>,
            _clock_guard: std_mpsc::Sender<()>,
        }

        impl Peer {
            async fn open() -> Self {
                // A Tokio blocking task inhibits auto-advance while loopback I/O is pending.
                // Dropping the sender releases it, and a missing wake fails in wall time.
                let (clock_guard, finished) = std_mpsc::channel();
                let mut watchdog = tokio::task::spawn_blocking(move || {
                    let _ = finished.recv_timeout(Duration::from_secs(5));
                });
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let http_address = listener.local_addr().unwrap();
                let ws_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let ws_address = ws_listener.local_addr().unwrap();
                let fixtures: Value =
                    serde_json::from_str(include_str!("../../test_data/rest_responses.json"))
                        .unwrap();
                let limits = fixtures["limits"].clone();
                let costs = fixtures["costs"].clone();
                let (requests, attempts) = mpsc::unbounded_channel();
                let wire_count = Arc::new(AtomicUsize::new(0));
                let requests_seen = Arc::clone(&wire_count);
                let app = Router::new()
                    .route("/account/limits", get(move || async move { Json(limits) }))
                    .route(
                        "/account/endpoint_costs",
                        get(move || async move { Json(costs) }),
                    )
                    .route(
                        "/portfolio/balance",
                        get(move |uri: axum::http::Uri| async move {
                            let query = uri.query().unwrap();
                            assert!(
                                query.contains("subaccount=7")
                                    && query.contains("exchange_index=3")
                            );
                            let (reply, result) = oneshot::channel::<(StatusCode, Value)>();
                            requests_seen.fetch_add(1, Ordering::Relaxed);
                            requests.send((Instant::now(), reply)).unwrap();
                            let (status, body) = result.await.unwrap();
                            (status, Json(body))
                        }),
                    );
                let http_task =
                    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
                let transport = KalshiDataClientConfig {
                    api_key_id: Some("cash-test".into()),
                    private_key: Some(keys::rsa_pkcs8().into()),
                    base_url_http: Some(format!("http://{http_address}").into()),
                    base_url_ws: Some(format!("ws://{ws_address}/ws").into()),
                    http_timeout_secs: 180,
                    ..Default::default()
                };
                let http = KalshiHttpClient::new_authenticated(&transport).unwrap();
                let (ws, ws_events) = KalshiWebSocketClient::new(transport).unwrap();
                let (connected, websocket) =
                    Self::wait(&mut watchdog, "connecting the WebSocket", async {
                        tokio::join!(ws.connect(), async {
                            let (socket, _) = ws_listener.accept().await.unwrap();
                            accept_async(socket).await.unwrap()
                        })
                    })
                    .await;
                connected.unwrap();

                let mut state = PrivateState::new();

                state.epoch = ws.connection_epoch();
                assert!(state.epoch.is_some());
                let mut emitter = ExecutionEventEmitter::new(
                    get_atomic_clock_realtime(),
                    "TRADER-001".into(),
                    "KALSHI-001".into(),
                    AccountType::Cash,
                    Some(Currency::USD()),
                );
                let (sender, events) = mpsc::unbounded_channel();
                emitter.set_sender(sender);
                Self {
                    refresh: AccountRefresh {
                        config: KalshiExecutionClientConfig {
                            subaccount: 7,
                            exchange_index: 3,
                            ..Default::default()
                        },
                        http,
                        emitter,
                        state: Arc::new(Mutex::new(state)),
                        ws,
                        cancellation: CancellationToken::new(),
                        ready: Arc::new(AtomicBool::new(false)),
                    },
                    _ws_events: ws_events,
                    attempts,
                    events,
                    wire_count,
                    websocket,
                    next_heartbeat: Instant::now() + WS_PING_INTERVAL,
                    http_task,
                    watchdog,
                    _clock_guard: clock_guard,
                }
            }

            async fn advance(&mut self, elapsed: Duration) {
                let deadline = Instant::now() + elapsed;
                while self.next_heartbeat <= deadline {
                    tokio::time::advance(self.next_heartbeat - Instant::now()).await;
                    Self::wait(&mut self.watchdog, "waiting for a heartbeat Pong", async {
                        let payload = b"heartbeat".to_vec();
                        self.websocket
                            .send(Message::Ping(payload.clone().into()))
                            .await
                            .unwrap();
                        assert_eq!(
                            self.websocket.next().await.unwrap().unwrap(),
                            Message::Pong(payload.into()),
                        );
                    })
                    .await;
                    self.next_heartbeat += WS_PING_INTERVAL;
                }
                tokio::time::advance(deadline - Instant::now()).await;
            }

            fn refresh(&self) -> impl Future<Output = anyhow::Result<bool>> + use<> {
                let refresh = self.refresh.clone();
                async move { refresh.refresh(false).await }
            }

            async fn wait<T>(
                watchdog: &mut JoinHandle<()>,
                waiting_for: &str,
                future: impl Future<Output = T>,
            ) -> T {
                tokio::select! {
                    biased;
                    _ = watchdog => panic!("balance test stalled while {waiting_for}"),
                    result = future => result,
                }
            }

            async fn receive<T: std::fmt::Debug>(
                &mut self,
                operation: impl Future<Output = T>,
            ) -> Attempt {
                Self::wait(&mut self.watchdog, "waiting for a balance GET", async {
                    tokio::select! {
                        biased;
                        result = operation => panic!("balance operation ended before a wire attempt: {result:?}"),
                        attempt = self.attempts.recv() => attempt.expect("balance peer stopped"),
                    }
                })
                .await
            }

            async fn complete(
                &mut self,
                operation: impl Future<Output = anyhow::Result<bool>>,
            ) -> anyhow::Result<bool> {
                Self::wait(
                    &mut self.watchdog,
                    "completing a balance refresh",
                    operation,
                )
                .await
            }

            async fn published(&mut self, idle: impl Future<Output = ()>) -> ExecutionEvent {
                Self::wait(&mut self.watchdog, "waiting for the account event", async {
                    tokio::select! {
                        biased;
                        () = idle => panic!("idle balance refresh stopped before publication"),
                        event = self.events.recv() => event.expect("balance event stream closed"),
                    }
                })
                .await
            }

            fn assert_wire_count(&self, count: usize) {
                assert_eq!(self.wire_count.load(Ordering::Relaxed), count);
            }

            fn account(&mut self) -> AccountState {
                let ExecutionEvent::Account(event) = self.events.try_recv().unwrap() else {
                    panic!("expected balance publication");
                };
                assert!(event.is_reported);
                event
            }

            fn quiet(&mut self) {
                assert!(self.attempts.try_recv().is_err());
                assert!(self.events.try_recv().is_err());
            }

            fn edit<R>(&self, run: impl FnOnce(&mut AccountLedger) -> R) -> R {
                run(&mut self.refresh.state.lock().unwrap().ledger)
            }
        }

        impl Drop for Peer {
            fn drop(&mut self) {
                self.refresh.cancellation.cancel();
                self.http_task.abort();
            }
        }

        fn balance_reply(reply: Reply, total: &str, second: u64) {
            reply
                .send((
                    StatusCode::OK,
                    json!({
                        "balance": 100,
                        "portfolio_value": 100,
                        "balance_dollars": total,
                        "updated_ts": second,
                    }),
                ))
                .unwrap();
        }

        #[tokio::test(flavor = "current_thread", start_paused = true)]
        async fn balance_attempt_uses_rolling_sixty_seconds() {
            let mut peer = Peer::open().await;
            let first = peer.refresh();
            tokio::pin!(first);
            let (start, reply) = peer.receive(&mut first).await;
            balance_reply(reply, "1.0001", 8);
            assert!(peer.complete(first).await.unwrap());
            peer.account();
            peer.assert_wire_count(1);
            peer.advance(Duration::from_millis(59_999)).await;
            assert_eq!(Instant::now() - start, Duration::from_millis(59_999));
            assert!(!peer.complete(peer.refresh()).await.unwrap());
            peer.assert_wire_count(1);
            peer.quiet();
            peer.advance(Duration::from_millis(1)).await;
            let second = peer.refresh();
            tokio::pin!(second);
            let (end, reply) = peer.receive(&mut second).await;
            assert_eq!(end - start, BALANCE_INTERVAL);
            balance_reply(reply, "1.0002", 9);
            assert!(peer.complete(second).await.unwrap());
            assert_eq!(peer.account().ts_event, source_time(9));
            peer.assert_wire_count(2);
            peer.quiet();
        }

        #[tokio::test(flavor = "current_thread", start_paused = true)]
        async fn failed_balance_attempt_consumes_allowance() {
            let mut peer = Peer::open().await;
            let initial = peer.edit(|ledger| {
                observe(ledger, "1.0001", 8);
                record(
                    ledger,
                    "debit",
                    fill(OrderSide::Buy, "0.10", "0.60", "0", 10),
                );
                ledger.observation().unwrap()
            });
            for (index, status) in [StatusCode::SERVICE_UNAVAILABLE, StatusCode::OK]
                .into_iter()
                .enumerate()
            {
                let pending = peer.refresh();
                tokio::pin!(pending);
                let (_, reply) = peer.receive(&mut pending).await;
                assert!(!peer.complete(peer.refresh()).await.unwrap());
                reply
                    .send((status, json!({"error": "balance unavailable"})))
                    .unwrap();
                assert!(peer.complete(pending).await.is_err());
                assert!(!peer.complete(peer.refresh()).await.unwrap());
                peer.assert_wire_count(index + 1);
                peer.quiet();
                peer.edit(|ledger| {
                    assert_cash(ledger, "0", "0.06", ["1.0001", "0.0600", "0.9401"]);
                    let observation = ledger.observation().unwrap();
                    assert_eq!(observation.source, initial.source);
                    assert_eq!(observation.observed_at, initial.observed_at);
                });
                peer.advance(BALANCE_INTERVAL).await;
            }
            let next = peer.refresh();
            tokio::pin!(next);
            let (_, reply) = peer.receive(&mut next).await;
            balance_reply(reply, "0.9401", 11);
            assert!(peer.complete(next).await.unwrap());
            assert_eq!(peer.account().ts_event, source_time(11));
            peer.edit(|ledger| assert_cash(ledger, "0", "0", ["0.9401", "0", "0.9401"]));
            peer.assert_wire_count(3);
            peer.quiet();
        }

        #[tokio::test(flavor = "current_thread", start_paused = true)]
        async fn concurrent_account_refresh_coalesces_while_inflight() {
            let mut peer = Peer::open().await;
            let first = peer.refresh();
            tokio::pin!(first);
            let (_, reply) = peer.receive(&mut first).await;
            peer.advance(BALANCE_INTERVAL).await;
            let concurrent = std::array::from_fn::<_, 8, _>(|_| peer.refresh());
            let results = Peer::wait(
                &mut peer.watchdog,
                "coalescing concurrent refreshes",
                futures_util::future::join_all(concurrent),
            )
            .await;
            for result in results {
                assert!(!result.unwrap());
            }
            peer.assert_wire_count(1);
            peer.quiet();
            balance_reply(reply, "1.0001", 8);
            assert!(peer.complete(first).await.unwrap());
            peer.account();
            peer.assert_wire_count(1);
            peer.quiet();
        }

        #[tokio::test(flavor = "current_thread", start_paused = true)]
        async fn idle_balance_refresh_skips_missed_intervals() {
            let mut peer = Peer::open().await;
            let initial = peer.refresh();
            tokio::pin!(initial);
            let (first, reply) = peer.receive(&mut initial).await;
            balance_reply(reply, "1.0001", 8);
            assert!(peer.complete(initial).await.unwrap());
            peer.account();
            peer.assert_wire_count(1);
            let idle = peer.refresh.clone().run_idle();
            tokio::pin!(idle);
            assert!(futures_util::poll!(&mut idle).is_pending());
            peer.advance(BALANCE_INTERVAL * 3).await;
            let (second, reply) = peer.receive(&mut idle).await;
            assert_eq!(second - first, BALANCE_INTERVAL * 3);
            peer.advance(BALANCE_INTERVAL / 2).await;
            balance_reply(reply, "1.0001", 9);
            let observation = peer.published(&mut idle).await;
            assert!(
                matches!(observation, ExecutionEvent::Account(state) if state.ts_event == source_time(9))
            );
            peer.assert_wire_count(2);
            peer.quiet();
            // A catch-up refresh could acquire the permit before Axum sees its request.
            assert_eq!(
                peer.refresh
                    .state
                    .lock()
                    .unwrap()
                    .balance_permit
                    .available_permits(),
                1,
            );
            // The timer rounds up to a millisecond tick. The explicit query test owns equality.
            peer.advance(BALANCE_INTERVAL / 2 + Duration::from_millis(1))
                .await;
            let (third, reply) = peer.receive(&mut idle).await;
            assert!(third - second >= BALANCE_INTERVAL);
            balance_reply(reply, "1.0001", 10);
            assert!(
                matches!(peer.published(&mut idle).await, ExecutionEvent::Account(state) if state.ts_event == source_time(10))
            );
            peer.assert_wire_count(3);
            peer.quiet();
            peer.refresh.cancellation.cancel();
            Peer::wait(&mut peer.watchdog, "stopping the idle refresh", idle).await;
        }

        #[tokio::test(flavor = "current_thread", start_paused = true)]
        async fn refresh_applies_current_holds_and_preserves_source_time() {
            let mut peer = Peer::open().await;
            let first = peer.refresh();
            tokio::pin!(first);
            let (_, reply) = peer.receive(&mut first).await;
            peer.edit(|ledger| {
                ledger
                    .reserve("resting".into(), amount("0.123456"))
                    .unwrap()
            });
            balance_reply(reply, "2.0002", 8);
            assert!(peer.complete(first).await.unwrap());
            let opening = peer.account();
            peer.edit(|ledger| {
                assert_cash(ledger, "0.123456", "0", ["2.0002", "0.123456", "1.876744"])
            });
            assert!(!peer.complete(peer.refresh()).await.unwrap());
            peer.quiet();
            peer.edit(|ledger| {
                assert_eq!(ledger.observation().unwrap().source, opening.ts_event);
                ledger.release("resting".into());
                ledger.reserve("resting".into(), amount("0.1200")).unwrap();
                observe(ledger, "1.0001", 8);
            });
            let a = fill(OrderSide::Buy, "0.10", "0.60", "0", 10);
            let b = fill(OrderSide::Sell, "0.10", "0.60", "0", 11);
            let c = fill(OrderSide::Buy, "0.10", "0.20", "0", 10);
            peer.edit(|ledger| {
                record(ledger, "A", a);
                record(ledger, "B", b);
                assert_cash(ledger, "0.1200", "0.1000", ["1.0001", "0.2200", "0.7801"]);
            });
            for (second, total, unsettled, locked, free) in [
                (11, "0.9401", "0.0600", "0.1800", "0.7601"),
                (10, "9.0000", "0.0600", "0.1800", "0.7601"),
                (11, "0.9401", "0.0400", "0.1600", "0.7801"),
                (12, "0.9101", "0", "0.1200", "0.7901"),
            ] {
                peer.advance(BALANCE_INTERVAL).await;
                if second == 12 {
                    peer.edit(|ledger| {
                        record(ledger, "D", fill(OrderSide::Buy, "0.10", "0.10", "0", 9));
                        assert_cash(ledger, "0.1200", "0.0500", ["0.9401", "0.1700", "0.7701"]);
                    });
                }
                let attempt = peer.refresh();
                tokio::pin!(attempt);
                let (_, reply) = peer.receive(&mut attempt).await;
                if total == "0.9401" && free == "0.7601" {
                    peer.edit(|ledger| {
                        record(ledger, "C", c);
                        assert_cash(ledger, "0.1200", "0.1200", ["1.0001", "0.2400", "0.7601"]);
                    });
                }
                balance_reply(reply, total, second);
                let result = peer.complete(attempt).await;
                if second == 10 {
                    assert!(result.is_err());
                    peer.quiet();
                } else {
                    assert!(result.unwrap());
                    assert_eq!(peer.account().ts_event, source_time(second));
                }
                peer.edit(|ledger| {
                    record(ledger, "A", a);
                    record(ledger, "C", c);
                    let total = if second == 10 { "0.9401" } else { total };
                    assert_cash(ledger, "0.1200", unsettled, [total, locked, free]);
                    assert_eq!(
                        ledger.observation().unwrap().source,
                        source_time(second.max(11))
                    );
                });
            }
            peer.assert_wire_count(5);
            peer.quiet();

            let session = {
                let mut state = peer.refresh.state.lock().unwrap();
                state.rebase();
                state.epoch = peer.refresh.ws.connection_epoch();

                assert!(!state.owner_account_ready());
                state.session.clone()
            };
            peer.advance(BALANCE_INTERVAL).await;
            let attempt = peer.refresh();
            tokio::pin!(attempt);
            let (_, reply) = peer.receive(&mut attempt).await;
            balance_reply(reply, "0.9101", 12);
            assert!(peer.complete(attempt).await.unwrap());
            let replacement = peer.account();
            {
                let mut state = peer.refresh.state.lock().unwrap();
                state.note_owner_account(Some(&session), &opening);
                assert!(!state.owner_account_ready());
                state.note_owner_account(Some(&session), &replacement);
                assert!(state.owner_account_ready());
            }
            peer.assert_wire_count(6);
            peer.quiet();
        }
    }
}
