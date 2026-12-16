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
    sync::{Arc, Mutex, OnceLock, Weak},
};

use nautilus_common::{cache::Cache, live::sender::EventSender, messages::DataEvent};
use nautilus_core::{UUID4, UnixNanos, time::get_atomic_clock_realtime};
use nautilus_model::{
    accounts::AccountAny,
    data::{Data, InstrumentClose},
    identifiers::{AccountId, ClientOrderId, InstrumentId},
    orders::{Order, OrderAny},
    reports::{FillReport, OrderStatusReport},
    types::Quantity,
};
use rust_decimal::Decimal;

use super::{PrivateState, fill_registry::FillRegistry};
use crate::websocket::client::KalshiWebSocketClient;

static SCOPES: OnceLock<Mutex<Vec<Scope>>> = OnceLock::new();

type CheckEpoch<'a> = dyn Fn() -> bool + 'a;
type Publish<'a> = dyn Fn(&CheckEpoch<'_>) -> anyhow::Result<bool> + 'a;
type HoldEpoch =
    dyn Fn(Option<&KalshiWebSocketClient>, &Publish<'_>) -> anyhow::Result<bool> + Send + Sync;

struct Scope {
    id: UUID4,
    sender: EventSender<DataEvent>,
    barrier: Weak<Mutex<SettlementBarrier>>,
    registry: Weak<Mutex<FillRegistry>>,
    // A handle to the execution client's installed socket, replaced with its session.
    transport: Option<KalshiWebSocketClient>,
    hold_epoch: Box<HoldEpoch>,
}

#[derive(Debug)]
pub(super) struct Registration(UUID4);

impl Registration {
    pub(super) fn native(
        sender: EventSender<DataEvent>,
        private: &Arc<Mutex<PrivateState>>,
        transport: Option<KalshiWebSocketClient>,
    ) -> Self {
        let (barrier, registry) = {
            let state = private.lock().expect("private state lock");
            (
                Arc::downgrade(&state.barrier),
                Arc::downgrade(&state.registry),
            )
        };
        let private = Arc::downgrade(private);
        let hold_epoch: Box<HoldEpoch> = Box::new(
            move |transport: Option<&KalshiWebSocketClient>, publish: &Publish<'_>| {
                let Some(private) = private.upgrade() else {
                    return Ok(false);
                };
                let state = private.lock().expect("private state lock");
                let Some(transport) = transport else {
                    return publish(&|| false);
                };
                transport.with_held_epoch(|sample| {
                    publish(&|| state.epoch.is_some() && sample() == state.epoch)
                })
            },
        );
        Self::register(sender, barrier, registry, transport, hold_epoch)
    }

    fn register(
        sender: EventSender<DataEvent>,
        barrier: Weak<Mutex<SettlementBarrier>>,
        registry: Weak<Mutex<FillRegistry>>,
        transport: Option<KalshiWebSocketClient>,
        hold_epoch: Box<HoldEpoch>,
    ) -> Self {
        let id = UUID4::new();
        let mut scopes = SCOPES
            .get_or_init(Default::default)
            .lock()
            .expect("settlement registry lock");
        scopes.retain(|scope| !scope.sender.is_closed());
        scopes.push(Scope {
            id,
            sender,
            barrier,
            registry,
            transport,
            hold_epoch,
        });

        Self(id)
    }

    pub(super) fn set_transport(&self, transport: Option<KalshiWebSocketClient>) {
        let mut scopes = SCOPES
            .get_or_init(Default::default)
            .lock()
            .expect("settlement registry lock");

        if let Some(scope) = scopes.iter_mut().find(|scope| scope.id == self.0) {
            scope.transport = transport;
        }
    }
}

impl Drop for Registration {
    fn drop(&mut self) {
        let mut scopes = SCOPES
            .get_or_init(Default::default)
            .lock()
            .expect("settlement registry lock");

        if let Some(scope) = scopes.iter_mut().find(|scope| scope.id == self.0) {
            scope.transport = None;

            if let Some(barrier) = scope.barrier.upgrade() {
                barrier.lock().expect("settlement barrier lock").block();
            }
        }
    }
}

#[derive(Debug, Default)]
pub(super) struct SettlementBarrier {
    session: String,
    observed: bool,
    blocked: bool,
    tracked: HashSet<InstrumentId>,
    receipts: HashMap<ClientOrderId, Receipt>,
    seals: HashMap<InstrumentId, Seal>,
}

/// Per-order cumulative and terminal requirements. Owned fill identity lives in the registry.
///
/// Design:592. `Receipt.trades` is not a second obligation list.
#[derive(Debug)]
struct Receipt {
    start: UnixNanos,
    instrument_id: InstrumentId,
    filled: Quantity,
    terminal: bool,
}

#[derive(Debug)]
struct Seal {
    value: Decimal,
    timestamp: UnixNanos,
    // Signed exposure and when this settlement's execution evidence was first installed
    exposure: Option<(Decimal, UnixNanos)>,
    prepared: bool,
    received: bool,
    released: bool,
    requested: bool,
}

impl SettlementBarrier {
    pub(super) fn invalidate(&mut self, session: &str) {
        self.session = session.to_owned();
        self.observed = false;

        for seal in self.seals.values_mut() {
            seal.received = false;
        }
    }

    pub(super) fn track(&mut self, id: InstrumentId) {
        self.tracked.insert(id);
    }

    pub(super) fn receipt(&mut self, order: &OrderAny) {
        self.track(order.instrument_id());
        self.receipts.insert(
            order.client_order_id(),
            Receipt {
                start: order.ts_init(),
                instrument_id: order.instrument_id(),
                filled: order.filled_qty(),
                terminal: order.is_closed(),
            },
        );
    }

    /// Cumulative order receipts pull the window back. Fill debt is pinned by the caller
    /// from the registry before this runs. Design:592, Design:68.
    pub(super) fn recovery_start(&self, start: UnixNanos) -> UnixNanos {
        self.receipts
            .values()
            .fold(start, |start, receipt| start.min(receipt.start))
    }

    pub(super) fn sealed(&self, id: InstrumentId) -> bool {
        self.seals
            .get(&id)
            .is_some_and(|seal| seal.exposure.is_some() || seal.released)
    }

    pub(super) fn block(&mut self) {
        self.blocked = true;
        self.observed = false;
    }

    pub(super) fn is_blocked(&self) -> bool {
        self.blocked
    }

    /// Remove a refused close so a later pre-settlement read is not treated as final.
    ///
    /// `request` records a seal even when it returns false. Recovery then requires
    /// finalized market metadata for every unreleased request. A released seal stays.
    #[cfg(test)]
    pub(super) fn withdraw_unreleased(&mut self, id: InstrumentId) {
        if self.seals.get(&id).is_some_and(|seal| !seal.released) {
            self.seals.remove(&id);
        }
    }

    pub(super) fn requested(&self) -> Vec<(InstrumentId, Decimal, UnixNanos)> {
        self.seals
            .iter()
            .filter(|(id, seal)| self.tracked.contains(id) && !seal.released)
            .map(|(id, seal)| (*id, seal.value, seal.timestamp))
            .collect()
    }

    pub(super) fn unprepared(&self) -> impl Iterator<Item = (InstrumentId, Decimal, UnixNanos)> + '_ {
        self.seals
            .iter()
            .filter(|(id, seal)| self.tracked.contains(id) && !seal.released && !seal.prepared)
            .map(|(id, seal)| (*id, seal.value, seal.timestamp))
    }

    pub(super) fn check_signature(
        &mut self,
        id: InstrumentId,
        value: Decimal,
        timestamp: UnixNanos,
    ) -> anyhow::Result<()> {
        if self
            .seals
            .get(&id)
            .is_some_and(|seal| seal.value != value || seal.timestamp != timestamp)
        {
            self.block();
            anyhow::bail!("settlement signature changed");
        }

        Ok(())
    }

    pub(super) fn prepare(
        &mut self,
        id: InstrumentId,
        value: Decimal,
        timestamp: UnixNanos,
        exposure: Decimal,
    ) -> anyhow::Result<()> {
        self.check_signature(id, value, timestamp)?;

        let seal = self.seals.entry(id).or_insert(Seal {
            value,
            timestamp,
            exposure: None,
            prepared: false,
            received: false,
            released: false,
            requested: false,
        });

        if seal.exposure.is_none() {
            seal.exposure = Some((exposure, get_atomic_clock_realtime().get_time_ns()));
        }

        seal.prepared = true;
        Ok(())
    }

    /// `open_fills` is the registry's unresolved fill instruments. Design:592.
    pub(super) fn observe(
        &mut self,
        cache: &Cache,
        account: AccountId,
        open_fills: &HashSet<InstrumentId>,
        due_cash: Option<nautilus_core::UUID4>,
    ) -> Option<String> {
        for id in &self.tracked {
            if let Some(close) = cache.instrument_close(id) {
                self.seals.entry(*id).or_insert(Seal {
                    value: close.close_price.as_decimal(),
                    timestamp: close.ts_event,
                    exposure: Some((Decimal::ZERO, UnixNanos::default())),
                    prepared: false,
                    received: false,
                    released: true,
                    requested: false,
                });
            }
        }

        let info = match cache.account(&account).as_deref() {
            Some(AccountAny::Cash(cash))
                if !cash.base.calculate_account_state && !cash.allow_borrowing =>
            {
                cash.base.base_last_event()
                    .filter(|event| due_cash.is_none_or(|id| event.event_id == id))
                    .and_then(|event| event.info)
            }
            _ => None,
        };
        let session = info
            .as_ref()
            .and_then(|info| info.get("kalshi_session"))
            .and_then(serde_json::Value::as_str);
        self.observed = session == Some(self.session.as_str());
        let sampled_at = info
            .as_ref()
            .and_then(|info| info.get("kalshi_balance_sampled_at"))
            .and_then(serde_json::Value::as_u64)
            .map(UnixNanos::from);

        self.receipts.retain(|id, receipt| {
            !cache.order_ref(id).is_some_and(|order| {
                order.instrument_id() == receipt.instrument_id
                    && order.filled_qty() >= receipt.filled
                    && (!receipt.terminal || order.is_closed())
            })
        });

        for (id, seal) in &mut self.seals {
            let net: Decimal = cache
                .positions_open(None, Some(id), None, Some(&account), None)
                .iter()
                .map(|position| position.signed_decimal_qty())
                .sum();
            let fills_open = open_fills.contains(id);
            seal.received = !self
                .receipts
                .values()
                .any(|receipt| receipt.instrument_id == *id)
                && !fills_open
                && seal.exposure.is_some_and(|(exposure, prepared_at)| {
                    let payable = exposure > Decimal::ZERO && seal.value > Decimal::ZERO
                        || exposure < Decimal::ZERO && seal.value < Decimal::ONE;
                    exposure == net
                        && (!payable || sampled_at.is_some_and(|sample| sample > prepared_at))
                });
            if let Some(close) = cache.instrument_close(id) {
                if close.close_price.as_decimal() != seal.value || close.ts_event != seal.timestamp
                {
                    self.blocked = true;
                }

                seal.received = net.is_zero()
                    && !self
                        .receipts
                        .values()
                        .any(|receipt| receipt.instrument_id == *id);
                seal.received &= !fills_open;
                seal.released = true;
            }
        }
        session.map(str::to_owned)
    }

    /// Track the instrument. The fill obligation itself is the registry row. Design:592.
    pub(super) fn admit_fill(&mut self, fill: &FillReport) {
        self.track(fill.instrument_id);
    }

    pub(super) fn admit_order(&mut self, report: &OrderStatusReport) {
        self.track(report.instrument_id);
        if let Some(id) = report.client_order_id {
            let receipt = self.receipts.entry(id).or_insert(Receipt {
                start: report.ts_accepted,
                instrument_id: report.instrument_id,
                filled: report.filled_qty,
                terminal: false,
            });

            receipt.filled = receipt.filled.max(report.filled_qty);
        }
    }

    fn request(&mut self, close: InstrumentClose, registry: &FillRegistry) -> anyhow::Result<bool> {
        let seal = self.seals.entry(close.instrument_id).or_insert(Seal {
            value: close.close_price.as_decimal(),
            timestamp: close.ts_event,
            exposure: None,
            prepared: false,
            received: false,
            released: false,
            requested: false,
        });

        anyhow::ensure!(
            seal.value == close.close_price.as_decimal() && seal.timestamp == close.ts_event,
            "final close contradicts execution settlement"
        );
        let tracked = self.tracked.contains(&close.instrument_id);
        if tracked && !seal.prepared && !seal.released && !seal.requested {
            seal.requested = true;
            registry.request_evidence();
        }
        Ok(!self.blocked && self.observed
            && (!tracked || (seal.prepared || seal.released) && seal.received))
    }
}

pub(crate) fn publish_close(
    sender: &EventSender<DataEvent>,
    close: InstrumentClose,
) -> anyhow::Result<bool> {
    // Keep scope membership and installed transports stable through enqueue.
    let scopes = SCOPES
        .get_or_init(Default::default)
        .lock()
        .expect("settlement registry lock");
    let matching: Vec<_> = scopes
        .iter()
        .filter(|scope| scope.sender.same_channel(sender))
        .collect();
    let upgraded: Option<Vec<_>> = matching
        .iter()
        .map(|scope| scope.barrier.upgrade().zip(scope.registry.upgrade()))
        .collect();

    let Some(upgraded) = upgraded else {
        return Ok(false);
    };

    with_scope_epochs(&matching, &|| true, &|current| {
        publish_if_ready(sender, close, &upgraded, current)
    })
}

fn with_scope_epochs(
    scopes: &[&Scope],
    current: &CheckEpoch<'_>,
    publish: &Publish<'_>,
) -> anyhow::Result<bool> {
    let Some((scope, remaining)) = scopes.split_first() else {
        return publish(current);
    };

    // Each private state precedes its producer. Nest in registration order so
    // each guard stays held while later scopes are checked and the close is queued.
    (scope.hold_epoch)(scope.transport.as_ref(), &|check| {
        with_scope_epochs(remaining, &|| current() && check(), publish)
    })
}

fn publish_if_ready(
    sender: &EventSender<DataEvent>,
    close: InstrumentClose,
    scopes: &[(Arc<Mutex<SettlementBarrier>>, Arc<Mutex<FillRegistry>>)],
    current: &CheckEpoch<'_>,
) -> anyhow::Result<bool> {
    // Every matching barrier, then every matching registry, in registration order.
    let mut barriers: Vec<_> = scopes
        .iter()
        .map(|(barrier, _)| barrier.lock().expect("settlement barrier lock"))
        .collect();
    let registries: Vec<_> = scopes
        .iter()
        .map(|(_, registry)| registry.lock().expect("fill registry"))
        .collect();
    let mut allowed = true;

    for (state, registry) in barriers.iter_mut().zip(&registries) {
        allowed &= state.request(close, registry)?;
    }

    for registry in &registries {
        if registry.has_identity_conflict()
            || registry
                .open_fill_instruments()
                .contains(&close.instrument_id)
        {
            allowed = false;
        }
    }

    // Network mode can change independently of the producer mutex.
    if !allowed || !current() {
        return Ok(false);
    }

    sender
        .send(DataEvent::Data(Data::InstrumentClose(close)))
        .map_err(|_| anyhow::anyhow!("close event receiver closed"))?;

    for state in &mut barriers {
        state
            .seals
            .get_mut(&close.instrument_id)
            .expect("requested close")
            .released = true;
    }

    Ok(true)
}

#[cfg(test)]
mod tests {
    use nautilus_model::{enums::InstrumentCloseType, types::Price};
    use rstest::rstest;

    use super::*;

    impl Registration {
        // Existing barrier proofs use synthetic scopes without a transport. Native
        // registrations always exercise the production epoch guard.
        pub(in crate::execution) fn new(
            sender: EventSender<DataEvent>,
            barrier: &Arc<Mutex<SettlementBarrier>>,
            registry: &Arc<Mutex<FillRegistry>>,
        ) -> Self {
            Self::register(
                sender,
                Arc::downgrade(barrier),
                Arc::downgrade(registry),
                None,
                Box::new(|_, publish| publish(&|| true)),
            )
        }
    }

    fn close() -> InstrumentClose {
        InstrumentClose::new(
            "DEMO.KALSHI".into(),
            Price::from("0.420000"),
            InstrumentCloseType::ContractExpired,
            UnixNanos::from(123),
            UnixNanos::from(456),
        )
    }

    #[rstest]
    fn all_scopes_on_the_data_channel_must_authorize_a_close() {
        let (sender, mut output) = tokio::sync::mpsc::unbounded_channel();
        let sender: EventSender<_> = sender.into();
        let first = Arc::new(Mutex::new(SettlementBarrier::default()));
        let second = Arc::new(Mutex::new(SettlementBarrier::default()));
        let first_registry = FillRegistry::shared();
        let second_registry = FillRegistry::shared();
        let first_registration = Registration::new(sender.clone(), &first, &first_registry);
        let second_registration = Registration::new(sender.clone(), &second, &second_registry);
        first.lock().unwrap().observed = true;
        assert!(!publish_close(&sender, close()).unwrap());
        assert!(output.try_recv().is_err());
        second.lock().unwrap().observed = true;
        assert!(publish_close(&sender, close()).unwrap());
        assert!(
            matches!(output.try_recv().unwrap(), DataEvent::Data(Data::InstrumentClose(actual)) if actual == close())
        );
        second.lock().unwrap().invalidate("new session");
        assert!(!publish_close(&sender, close()).unwrap());
        drop(second_registration);
        assert!(!publish_close(&sender, close()).unwrap());
        drop(second);
        assert!(!publish_close(&sender, close()).unwrap());
        drop(first_registration);
        assert!(output.try_recv().is_err());
    }

    #[rstest]
    fn a_data_only_channel_does_not_inherit_another_channels_barrier() {
        let (first, _first_output) = tokio::sync::mpsc::unbounded_channel();
        let first: EventSender<_> = first.into();
        let barrier = Arc::new(Mutex::new(SettlementBarrier::default()));
        let registry = FillRegistry::shared();
        let _registration = Registration::new(first, &barrier, &registry);
        let (second, mut output) = tokio::sync::mpsc::unbounded_channel();
        let second: EventSender<_> = second.into();
        assert!(publish_close(&second, close()).unwrap());
        assert!(
            matches!(output.try_recv().unwrap(), DataEvent::Data(Data::InstrumentClose(actual)) if actual == close())
        );
        assert!(output.try_recv().is_err());
    }

    #[rstest]
    fn a_failed_close_send_does_not_seal_untracked_execution() {
        let (sender, output) = tokio::sync::mpsc::unbounded_channel();
        let sender: EventSender<_> = sender.into();
        let barrier = Arc::new(Mutex::new(SettlementBarrier::default()));
        let registry = FillRegistry::shared();
        let _registration = Registration::new(sender.clone(), &barrier, &registry);
        barrier.lock().unwrap().observed = true;
        drop(output);
        assert_eq!(
            publish_close(&sender, close()).unwrap_err().to_string(),
            "close event receiver closed"
        );
        assert!(!barrier.lock().unwrap().sealed(close().instrument_id));
    }

    fn assert_observed_close_withheld(trade_id: &str, empty_scope: bool) {
        let (sender, mut output) = tokio::sync::mpsc::unbounded_channel();
        let sender: EventSender<_> = sender.into();
        let barrier = Arc::new(Mutex::new(SettlementBarrier::default()));
        barrier.lock().unwrap().observed = true;
        let registry = FillRegistry::shared();
        let _registration = Registration::new(sender.clone(), &barrier, &registry);
        registry.lock().unwrap().retain_rest(
            "fill-t2",
            trade_id,
            "DEMO",
            "order-a",
            UnixNanos::from(1),
            None,
        );
        let targets = registry.lock().unwrap().open_fill_instruments();
        assert_eq!(targets.is_empty(), empty_scope);
        assert!(!publish_close(&sender, close()).unwrap());
        assert!(output.try_recv().is_err());
        assert!(!barrier.lock().unwrap().sealed(close().instrument_id));
    }

    #[rstest]
    fn fill_debt_on_the_close_instrument_withholds_publication() {
        assert_observed_close_withheld("fill-t2", false);

        let (other_sender, mut other_output) = tokio::sync::mpsc::unbounded_channel();
        let other_sender: EventSender<_> = other_sender.into();
        let other_barrier = Arc::new(Mutex::new(SettlementBarrier::default()));
        other_barrier.lock().unwrap().observed = true;
        let other_registry = FillRegistry::shared();
        let _other_registration =
            Registration::new(other_sender.clone(), &other_barrier, &other_registry);
        other_registry.lock().unwrap().retain_rest(
            "fill-u",
            "fill-u",
            "OTHER",
            "order-b",
            UnixNanos::from(1),
            None,
        );
        assert!(publish_close(&other_sender, close()).unwrap());
        assert!(matches!(
            other_output.try_recv().unwrap(),
            DataEvent::Data(Data::InstrumentClose(actual)) if actual == close()
        ));

        let (shared, mut shared_output) = tokio::sync::mpsc::unbounded_channel();
        let shared: EventSender<_> = shared.into();
        let clean_barrier = Arc::new(Mutex::new(SettlementBarrier::default()));
        let debt_barrier = Arc::new(Mutex::new(SettlementBarrier::default()));
        clean_barrier.lock().unwrap().observed = true;
        debt_barrier.lock().unwrap().observed = true;
        let clean_registry = FillRegistry::shared();
        let debt_registry = FillRegistry::shared();
        debt_registry.lock().unwrap().retain_rest(
            "fill-t2",
            "fill-t2",
            "DEMO",
            "order-a",
            UnixNanos::from(2),
            None,
        );
        let _clean = Registration::new(shared.clone(), &clean_barrier, &clean_registry);
        let _debt = Registration::new(shared.clone(), &debt_barrier, &debt_registry);
        assert!(!publish_close(&shared, close()).unwrap());
        assert!(shared_output.try_recv().is_err());
        assert!(!clean_barrier.lock().unwrap().sealed(close().instrument_id));
        assert!(!debt_barrier.lock().unwrap().sealed(close().instrument_id));
    }

    #[rstest]
    fn limited_identity_conflict_withholds_observed_close() {
        assert_observed_close_withheld("trade-t2", true);
    }

    #[rstest]
    fn pending_closes_remain_requested_across_invalidations() {
        let mut barrier = SettlementBarrier::default();
        let close = close();
        barrier.track(close.instrument_id);
        assert!(!barrier.request(close, &FillRegistry::new()).unwrap());
        let expected = vec![(
            close.instrument_id,
            close.close_price.as_decimal(),
            close.ts_event,
        )];
        assert_eq!(barrier.requested(), expected);
        barrier.invalidate("next session");
        assert_eq!(barrier.requested(), expected);
    }

    #[rstest]
    fn cached_close_replay_uses_current_receipts_without_metadata_revalidation() {
        let mut cache = Cache::default();
        let close = close();
        cache.add_instrument_close(close).unwrap();
        let mut barrier = SettlementBarrier::default();
        barrier.track(close.instrument_id);
        barrier.invalidate("reconnected");
        barrier.observe(&cache, "KALSHI-001".into(), &HashSet::new(), None);
        barrier.observed = true;
        assert!(barrier.request(close, &FillRegistry::new()).unwrap());
        assert_eq!(barrier.requested(), Vec::new());
        assert!(barrier.sealed(close.instrument_id));
        barrier.receipts.insert(
            "pending".into(),
            Receipt {
                start: UnixNanos::from(1),
                instrument_id: close.instrument_id,
                filled: Quantity::from("0.01"),
                terminal: false,
            },
        );

        barrier.observe(&cache, "KALSHI-001".into(), &HashSet::new(), None);
        barrier.observed = true;
        assert!(!barrier.request(close, &FillRegistry::new()).unwrap());
    }
}
