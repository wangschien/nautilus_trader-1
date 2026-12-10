// -------------------------------------------------------------------------------------------------
//  Copyright (C) 2015-2026 Nautech Systems Pty Ltd. All rights reserved.
//  https://nautechsystems.io
//
//  Licensed under the GNU Lesser General Public License Version 3.0 (the "License");
//  you may not use this file except in compliance with the License.
//  You may obtain a copy of the License at https://www.gnu.org/licenses/lgpl-3.0.en.html
//
//  Unless required by applicable law or agreed to in writing, software
//  distributed under the License is distributed on an "AS IS" BASIS,
//  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
//  See the License for the specific language governing permissions and
//  limitations under the License.
// -------------------------------------------------------------------------------------------------

//! Opt-in proof driver for one populated pass. Design:144, roots 3 and 8.
//!
//! Idle unless [`arm`] runs. It does not wait on the owner thread, does not hydrate the
//! registry, and does not publish admission. A public readiness read stays a read
//! (Design:45, Design:57, Design:100, Design:148, root 6).

use std::{
    cell::RefCell,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
};

use nautilus_common::{
    live::sender::EventSender,
    messages::ExecutionEvent,
    msgbus::{self, switchboard::MessagingSwitchboard},
};
use nautilus_model::events::OrderEventAny;

thread_local! {
    static PROOF: RefCell<Option<Arc<Mutex<Proof>>>> = const { RefCell::new(None) };
    static GENERATION: AtomicU64 = const { AtomicU64::new(0) };
}

struct Proof {
    generation: u64,
    tx: tokio::sync::mpsc::UnboundedSender<ExecutionEvent>,
    real: Option<EventSender<ExecutionEvent>>,
    hold_orders: bool,
    held: Vec<ExecutionEvent>,
    pending: Vec<ExecutionEvent>,
    forwarded_orders: u64,
    forwarded_ids: Vec<String>,
    forwarded_trades: Vec<String>,
    prepare_gate: bool,
    prepare_entered: u64,
    /// Trade ids collected by the pass now waiting at the prepare gate. Design:144, root 3.
    prepared: Vec<String>,
    worker_gate: bool,
    gate_after_decision: bool,
    deferred_application: bool,
    manager: Option<Arc<AtomicU64>>,
    hold_timer: bool,
    polls: u64,
    decisions: Vec<PassRecord>,
    binder: Option<Arc<dyn Fn() -> RegistryFacts + Send + Sync>>,
    refresh: Option<Arc<dyn Fn() + Send + Sync>>,
}

fn share_arc() -> Option<Arc<Mutex<Proof>>> {
    PROOF.with(|slot| slot.borrow().clone())
}

fn with_proof<T>(f: impl FnOnce(&mut Proof) -> T) -> Option<T> {
    share_arc().map(|proof| f(&mut proof.lock().expect("proof lock")))
}

/// Handle captured by the client whose worker runs on the shared runtime.
///
/// The test thread and that worker are not the same thread. Connect copies this
/// handle; other clients do not see it. Design:144, root 8.
#[derive(Clone)]
pub(crate) struct SharedProof(Arc<Mutex<Proof>>);

pub(crate) fn share() -> Option<SharedProof> {
    share_arc().map(SharedProof)
}

impl SharedProof {
    pub(crate) fn note_prepared(&self, trades: &[String]) {
        self.0.lock().expect("proof lock").prepared = trades.to_vec();
    }

    pub(crate) fn worker_gate_armed(&self) -> bool {
        self.0.lock().expect("proof lock").worker_gate
    }

    pub(crate) fn note_deferred_application(&self) {
        self.0.lock().expect("proof lock").deferred_application = true;
    }

    pub(crate) fn take_deferred_application(&self) -> bool {
        std::mem::take(&mut self.0.lock().expect("proof lock").deferred_application)
    }

    /// Stop between prepare and apply. The lock is not held across the yield. Design:144, root 3.
    pub(crate) async fn yield_prepare_gate(&self) {
        {
            let mut proof = self.0.lock().expect("proof lock");
            if !proof.prepare_gate {
                return;
            }
            proof.prepare_entered += 1;
        }
        while self.0.lock().expect("proof lock").prepare_gate {
            tokio::task::yield_now().await;
        }
    }

    /// Stop before the next decision. The lock is not held across the yield. Design:144, root 8.
    pub(crate) async fn yield_worker_gate(&self) {
        if !self.worker_gate_armed() {
            return;
        }
        while self.worker_gate_armed() {
            tokio::task::yield_now().await;
        }
    }

    pub(crate) fn record_worker_decision(&self, outcome: &str, complete: bool, continuation: &str) {
        let binder = self.0.lock().expect("proof lock").binder.clone();
        let Some(binder) = binder else {
            return;
        };
        // The binder takes the registry lock. Do not hold the proof lock across it.
        let facts = binder();
        let mut proof = self.0.lock().expect("proof lock");
        let manager = proof
            .manager
            .as_ref()
            .map(|counter| counter.load(Ordering::SeqCst))
            .unwrap_or(0);
        // Arm before the node drain can wake the next decision. Design:144, root 8.
        if proof.gate_after_decision {
            proof.gate_after_decision = false;
            proof.worker_gate = true;
        }
        proof.decisions.push(PassRecord {
            outcome: outcome.to_owned(),
            complete,
            continuation: continuation.to_owned(),
            facts,
            manager,
        });
    }
}

/// Registry facts for one reading. Attempt and lookback stay precise. Design:144.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct RowRecord {
    pub client: String,
    pub trade: String,
    pub state: String,
    pub attempt: String,
    pub proof: String,
    pub lookback: u64,
    pub order_included: bool,
    pub net_included: bool,
    pub verification_due: bool,
}

/// Current registry, window, and admission. Not a worker decision by itself.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct RegistryFacts {
    pub ready: bool,
    pub session: String,
    pub epoch: Option<(u64, u64)>,
    pub window: u64,
    pub debt: bool,
    pub floor: Option<u64>,
    pub rows: Vec<RowRecord>,
}

/// One worker return, paired with the registry at that return. Design:144.
#[derive(Clone, Debug)]
pub struct PassRecord {
    pub outcome: String,
    pub complete: bool,
    pub continuation: String,
    pub facts: RegistryFacts,
    /// Raw manager fills at this worker return. Design:144, root 8.
    pub manager: u64,
}

/// Install the driver on this thread. Design:144.
pub fn arm() {
    disarm();
    let generation = GENERATION.with(|counter| counter.fetch_add(1, Ordering::Relaxed) + 1);
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
    PROOF.with(|slot| {
        *slot.borrow_mut() = Some(Arc::new(Mutex::new(Proof {
            generation,
            tx,
            real: None,
            hold_orders: true,
            held: Vec::new(),
            pending: Vec::new(),
            forwarded_orders: 0,
            forwarded_ids: Vec::new(),
            forwarded_trades: Vec::new(),
            prepare_gate: false,
            prepare_entered: 0,
            prepared: Vec::new(),
            worker_gate: false,
            gate_after_decision: false,
            deferred_application: false,
            manager: None,
            hold_timer: false,
            polls: 0,
            decisions: Vec::new(),
            binder: None,
            refresh: None,
        })));
    });
    tokio::spawn(forward_loop(rx, generation));
}

/// Drop the driver. Later clients use the real sender. Design:144.
pub fn disarm() {
    PROOF.with(|slot| {
        *slot.borrow_mut() = None;
    });
}

pub fn armed() -> bool {
    PROOF.with(|slot| slot.borrow().is_some())
}

/// When true, order events stay in the fixture FIFO. Account events still forward.
pub fn set_hold_orders(hold: bool) {
    with_proof(|proof| proof.hold_orders = hold);
}

/// Skip the owner timer's cache hydration until reconnect restore. Design:57, root 6.
pub fn set_hold_timer(hold: bool) {
    with_proof(|proof| proof.hold_timer = hold);
}

pub fn hold_timer() -> bool {
    with_proof(|proof| proof.hold_timer).unwrap_or(false)
}

/// Yield between prepare and apply. Design:144, root 3.
pub fn set_prepare_gate(hold: bool) {
    with_proof(|proof| proof.prepare_gate = hold);
}

pub fn prepare_entered() -> u64 {
    with_proof(|proof| proof.prepare_entered).unwrap_or(0)
}

/// Trades in the snapshot of the pass that last reached the prepare gate. Design:144, root 3.
pub fn prepared_trades() -> Vec<String> {
    with_proof(|proof| proof.prepared.clone()).unwrap_or_default()
}

/// Yield before the next worker decision. Outside the registry lock. Design:144, root 8.
pub fn set_worker_gate(hold: bool) {
    with_proof(|proof| proof.worker_gate = hold);
}

pub fn worker_gate_armed() -> bool {
    with_proof(|proof| proof.worker_gate).unwrap_or(false)
}

/// The next worker return arms the gate before the node can drain. Design:144, root 8.
///
/// The send itself is not gated. The following decision is.
pub fn hold_worker_after_next_decision() {
    with_proof(|proof| proof.gate_after_decision = true);
}

/// Manager fill count sampled into each worker return. Design:144, root 8.
pub fn set_manager_counter(counter: Arc<AtomicU64>) {
    with_proof(|proof| proof.manager = Some(counter));
}

/// Count a public readiness poll. The poll itself changes nothing. Design:148, root 6.
pub(crate) fn note_poll() {
    with_proof(|proof| proof.polls += 1);
}

pub fn polls() -> u64 {
    with_proof(|proof| proof.polls).unwrap_or(0)
}

pub(crate) fn emitter_sender() -> Option<tokio::sync::mpsc::UnboundedSender<ExecutionEvent>> {
    with_proof(|proof| proof.tx.clone())
}

pub(crate) fn bind_real_sender(sender: EventSender<ExecutionEvent>) {
    let pending = with_proof(|proof| {
        proof.real = Some(sender.clone());
        std::mem::take(&mut proof.pending)
    })
    .unwrap_or_default();
    for event in pending {
        deliver(&sender, event);
    }
}

pub(crate) fn install_binder(binder: Arc<dyn Fn() -> RegistryFacts + Send + Sync>) {
    with_proof(|proof| proof.binder = Some(binder));
}

pub(crate) fn set_refresh(refresh: Arc<dyn Fn() + Send + Sync>) {
    with_proof(|proof| proof.refresh = Some(refresh));
}

/// Ask the current worker for one covering read. Design:144.
pub fn refresh() {
    let hook = with_proof(|proof| proof.refresh.clone()).flatten();
    if let Some(hook) = hook {
        hook();
    }
}

pub fn decisions() -> Vec<PassRecord> {
    with_proof(|proof| proof.decisions.clone()).unwrap_or_default()
}

/// Registry now, after the engine has returned and while the worker is still gated.
pub fn facts() -> Option<RegistryFacts> {
    current_facts()
}

pub fn held_count() -> usize {
    with_proof(|proof| proof.held.len()).unwrap_or(0)
}

pub fn forwarded_orders() -> u64 {
    with_proof(|proof| proof.forwarded_orders).unwrap_or(0)
}

pub fn forwarded_ids() -> Vec<String> {
    with_proof(|proof| proof.forwarded_ids.clone()).unwrap_or_default()
}

pub fn forwarded_trades() -> Vec<String> {
    with_proof(|proof| proof.forwarded_trades.clone()).unwrap_or_default()
}

pub fn held_fills() -> Vec<(String, String)> {
    with_proof(|proof| {
        proof
            .held
            .iter()
            .filter_map(|event| {
                let ExecutionEvent::Order(OrderEventAny::Filled(fill)) = event else {
                    return None;
                };
                Some((fill.trade_id.to_string(), fill.event_id.to_string()))
            })
            .collect()
    })
    .unwrap_or_default()
}

/// Deliver one held fill through the node's real sender. Design:144, root 8.
pub fn forward_trade(trade: &str) -> Option<String> {
    let event = with_proof(|proof| {
        let pos = proof.held.iter().position(|event| {
            matches!(
                event,
                ExecutionEvent::Order(OrderEventAny::Filled(fill)) if fill.trade_id.to_string() == trade
            )
        })?;
        Some(proof.held.remove(pos))
    })??;
    let id = match &event {
        ExecutionEvent::Order(OrderEventAny::Filled(fill)) => fill.event_id.to_string(),
        _ => String::new(),
    };
    forward_now(event);
    Some(id)
}

fn current_facts() -> Option<RegistryFacts> {
    let binder = with_proof(|proof| proof.binder.clone())??;
    Some(binder())
}

fn forward_now(event: ExecutionEvent) {
    let is_order = matches!(event, ExecutionEvent::Order(_));
    let filled = match &event {
        ExecutionEvent::Order(OrderEventAny::Filled(fill)) => {
            Some((fill.event_id.to_string(), fill.trade_id.to_string()))
        }
        _ => None,
    };
    let sender = with_proof(|proof| {
        if is_order {
            proof.forwarded_orders += 1;
            if let Some((id, trade)) = filled {
                proof.forwarded_ids.push(id);
                proof.forwarded_trades.push(trade);
            }
        }
        proof.real.clone()
    })
    .flatten();
    if let Some(sender) = sender {
        deliver(&sender, event);
    }
}

/// Account events also update the portfolio. A test-driven connect holds the engine
/// borrow, so the node cannot be the task that applies them. The cache write is the
/// same endpoint the runner uses, and a repeated event id is idempotent.
/// Design:99, Design:144, root 6.
fn deliver(sender: &EventSender<ExecutionEvent>, event: ExecutionEvent) {
    if let ExecutionEvent::Account(account) = &event {
        msgbus::send_account_state(MessagingSwitchboard::portfolio_update_account(), account);
    }
    let _ = sender.send(event);
}

async fn forward_loop(
    mut rx: tokio::sync::mpsc::UnboundedReceiver<ExecutionEvent>,
    generation: u64,
) {
    while let Some(event) = rx.recv().await {
        let Some(shared) = share_arc() else {
            break;
        };
        let action = {
            let mut proof = shared.lock().expect("proof lock");
            if proof.generation != generation {
                Action::Drop
            } else {
                let order = matches!(event, ExecutionEvent::Order(_));
                if order && proof.hold_orders {
                    proof.held.push(event);
                    Action::Keep
                } else if proof.real.is_none() {
                    proof.pending.push(event);
                    Action::Keep
                } else {
                    Action::Send(event)
                }
            }
        };
        match action {
            Action::Send(event) => forward_now(event),
            Action::Drop => break,
            Action::Keep => {}
        }
    }
}

enum Action {
    Keep,
    Send(ExecutionEvent),
    Drop,
}
