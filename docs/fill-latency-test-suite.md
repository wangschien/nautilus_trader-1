# Fill latency test suite (#289)

Base: `kalshi-live` ae72bb2bb7d8b2bf95e7bfe5b8f53ae1d5e9ce12.
Evidence: live window 2026-12-08, 19/22 fills via REST recovery
(median 1926 ms), 3/22 via WS directly.

## Knowledge bases read first

- `kalshi/docs/memory/nautilus-structure.md`: Nautilus core owns order
  state (Cache/OrderManager/ExecutionEngine); the adapter is interface
  only and must not build a parallel order-state tracker; reconciliation
  is a fallback, not the main path.
- `kalshi/docs/KNOWLEDGE.md`: same invariants; writes are sent once,
  ambiguous writes are resolved by reconciliation, never blindly resent.

## Polymarket adapter findings (same fork checkout)

- Submit/cancel run as spawned tasks and process the venue ACK directly
  (`crates/adapters/polymarket/src/execution/orders.rs`
  `submit_order_command`, `cancellations.rs` `cancel_order_command` /
  `process_cancel_result`); a definitive ACK does not trigger a full
  reconciliation refresh. Only ambiguous outcomes wait for
  reconciliation (e.g. modify-cancel unknown in `orders.rs`).
- The user WS loop dispatches each message synchronously and emits
  fills immediately (`lifecycle.rs` `start_ws_stream`:
  `dispatch_user_message` in the receive loop); the account-state
  refresh it may request is spawned as a separate task and never blocks
  fill delivery. Reconnect refreshes account state; reconciliation
  (`reconciliation.rs` `generate_mass_status`) is startup/reporting,
  not a per-submit or per-fill pass.

## Root cause in the Kalshi adapter

1. Every submit/cancel/amend unconditionally sent
   `PrivateStreamCommand::Refresh` (submit.rs, mutation.rs, batch.rs),
   starting a full REST recovery pass per mutation.
2. During a recovery pass, `receive_during` recorded WS notices with
   `live=false` (stream.rs `notice_inner`), so fills arriving during
   the pass were never direct-emitted; they waited for REST.
3. Every notice invalidated session/epoch/readiness
   (`PrivateState::notice` -> `invalidate`, plus `ready=false`), so
   even a cleanly emitted WS fill left the client not-ready until a
   recovery pass completed. A WS emit also did not mark
   `accounted_fills`/positions, so the next pass had to account it.

## Spec (tests first)

- (a) A fill arriving during a recovery pass is delivered immediately
  (bounded yield assertion, no wall-clock timing), exactly once.
- (b) A definitive submit ACK plus a WS fill triggers zero recovery
  passes (no `Refresh`), readiness/session/epoch preserved, private
  position updated so reduce-only exit admission sees the fill.
- (c) A successful WS fill emit requires no recovery pass
  (`recovery_required=false`); a duplicate fill also requires none and
  emits once.
- Guards: ambiguous submit still requests `Refresh`; a sparse/gap fill
  notice still requires recovery; explicit `query_account` Refresh and
  startup/Ready recovery unchanged; #281 classification and
  #5854/#5863 429 handling preserved (existing tests); readiness is
  restored after a definitive amend/cancel ACK with no `Refresh`.

## Design

- Refresh only on ambiguous outcomes, detected gaps, Ready/startup, or
  explicit query. Definitive ACK/rejection/not-sent: no Refresh.
- WS fills/order updates direct-emit live and during recovery, using
  the existing `emit_ws_fill`/`emit_ws_order` dedup (notice emitted
  marker, bound order trade ids, barrier). On emit, mark
  `accounted_fills` and update the private position once, so a later
  `apply_plans` neither re-emits nor double-counts (plan selection
  already skips accounted fills). No new tracker; adapter stays
  interface-only, Nautilus owns order state.
- A WS fill arriving before the REST submit ACK binds by the frame
  client_order_id to the locally submitted order and emits at once.
- A cleanly applied notice does not invalidate session/epoch/ready;
  a gap notice (unaccounted fill, position economics disagreeing
  with local net, ingestion error)
  invalidates and requires recovery as before.
