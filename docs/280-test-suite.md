# #280 test suite: WS-fill gating

Base: fork `kalshi-live` `7311d6841ca75764e7510e124ae6fb4b0198795c`.
New tests: 12 total, **4 pass / 8 fail** on base. The 8 failures are the
specification; the 4 passes are necessity guards. Full-suite expectation:
744 passed / 8 failed (752 total), with all 740 pre-existing tests passing.

## Standard path and knowledge-base citations

- Nautilus structure KB (`docs/memory/nautilus-structure.md` in
  `wangschien/kalshi`): `OrderManager`
  (`crates/execution/src/order_manager/manager.rs`) owns order lifecycle;
  authoritative order/position objects live in `Cache`
  (`crates/common/src/cache/mod.rs`); `ExecutionEngine::process` writes venue
  events into Cache and publishes them to strategy handlers; strategy
  held-position management triggers from `on_order_filled` /
  `on_order_updated`, not the book. Reconciliation is fallback/gap-fill only.
- Kalshi KB (`docs/KNOWLEDGE.md`, OrderManager section): Nautilus
  `OrderManager` already manages order state, fills, cumulative quantity,
  positions, and amend confirmation; strategy/adapter must not build a
  parallel order-state tracker. Data flow is WS `UserOrders`/`Fill` plus REST
  amend ack -> adapter execution client -> `OrderUpdated`/`OrderFilled` ->
  OrderManager/Cache -> strategy.
- Named Nautilus APIs/events for implementation:
  `ExecutionEventEmitter::try_send_order_event`,
  `OrderEventAny::Accepted(OrderAccepted)`,
  `OrderEventAny::Updated(OrderUpdated)`,
  `OrderEventAny::Filled(OrderFilled)`, then
  `ExecutionEngine::process` -> `Cache::update_order` -> `OrderManager`
  lifecycle handling -> `Strategy::on_order_filled`.
  The adapter is interface-only: report venue fill evidence as-is and let
  OrderManager/Cache judge. No parallel fill tracker, pending-fill flag, or
  confirmation state machine may be added.

## Polymarket-first inspection

Fork Polymarket adapter, `crates/adapters/polymarket/src/websocket/dispatch.rs`:

- `apply_authorized_leg` routes an admitted WS trade leg synchronously:
  tracked order -> `emit_order_filled`; no captured context ->
  `emitter.send_fill_report(report)` for core reconciliation. It does not
  wait for a REST snapshot on the tracked live path.
- `emit_order_filled` calls `ensure_accepted` first (synthesizes
  `OrderAccepted` at most once), then `fill_tracker.buy_overfill_bump` ->
  `emit_buy_overfill_update` when quantity must rise, then synchronously
  `emitter.send_order_event(OrderEventAny::Filled(filled))`.
- Honest caveat: Polymarket is not literally gateless. It has settlement
  admission (`execution/settlement/registry.rs`) and
  `fill_tracker.accept_or_buffer_fill` (`execution/fill_tracker.rs`) for
  on-chain trade confirmation/buffering. The transferable principle is
  narrower: once a venue fill leg is admitted for a tracked order, delivery
  is synchronous, acceptance is synthesized if lagging, and overfill raises
  quantity before the fill instead of holding the fill for REST.

## Gate inventory: Kalshi WS Fill -> OrderFilled

Stream entry: `PrivateStream::notice` in
`crates/adapters/kalshi/src/execution/stream.rs`.
Context emission: `PrivateState::emit_ws_fill` in
`crates/adapters/kalshi/src/execution/context.rs`.

| Gate | Location | Verdict |
|---|---|---|
| `relevant()` subaccount/shard scope | `stream.rs::relevant`, `notice` | **Keep.** Scoped admission; foreign evidence must not emit. Release: in-scope frame. |
| Connection epoch `connection_epoch().0 == generation + 1` | `stream.rs::notice`; handler generation is `fetch_add` old value in `websocket/handler.rs::KalshiWsHandler::new`, shared generation is therefore handler+1 while current | **Keep.** Stale/inactive-connection protection, not a REST gate. Release: current-epoch frame on active connection. Existing `WebSocketFirst` recovery test covers current-epoch delivery before REST. |
| Deserialize, `exchange_index`, `subaccount_number`, instrument parse/definition | `stream.rs::notice` | **Keep** identity/scope validation. Errors are recorded as notices for recovery; malformed evidence cannot emit. |
| Binding / fill notice / bound order must exist | `context.rs::emit_ws_fill` | **Keep** for unbound evidence; recovery/report path owns external or unknown orders. |
| Conflicted notice, already emitted, conflicting alias, accounted fill, existing `trade_ids` | `context.rs::emit_ws_fill` | **Keep.** Duplicate/contradictory-evidence protection. Release: matching identity or reconciliation resolving the conflict. |
| External strategy | `context.rs::emit_ws_fill` | **Keep.** Scoped admission; external orders are recovery/report-owned. |
| Status whitelist `Accepted|PartiallyFilled|PendingUpdate|PendingCancel` | `context.rs::emit_ws_fill` | **Remove for `Submitted`.** A venue fill implies acceptance; synthesize `OrderAccepted` then `OrderFilled` like Polymarket `ensure_accepted`. Terminal-state fills remain recovery-owned unless implementation proves a standard-path release. |
| Venue/client/account/instrument identity match | `context.rs::emit_ws_fill` | **Keep.** Wrong-identity evidence must not emit. Release: matching identity/reconciliation. |
| Settlement barrier `is_blocked()` | `context.rs::emit_ws_fill`, `settlement.rs::SettlementBarrier::is_blocked` | **Remove as fill gate.** Barrier may receipt/account; it must not hold live venue evidence for REST. |
| Settlement barrier `sealed(instrument)` | `context.rs::emit_ws_fill`, `settlement.rs::sealed` | **Remove as fill gate.** Sealed settlement state must receipt the fill, not delay strategy delivery. |
| Barrier `has_pending_report(order, trade)` | `context.rs::emit_ws_fill`, `settlement.rs::has_pending_report` | **Remove as fill gate.** An admitted REST report must not delay the same WS fill; later plan/accounting must dedupe by trade id / emitted notice. |
| Report side mismatch | `context.rs::emit_ws_fill` ensure | **Keep.** Contradictory evidence. |
| `last_qty <= leaves_qty` | `context.rs::emit_ws_fill` ensure | **Remove as hold/error.** Overfill (e.g. unconfirmed increase) must emit `OrderUpdated` quantity bump then `OrderFilled`, like Polymarket `buy_overfill_bump`. |
| Fill ts >= `ts_accepted` (ms) | `context.rs::emit_ws_fill` ensure | **Remove as hold/error.** Venue fill timestamp ordering must not send a valid fill to REST recovery. |
| Full fill + dispatched increase hold | `context.rs::emit_ws_fill`, `has_dispatched_increase` | **Remove.** Pending increase terms do not invalidate a venue fill against current leaves. |
| Full fill + restored pending update without mutation record hold | `context.rs::emit_ws_fill` | **Remove.** Same as above; later terms reconciliation must handle the update, not delay the fill. |
| Local `order.apply(Filled)` before send; send failure returns error | `context.rs::emit_ws_fill` | **Keep** failure atomicity: failed send must remain retryable/accountable, as existing tests pin. |

## Test map

Passing necessity/baseline guards (4):

- `ws_fill_280_valid_fill_emits_immediately` — valid fill emits
  non-reconciliation `OrderFilled` synchronously.
- `ws_fill_280_duplicate_replay_emits_once` — duplicate gate necessity.
- `ws_fill_280_conflicting_client_identity_emits_nothing` — identity gate
  necessity; release is matching identity/reconciliation.
- `ws_fill_280_stale_or_inactive_epoch_and_foreign_scope_emit_nothing`
  (`stream.rs`) — epoch/scope gate necessity; release is current-epoch,
  in-scope frame.

Failing specification tests (8):

- `ws_fill_280_pending_increase_full_fill_emits_immediately`
- `ws_fill_280_restored_pending_update_full_fill_emits_immediately`
- `ws_fill_280_blocked_settlement_barrier_emits_immediately`
- `ws_fill_280_sealed_settlement_barrier_emits_immediately`
- `ws_fill_280_pending_rest_report_does_not_hold_ws_fill`
- `ws_fill_280_submitted_order_synthesizes_acceptance_then_fill`
- `ws_fill_280_overfill_bumps_quantity_then_emits`
- `ws_fill_280_fill_timestamp_before_acceptance_emits`

Deterministic only: fixed timestamps, in-memory emitter channel, no
wall-clock sleeps, no REST server.

## Resolution direction for implementation

1. In `emit_ws_fill`, keep scope/identity/duplicate/conflict checks and
   failed-send atomicity. Remove barrier blocked/sealed/pending-report,
   pending-increase/restored-pending-update, quantity, and fill-timestamp
   holds.
2. For `Submitted` bound orders, emit `OrderAccepted` before `OrderFilled`
   (Polymarket `ensure_accepted` shape), applying both to the bound order
   only on successful send.
3. For overfill, emit `OrderUpdated` raising quantity to at least
   `filled_qty + last_qty` before `OrderFilled` (Polymarket
   `buy_overfill_bump` shape); do not error into recovery.
4. Mark the fill notice emitted/accounted so later REST plan application
   dedupes instead of double-emitting, especially the pending-report case.
   Reuse existing notice/accounted state; do not add a parallel tracker.
5. Existing tests that pin the old deferral
   (`ws_fill_only_defers_a_potential_close_with_unconfirmed_terms`,
   `ws_defers_to_a_report_and_rest_recovers_even_if_it_was_discarded`) encode
   the gated behavior #280 removes; implementation must update them as spec
   corrections and prove exactly one fill reaches the engine in each flow.
6. Preserve #276 direct `OrderUpdated` delivery and #254
   no-periodic-REST behavior; full lib suite must be green after
   implementation.
