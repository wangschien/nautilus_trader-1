# #276 test suite — direct OrderUpdated delivery

Issue: "[Kalshi] OrderUpdated reaches the strategy 1.7s after the venue confirms
in 1.8ms — amend loop runs on 2-second-old state."

Measured in the #256 live window: amend issued to strategy receipt min 355.7 ms,
median 1728.8 ms, max 1945.1 ms (n=23); first delivery per attempt median
1260.3 ms (n=14); fills median ~2.1 ms (n=90). The adapter receives the venue
confirmation (WS `UserOrders` frame, REST amend acknowledgement) but does not
hand it to the strategy until a later full REST reconciliation pass.

## Tests (12, prefix `direct_276_`)

All tests use deterministic injected timestamps. No wall-clock sleeps.

### `execution/stream.rs` — WS UserOrders delivery

| Test | Result | What it pins |
|---|---|---|
| `direct_276_ws_order_emits_update` (S1) | FAIL | A subaccount-relevant `UserOrder` frame emits one `OrderUpdated` immediately (`reconciliation=false`, venue timestamp). |
| `direct_276_foreign_subaccount_emits_nothing` (S2) | FAIL | A foreign-subaccount frame emits nothing; a subsequent eligible local frame still emits. |
| `direct_276_reordered_frames_keep_newer_terms` (S3) | FAIL | Of two frames for the same order, only the one with the strictly newer venue timestamp emits. |
| `direct_276_duplicate_frame_emits_once` (S4) | FAIL | A repeated frame with the same venue timestamp emits nothing the second time. |

### `execution/context.rs` — reconciliation, rejection routing, ties

| Test | Result | What it pins |
|---|---|---|
| `direct_276_late_rejection_routes_to_own_command` (C1) | FAIL | A definitive late rejection is routed to its own (superseded) command as an event instead of being dropped silently. |
| `direct_276_recovery_skips_live_reported_order` (C2) | PASS | Recovery does not re-emit terms already reported live: applying the plan emits no `OrderUpdated`. |
| `direct_276_older_snapshot_emits_nothing` (C3) | PASS | A snapshot older than the live terms emits nothing (`order_is_stale`, venue-ts ordering only). |
| `direct_276_sparse_notice_blocks_nothing` (C4) | PASS | A sparse notice is retained and does not block fresh REST terms, which still plan and emit (`reconciliation=true`). |
| `direct_276_same_ms_tie_accounts_once` (C5) | PASS | A same-millisecond tie retains the maximum cumulative fill; the first plan accounts it exactly once (one `OrderFilled`, `filled_qty` advances); replay emits no second fill and `filled_qty` is unchanged. |
| `direct_276_ws_observation_keeps_pending_command` (C6) | PASS | A WS observation does not retire a pending command on timestamp alone. |

### `execution/mutation.rs` — REST amend acknowledgement

| Test | Result | What it pins |
|---|---|---|
| `direct_276_clock_skewed_ack_accepted` (M1) | FAIL | A valid ACK whose venue timestamp is behind the runner dispatch time is accepted, not rejected as stale. |
| `direct_276_ack_emits_update_with_causation` (M2) | FAIL | The ACK emits one `OrderUpdated` immediately with the command's causation id (`reconciliation=false`). |

## Results

- New tests: **5 pass / 7 fail**.
- Full `nautilus-kalshi` lib suite: **716 passed / 7 failed** (723 total).
  All 711 pre-existing tests pass; the 7 failures are exactly the 7 new
  spec tests above. No regressions.

Run with:

```sh
RUSTUP_TOOLCHAIN=1.100.1 CARGO_TARGET_DIR=/data/cargo-targets/nautilus \
  cargo test --locked --offline -p nautilus-kalshi --lib direct_276
```

## Root cause of each failing test

- **S1–S4 — evidence dropped in `stream.rs`, `PrivateStream::notice()`.**
  Only the `Fill` branch converts a WS message into an event
  (`emit_ws_fill()`). A reportable `UserOrder` is recognized for subaccount
  relevance and recorded via `state.notice()`, then dropped as delivery
  evidence: no `OrderUpdated` ever reaches the emitter from WS. The tests
  assume UserOrder emission is governed by subaccount/shard relevance plus
  venue-timestamp ordering, not by the connection-epoch gate used for fills —
  the venue timestamp rule is the staleness protection for orders.
- **M1 — clock-skew rejection in `mutation.rs`, `Mutation::acknowledge()`.**
  The ACK is rejected as `"stale Kalshi change acknowledgement"` when the
  venue timestamp is behind the runner dispatch time (`pending.started`,
  floored to ms). The venue clock runs behind the runner clock, so a valid
  ACK is refused. Venue time must be compared only against the last emitted
  venue time for the order, never against the runner wall clock.
- **M2 — ACK recorded privately, never emitted (`mutation.rs`).**
  `acknowledge()` validates and records the acknowledgement
  (`pending.acknowledgement`) but emits no event and carries no causation to
  the event stream. The strategy learns of the amend only from the later
  reconciliation pass.
- **C1 — late rejection dropped in `context.rs`, `resolve_mutation()`.**
  When the mutation map points to another command, the function early-returns
  and the definitive rejection for the superseded command produces no event
  at all. The existing test
  `late_mutation_rejection_preserves_the_current_command` asserts this old
  behavior and must be updated as a spec correction (as was done for the 9
  test updates in #283).

## Notes on the passing tests (guards — must not regress)

- **C2:** `plan_order` always returns a plan object for a known order, even
  when nothing needs emitting, so the spec is asserted at the event level:
  applying the plan must emit no `OrderUpdated`.
- **C5:** the adapter ledger is a reservation ledger — its cash total moves
  only on a venue balance refresh — so the test asserts accounting on the
  order's `filled_qty` plus the emitted `OrderFilled` events, not on the
  ledger total. A snapshot whose cumulative fill count exceeds the order's
  filled quantity must be accompanied by its fill reports, or `plan_order`
  errors with "private order fill coverage is incomplete"; a snapshot's
  yes/no prices must sum to 1 (`complementary`), or it errors the same way.
  Both are test-fixture constraints, not spec items.
- **C3/C4/C6** already satisfy the venue-timestamp ordering, sparse-notice
  retention, and pending-command protection the requirements ask for.

## Resolution direction

1. `stream.rs` `notice()`: emit `OrderUpdated` immediately from a
   subaccount-relevant `UserOrder` via the standard emitter path
   (`reconciliation=false`, venue timestamp), gated only by strictly-newer
   venue timestamp per order. Foreign subaccount emits nothing.
2. `mutation.rs` `acknowledge()`: accept the ACK when its venue timestamp is
   newer than the last emitted venue timestamp for the order (never compare
   against runner wall clock or dispatch time); emit `OrderUpdated`
   immediately with the command's causation id.
3. `context.rs` `resolve_mutation()`: route a definitive late rejection to
   its own (superseded) command's event instead of dropping it; update the
   existing test that asserts the old behavior.
4. Keep reconciliation as gap-fill only. The adapter may retain only the
   last emitted venue timestamp per order: no order-state model, no
   source-precedence table, no pending-claim state machine, no adapter-side
   ordering judgment, no parallel order-state tracker.
