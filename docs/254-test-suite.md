# #254 test suite — remove periodic full REST recovery

Issue: "[Kalshi] Remove the periodic full REST recovery from the execution
stream." The execution stream runs a full REST reconciliation pass every
second while the WebSocket is active and healthy — roughly 9 REST calls per
pass (balance, cutoff, orders, fills, positions, settlements), about
25,000–30,000 calls per hour — even when nothing is missing. Schien directed
that full REST must be reconciliation only (gap-fill), not a routine periodic
mechanism. The Polymarket adapter has no periodic full snapshot (see below).

## Tests (8, in `crates/adapters/kalshi/src/execution/stream.rs` `mod tests`)

All tests use `#[tokio::test(start_paused = true)]` — deterministic paused
time, no wall-clock sleeps. Time is advanced in 100 ms steps so the quota
token-bucket sleeps elapse; the 1 s interval ticks fire on 1 s boundaries.
A local HTTP fixture server records every route hit; a local WebSocket
server holds the connection (it reads frames so tungstenite answers pings —
a sleeping server lets the client drop to Reconnect). Snapshot routes are
`/portfolio/*` and `/historical/*` (this includes `/portfolio/balance`, so
a balance read counts as one snapshot route and one balance read).

| Test | Result | What it pins |
|---|---|---|
| `periodic_tick_with_active_ws_issues_no_snapshot_when_idle` | FAIL | While WS is active and idle, 10 s advance issues no snapshot and no balance read. Measured: 9 → 88 snapshot routes (~10 full passes). |
| `periodic_tick_with_inactive_ws_issues_no_snapshot` | PASS | While WS is never connected, 10 s advance issues no snapshot (control: the tick alone does nothing without a live WS). |
| `refresh_command_still_triggers_recovery` | PASS | An explicit `Refresh` command still runs exactly one recovery pass (balance +1, snapshot > 0). |
| `ws_ready_event_still_triggers_recovery` | PASS | A `Ready` event still runs exactly one recovery pass. |
| `second_refresh_with_no_changes_issues_no_snapshot` | FAIL | A second `recover()` with no changes issues no snapshot. Measured by calling `recover()` directly (no `receive()` loop, so no interval tick can confound the count): 9 → 18 snapshot routes (one redundant full pass). |
| `ws_user_order_applies_without_a_rest_snapshot` | FAIL | A cleanly applied WS `UserOrder` (well-formed, correct subaccount/shard) applies with no REST snapshot. Measured: 9 → 17 snapshot routes. |
| `gap_notice_still_triggers_recovery` | PASS | A malformed Fill (no `trade_id`) still triggers exactly one recovery pass (the notice error path). |
| `startup_recovery_runs_before_readiness` | PASS | Startup runs one snapshot pass and reads the balance before the startup signal fires. |

## Results

- New tests: **5 pass / 3 fail**.
- Full `nautilus-kalshi` lib suite: **728 passed / 3 failed** (731 total).
  All 723 pre-existing tests pass; the 3 failures are exactly the 3 new
  spec tests above. No regressions.

Run with:

```sh
RUSTUP_TOOLCHAIN=1.100.1 CARGO_TARGET_DIR=/data/cargo-targets/nautilus \
  cargo test --locked --offline -p nautilus-kalshi --lib periodic_tick_with
RUSTUP_TOOLCHAIN=1.100.1 CARGO_TARGET_DIR=/data/cargo-targets/nautilus \
  cargo test --locked --offline -p nautilus-kalshi --lib second_refresh_with
RUSTUP_TOOLCHAIN=1.100.1 CARGO_TARGET_DIR=/data/cargo-targets/nautilus \
  cargo test --locked --offline -p nautilus-kalshi --lib ws_user_order_applies
```

## Root cause of each failing test

- **Test 1 — the periodic trigger lives in `stream.rs`, `PrivateStream::receive()`.**
  A `time::interval(Duration::from_secs(1))` with `MissedTickBehavior::Skip`
  fires every second; on each tick `recover = self.ws_client.is_active()`,
  so while the WS is active every tick runs `recover()`. `recover()` has no
  already-valid short-circuit — it goes straight to `collect()`, which reads
  the balance plus a full REST snapshot (`/historical/cutoff`,
  `/portfolio/orders`, `/portfolio/fills`, `/portfolio/positions`,
  `/portfolio/settlements`, `/portfolio/balance`). That is the ~25,000
  calls/hour the issue reports.
- **Test 5 — `recover()` (`stream.rs`) has no already-valid short-circuit.**
  A second recovery with an unchanged, already-valid state re-reads the full
  snapshot (9 routes) instead of returning immediately. The fix must add a
  short-circuit: when nothing is missing (no gaps, no pending notices, state
  already matches the venue), return without calling `collect()`.
- **Test 6 — `notice()` (`stream.rs`) returns `Ok(true)` for any relevant WS
  message, and the `receive()` loop uses that bool as the recover flag.**
  So a cleanly applied WS `UserOrder` — which already delivered its terms
  live — triggers a full recovery pass. `notice()` must return `false` for
  messages that applied cleanly, and `true` only when the message indicates
  a genuine gap (the notice error path, which test 7 pins).

## Polymarket reference (Polymarket-first principle)

Verified in the fork source, `crates/adapters/polymarket/src/execution/`:

- `lifecycle.rs`, `run_heartbeats`: a 5 s heartbeat that sends one
  lightweight `post_heartbeat` per tick. It never triggers a full REST
  snapshot.
- `reconciliation.rs`: reconciliation is event-driven — it runs on startup,
  on resync, and on a detected gap. There is no interval anywhere in the
  Polymarket execution path that triggers a full REST snapshot.

The Kalshi fix must match this shape: heartbeat (if any) stays lightweight;
recovery runs only on startup, reconnect, an explicit `Refresh`, a `Ready`
event, or a detected gap.

## Resolution direction

1. Remove the periodic trigger: delete the 1 s interval tick arm in
   `PrivateStream::receive()` (or make it a no-op for recovery). Recovery
   must not run on a timer.
2. Add the already-valid short-circuit in `recover()`: when state is already
   valid (no gaps, no pending notices, nothing missing), return
   `RecoveryOutcome::Complete` without calling `collect()`.
3. Make `notice()` return `false` for cleanly applied WS messages; keep
   `true` (and the recovery path) for messages that fail to apply or
   indicate a gap.
4. Keep recovery working for the genuine triggers the passing tests pin:
   startup, `Refresh`, `Ready`, and gap notices (malformed Fill).

## Harness notes (for the implementer)

- The WS client drops to Reconnect if the transport events receiver is
  dropped: the `KalshiWsHandler` breaks its loop when `shared.events` is
  closed, sets ready false, fails auth, and disconnects. The harness keeps
  `_transport_events` alive in the struct for the whole test.
- The local WS server must read frames (`while ws.next().await.is_some() {}`)
  so tungstenite answers Ping frames with Pong; a server that only sleeps
  lets the heartbeat lapse and the client go inactive.
- The quota token bucket sleeps on tokio time; the harness advances paused
  time in 100 ms steps so passes can complete. The direct-`recover()` test
  drives `recover()` with a background time-advance task and no `receive()`
  loop, so no interval tick can fire during the call.
