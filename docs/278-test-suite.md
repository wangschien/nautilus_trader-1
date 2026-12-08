# #278 test suite — adapter logging gaps

Issue: "[Kalshi] Adapter logging gaps block latency diagnosis — Mutation
REST times, per-pass recovery decisions, raw WS arrivals not recorded."
Strategy-side logging is complete; adapter-side logging is not. The #256
live-window investigations could not measure (a) the Mutation REST
amend round-trip, (b) per-recovery-pass duration and plan/covered
decisions, or (c) raw WS arrival rates from the logs. This suite pins
the missing records as executable tests against the log output itself.

Base: fork `kalshi-live` `83e6fd425f0cd24795f48da99e0f235c2097ed01`
(after #283 + #286 + #276 + #254).

## Log contract the tests pin

All records go through the standard `log` crate path the adapter already
uses (no hand-rolled metrics system). Structured `key=value` fields so a
window's log can be grepped without inference:

1. Mutation REST timing, INFO, per mutation:
   `Kalshi mutation REST sent kind=<submit|amend|cancel|decrease> client_order_id=<id> ts_ns=<n>`
   `Kalshi mutation REST received kind=<...> client_order_id=<id> ts_ns=<n> duration_ms=<n>`
   (`duration_us=`/`duration_ns=` also accepted; one combined record
   containing both halves also satisfies the tests.)
2. Recovery pass timing, INFO, per pass:
   `Kalshi recovery pass started pass_id=<id> exchange_index=<n> subaccount=<n> ts_ns=<n>`
   `Kalshi recovery pass completed pass_id=<same id> exchange_index=<n> outcome=<complete|incomplete|error> ts_ns=<n> duration_ms=<n>`
3. Per-mutation recovery decision, INFO:
   `Kalshi recovery decision pass_id=<id> exchange_index=<n> client_order_id=<id> decision=<covered|uncovered> reason=<...>`
   and for order terms:
   `Kalshi recovery decision client_order_id=<id> recovery_terms=<some|none> reason=<...>`
   (`plan=some|none` also accepted.)
4. Raw WS arrivals, INFO or DEBUG, one summary record per sid/channel
   per 1 s window:
   `Kalshi WS arrivals sid=<n> channel=<orderbook_delta|user_orders|fill|market_positions|...> count=<n> window_ms=1000`
   The summary must be in the log no later than the first frame after
   the window (lazy flush) or on a 1 s timer; the test accepts either.

Levels: INFO for mutation timing, pass timing, and decisions (the issue
asks for INFO there); INFO or DEBUG for the arrivals summary (volume).
Log volume: 2 records per mutation, 2 per recovery pass, 1 per pending
mutation per pass, 1 per order planned, and at most 1 arrivals record
per subscribed sid per second.

## Tests (9)

Log capture: `crates/adapters/kalshi/src/common/test_support.rs`
(test-only) installs the Nautilus logger via `init_logging` writing to a
temp file, so the factories live-node test still initializes logging
normally (it calls the installer first; its own init then returns
another guard). Tests assert on captured lines, using unique markers
(client order ID, exchange index, WS sid) because other tests run in
parallel. Time is deterministic: paused tokio time for recovery/WS
tests; mutation tests use a local HTTP fixture server with no sleeps.

| Test | Result | What it pins |
|---|---|---|
| `logging_278_submit_rest_sent_and_received_are_logged` (`execution/submit.rs`) | FAIL | Submit REST sent/received INFO records with kind, client order ID, timestamps, duration. |
| `logging_278_amend_rest_sent_and_received_are_logged` (`execution/mutation.rs`) | FAIL | Amend REST sent/received records, same contract. |
| `logging_278_cancel_rest_sent_and_received_are_logged` (`execution/mutation.rs`) | FAIL | Cancel REST sent/received records, same contract. |
| `logging_278_complete_recovery_pass_start_end_duration_logged` (`execution/stream.rs`) | FAIL | A complete pass logs started + completed with the same pass_id, outcome=complete, duration. |
| `logging_278_incomplete_recovery_pass_start_end_duration_logged` (`execution/stream.rs`) | FAIL | A gap-triggered incomplete pass logs started + completed outcome=incomplete, duration. |
| `logging_278_recovery_per_mutation_decision_logged` (`execution/stream.rs`) | FAIL | A dispatched pending mutation the snapshot does not cover logs a per-mutation decision (uncovered) with pass_id. |
| `logging_278_recovery_terms_plan_and_none_decisions_logged` (`execution/context.rs`) | FAIL | `recovery_terms()` returning Some and None both log the decision with a reason. |
| `logging_278_raw_ws_arrivals_summarized_per_channel` (`websocket/handler.rs`) | FAIL | 3 orderbook_delta + 2 user_orders + 1 fill + 1 market_positions frames produce per-channel 1 s summaries with those counts; all 8 frames (incl. the post-window frame) still dispatch as events. |
| `logging_278_clean_ws_notice_starts_no_recovery_pass` (`execution/stream.rs`) | PASS | Behavior guard: a cleanly applied WS order update triggers no REST snapshot and no recovery pass (#254/#276 behavior preserved). |

## Results

- New tests: **1 pass / 8 fail**. The pass is the behavior guard; the
  8 failures are exactly the missing-log work items.
- Full `nautilus-kalshi` lib suite: **732 passed / 8 failed** (740
  total). All 731 pre-existing tests pass; zero regressions.

Run with:

```sh
RUSTUP_TOOLCHAIN=1.100.1 CARGO_TARGET_DIR=/data/cargo-targets/nautilus \
  cargo test --locked --offline -p nautilus-kalshi --lib logging_278_
```

## Gap list (what is not logged today)

1. **Mutation REST timing is silent on success.**
   `Mutation::send` (`execution/mutation.rs`) and `Submission::run`
   (`execution/submit.rs`) log only failures (`log::warn!` on
   requires-recovery / rejection routing). The only sent/received
   records are generic `nautilus_network` TRACE lines (method, header
   and byte counts) with no client order ID, no mutation kind, and no
   adapter timestamp — the round-trip cannot be attributed to an amend.
2. **Complete recovery passes log nothing; incomplete passes log only
   a warning.** `PrivateStream::receive`/`recover`
   (`execution/stream.rs`) log `recovery remains incomplete` (warn) and
   `readiness pending` (debug), but no pass start, end, duration, or
   outcome record, so pass timing and duplicate-delivery attribution
   cannot be read off the log.
3. **Per-mutation plan/covered decisions are silent.**
   `PrivateState::check_amendments` and `recovery_terms`
   (`execution/context.rs`) decide covered/uncovered and
   Some/None terms with no log record (only a debug
   `command admission remains blocked` when amendments fail).
4. **Raw WS arrivals are not counted.** `KalshiWsHandler::frame`
   (`websocket/handler.rs`) decodes and dispatches frames with no
   arrival counter; only emitted events are recorded downstream, so
   the raw `orderbook_delta` rate cannot be settled from the log.

What is already logged and must stay: failure warnings (mutation
requires recovery, recovery remains incomplete, WS sequence gaps,
malformed frames) and the #254/#276 delivery behavior.

## Polymarket reference (Polymarket-first principle)

Checked in `/tmp/nautilus_pm/crates/adapters/polymarket/src`: Polymarket
uses the same standard `log` crate (`log::info!`/`log::debug!`) with no
metrics system — e.g. `websocket/handler.rs` and `websocket/client.rs`
log connection lifecycle at debug/info, `execution/reconciliation.rs`
logs dropped unowned orders at debug, `execution/cancellations.rs`
logs batch-cancel counts at debug. Polymarket does not itself record
mutation round-trip times, per-pass recovery timing, or raw arrival
counters, so there is no Polymarket record format to copy; the Kalshi
fix follows the same shape (standard `log` records, no parallel
metrics/tracker) and adds the three missing records above.

## Resolution direction

Adapter logging only; do not change event delivery, reconciliation, or
strategy behavior, and do not add a hand-rolled metrics system:

1. Log mutation REST sent/received around the HTTP calls in
   `Submission::run` and `Mutation::send` (submit/amend/decrease/
   cancel), INFO, with kind, client order ID, timestamps, duration.
2. Log recovery pass started/completed in `PrivateStream::recover`
   (or its caller in `receive`), INFO, with a per-pass ID, exchange
   index/subaccount, outcome, and duration — including the
   already-valid short-circuit path (#254), which is still a pass.
3. Log per-mutation decisions where they are made:
   covered/uncovered in the amendment check, and
   `recovery_terms` Some/None with the reason in `context.rs`, INFO.
4. Count raw arrivals per sid/channel in `KalshiWsHandler::frame`
   (before dispatch filtering, so silent/flooded channels are
   visible) and emit the 1 s summary, INFO or DEBUG. Counting must
   not drop, delay, or duplicate dispatched events.
5. Keep the behavior guard green: clean WS notices still trigger no
   snapshot/pass, and #276/#254 tests must still pass.
