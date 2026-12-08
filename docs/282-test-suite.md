# #282 test suite — silent queue-position loss on in-place amend

Issue: "[Kalshi] In-place amend silently loses queue position — no
tracking or signal." Kalshi amends in place (same venue order id), so a
confirmed price amend re-queues the order at the back of its price level
with no record, warning, or signal. Scope is NOT cancel+resubmit (the
in-place amend is deliberate); it is to make the loss explicit on the
adapter side. Strategy-side use of queue position is #275.

Base: fork `kalshi-live` `2c036f5a056b872790c4acbd65fce7ff968ba735`
(after #278 + #280 + #281). Clean baseline: 778 passed / 0 failed.

## Where the loss is known and where it is silent today

- `execution/mutation.rs` `Mutation::send` issues the in-place amend
  (`amend_order`, same venue id); `Mutation::acknowledge` receives the
  venue confirmation and, since #276, emits `OrderUpdated`
  (`reconciliation=false`, venue timestamp, command `causation_id`) when
  the confirmed terms are strictly newer than the last emitted version.
  The event carries only the new quantity/price — nothing marks that
  queue position was reset.
- `execution/context.rs` `PrivateState::emit_ws_order` is the second
  confirmation path: a WS `UserOrder` frame with newer terms emits the
  same `OrderUpdated`. Also silent about re-queue.
- There is no queue field to read instead: `OrderUpdated`
  (`crates/model/src/events/order/updated.rs`) has no queue-position
  field, the `Order` trait / Cache order object has none, and the
  adapter has no `queue_positions` read path at all
  (`grep queue_position crates/adapters/kalshi/src` is empty). The
  strategy cannot infer the reset from Cache either: the confirmed
  terms are applied before the event is published, so the previous
  price is no longer readable when `on_order_updated` runs.

## Polymarket-first citation

Polymarket has no in-place amend: `modify_order_command`
(`crates/adapters/polymarket/src/execution/orders.rs`) cancels first,
verifies the venue id is present in `response.canceled`, refuses to
resubmit on an unconfirmed/ambiguous cancel, and only then submits a
fresh order — a new venue id at the back of the queue, explicit and
verified by construction. Kalshi deliberately keeps the in-place
amend, so the equivalent explicitness must come from a signal attached
to the venue confirmation, not from a new order identity.

## Knowledge-base citations

- `docs/memory/nautilus-structure.md` §2/§3: `OrderManager` owns order
  lifecycle; the authoritative order objects live in `Cache`
  (`cache().order(&id)` → `status()`/`price()`/`filled_qty()`). No
  parallel order-state tracker in adapter or strategy.
- `docs/memory/nautilus-structure.md` §4/§7: the strategy receives
  `on_order_updated` / `on_order_filled`, issues `modify_order()`, and
  tracks only its own intent (`last_requested_price`); order state is
  read from Cache/events, never queried from the venue.
- `docs/memory/nautilus-structure.md` §5/§7: venue WS `UserOrders`/`Fill`
  plus the REST amend ack become `OrderUpdated`/`OrderFilled` via the
  execution client; `ExecutionEngine.process()` writes Cache and
  publishes to the strategy. Reconciliation is gap-fill only.
- `docs/KNOWLEDGE.md` OrderManager section: Nautilus already manages
  order state, fills, cumulative quantity, positions, and amend
  confirmation; the strategy reads state from OrderManager/Cache and
  must not build its own tracking, confirmation machine, or
  reconciliation. Amend/queue information therefore belongs on the
  standard event/record path the adapter already emits, not in a new
  adapter-side queue tracker.

## Mechanism pinned by the tests

Nautilus has no standard queue-position field (above), and adding one
to the core `OrderUpdated` model is a cross-adapter model change out of
proportion to this issue. The smallest explicit extension is one
structured INFO record on the adapter's existing `log` path (the #278
contract style), emitted at the same venue-confirmation points that
already emit `OrderUpdated`, only when the confirmed terms re-queue
the order (price changed, or quantity increased):

```
Kalshi queue position reset client_order_id=<id> venue_order_id=<id> previous_price=<p> price=<p> previous_quantity=<q> quantity=<q> causation_id=<uuid> ts_event=<ns> source=<rest_ack|ws_user_order>
```

(`causation_id` only on the REST-ack path, where the amend command is
known; the WS path names the order and venue timestamp instead.)

Properties this gives without new state:

- **Confirmation-gated**: the record is emitted only where
  `acknowledge()` / `emit_ws_order()` already accept a strictly newer
  venue version. A failed, mismatched, or ambiguous amend produces no
  record until venue confirmation arrives.
- **Exactly once per re-queue**: both paths share the
  `emitted_venue_ts` gate, so whichever confirmation arrives first
  emits the event and the record; the duplicate confirmation is
  suppressed by the existing ordering rule. No new dedupe state.
- **No false signal**: a same-price decrease (`Prepared::Decrease`)
  keeps queue position and logs nothing; cancel logs nothing.
- **No tracker**: the adapter retains nothing new; it reports the
  venue-confirmed terms change it already reports, with the previous
  terms it already holds in the bound order. OrderManager/Cache remain
  the judges of order state; the strategy still tracks only intent.
- **Readable**: the record sits in the run log next to the #278
  mutation timing records, greppable by client order ID, with
  before/after price and quantity — the explicit loss marker #275 can
  account from. If a programmatic Cache/event field is later wanted,
  that is a core-model change to propose upstream separately; this
  suite does not smuggle it into the adapter.

Resolution direction for implementation: in
`Mutation::acknowledge` (mutation.rs) and
`PrivateState::emit_ws_order` (context.rs), at the existing
`OrderUpdated` emission, compare previous bound terms with confirmed
terms and emit the record above when price differs or quantity
increased. Nothing else changes: no amend-mechanism change, no
delivery change (#276), no recovery change (#254), no fill gating
(#280), no error-classification change (#281).

## Tests (6)

Log capture reuses the #278 harness
(`crates/adapters/kalshi/src/common/test_support.rs`, plus a
`queue_reset_lines` marker filter). Assertions key on causation ID /
venue timestamp so parallel tests cannot interfere. Deterministic: no
sleeps, no wall-clock dependence.

| Test | Result | What it pins |
|---|---|---|
| `queue_282_rest_ack_price_amend_logs_queue_reset` (`execution/mutation.rs`) | FAIL | REST-ack-confirmed price amend (0.60 → 0.50) emits the `OrderUpdated` (#276 guard) and exactly one INFO queue-reset record with client/venue IDs, previous/new price, causation, `source=rest_ack`. |
| `queue_282_duplicate_ack_logs_one_queue_reset` (`execution/mutation.rs`) | FAIL | Duplicate ACK: one update, one reset record. |
| `queue_282_failed_ack_logs_no_queue_reset` (`execution/mutation.rs`) | PASS | Guard: mismatched venue confirmation is rejected, no update, no reset record before confirmation. |
| `queue_282_decrease_same_price_logs_no_queue_reset` (`execution/mutation.rs`) | PASS | Guard: same-price decrease emits its update but no reset record (queue position kept). |
| `queue_282_ws_price_update_logs_queue_reset` (`execution/stream.rs`) | FAIL | WS-first confirmation (0.60 → 0.51) emits the direct update and exactly one reset record with `source=ws_user_order` and venue `ts_event`. |
| `queue_282_ws_duplicate_frame_logs_one_queue_reset` (`execution/stream.rs`) | FAIL | Duplicate WS frame: one update, one reset record. |

## Results

- New tests: **2 pass / 4 fail**. The passes are the no-signal guards;
  the 4 failures are exactly the missing-signal work items.
- Full `nautilus-kalshi` lib suite: **780 passed / 4 failed** (784
  total). All 778 pre-existing tests pass (including #254/#276/#278/
  #280/#281 guards); zero regressions.

Run with:

```sh
RUSTUP_TOOLCHAIN=1.100.1 CARGO_TARGET_DIR=/data/cargo-targets/nautilus \
  cargo test --locked --offline -p nautilus-kalshi --lib queue_282_
```
