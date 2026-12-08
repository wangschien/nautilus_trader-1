# Issue 281 test suite: error-classification edges

Base: fork `kalshi-live` at `1a285e171a22ddec3c6b52c78ffa4eed91784210`.
Branch: `feature/test-suite-281-20261208`.

This suite is tests-as-spec. It adds 26 deterministic tests: 13 pass and 13 fail
on the base. The full `nautilus-kalshi` library suite is 765 passed / 13 failed
(778 total). All 752 pre-existing tests pass; every failure is a new #281 spec
case. No production code is changed on this branch.

## Nautilus API used

The adapter must use the existing Nautilus
`nautilus_live::execution::failure::CommandFailure` classification
(`Ambiguous` / `NotSent` / `VenueRejected`) and the standard order events
emitted through `ExecutionEventEmitter` (`OrderRejected` for submissions;
`OrderModifyRejected` / `OrderCancelRejected` on mutation paths). The adapter
reports the venue outcome as-is; Nautilus `OrderManager` and `Cache` own order
state. No parallel error tracker, retry state machine, or recovery state
machine is required or allowed by this spec.

## Knowledge-base citations

Both required knowledge bases were read before writing the tests.

- `docs/memory/nautilus-structure.md` section 2: `OrderManager` manages order
  lifecycle and command relationships, while authoritative order objects live
  in `Cache`; it handles events such as `handle_order_rejected`.
- `docs/memory/nautilus-structure.md` section 3: `Cache` is the single source
  of truth for orders and positions; strategy/adapter code must not keep a
  parallel order table.
- `docs/memory/nautilus-structure.md` section 4: strategy handlers include
  `on_order_rejected`, `on_order_updated`, and `on_order_filled`; the strategy
  tracks only its own intent and issues `submit_order` / `modify_order` /
  `cancel_order`.
- `docs/memory/nautilus-structure.md` section 5: `ExecutionEngine::process`
  writes venue events into `Cache` and publishes them to strategy handlers;
  reconciliation is fallback/gap-fill, not the routine path.
- `docs/memory/nautilus-structure.md` section 7: venue WebSocket/REST evidence
  enters through the adapter execution client, becomes standard Nautilus order
  events, then flows through `ExecutionEngine` to `Cache`, `OrderManager`, and
  strategy handlers.
- `docs/KNOWLEDGE.md` section 4, OrderManager rule: Nautilus already manages
  order state, fills, cumulative quantity, positions, and amend confirmation;
  do not build a parallel state machine, tracker, confirmation machine, or
  reconciliation mechanism.
- `docs/KNOWLEDGE.md` section 4, execution rule: a write is sent once; a write
  ending in 429/5xx/409/disconnect is outcome-unknown and must be reconciled
  before any resend. This is why a headerless 429 stays `Ambiguous`.
- `docs/KNOWLEDGE.md` section 4, rate-limit rule: 429 handling is already
  source-verified; headered definitive 429 behavior from #5854/#5863 must be
  preserved.

## Polymarket-first inspection

Polymarket classification is centralized in
`crates/adapters/polymarket/src/execution/types.rs:34`
(`classify_http_command_failure`): unknown submit outcome -> `Ambiguous`;
local burst/URL failures -> `NotSent`; everything else -> `VenueRejected`.

The unknown-outcome predicate is
`crates/adapters/polymarket/src/http/error.rs:195`
(`Error::is_submit_outcome_unknown`). It treats transport, timeout, decode,
HTTP 425, HTTP 5xx, and a 429 without signer-limiter headers as unknown
(`error.rs:197-201`). It treats `Auth` and `BadRequest` as definitive
(`error.rs:202-207`). The comment at `error.rs:192-194` states the 429 rule:
definitive only when `Poly-RateLimit-Remaining`, `Poly-RateLimit-Reset`, or
`Poly-RateLimit-Tier` is present.

Polymarket tests pin the same edges:
`execution/types.rs:84` headerless 429 and timeout are `Ambiguous`;
`execution/types.rs:100` bad request and headered rate-limit response are
`VenueRejected`; `execution/types.rs:118` local burst exceeded is `NotSent`.

Kalshi response evidence currently retains only two headers:
`Retry-After` into `ResponseEvidence::retry_after` and `X-Request-ID` into
`ResponseEvidence::request_id`
(`crates/adapters/kalshi/src/http/parse.rs:104-105`,
`crates/adapters/kalshi/src/http/error.rs:104-112`). Therefore this spec
defines a headered Kalshi 429 as a 429 whose evidence has
`retry_after: Some(_)`. `X-Request-ID` alone is not a rate-limit header.

## Current Kalshi classification table

| Input | Current Kalshi result | Required result | Evidence |
| --- | --- | --- | --- |
| Bare `Http`/`Status` 400, 401, or 403 with no structured venue code | `Ambiguous` | `VenueRejected` | `classify_failure` only rejects recognized structured venue codes at `execution/submit.rs:578-591`; `venue_code` returns `None` for bare errors at `submit.rs:593-603`. |
| `KalshiHttpError::Authentication(_)` | `NotSent` | `VenueRejected` | `Authentication` is listed in `is_definitely_not_sent` at `http/error.rs:203-212`, so `classify_failure` returns `NotSent` before any venue-rejection check. |
| Structured venue 400/401/403/409 with a recognized rejection code | `VenueRejected` | unchanged | Existing test `failure_classification_requires_definitive_rejection` at `execution/submit.rs:1062`. |
| Headerless 429: `Status(429)`, `Http`/`Venue` 429 with `retry_after: None`, including venue code `too_many_requests` or request-id-only evidence | `classify_failure` returns `Ambiguous`, but single/batch resolve bypasses classification and rejects definitively | `Ambiguous`; keep uncertain and request recovery | Bypass in `Submission::resolve` at `execution/submit.rs:155-168` and batch `resolve_submissions` at `execution/batch.rs:277-299`. |
| Headered 429: `Http`/`Venue` 429 with `retry_after: Some(_)` | `classify_failure` returns `Ambiguous`, but resolve bypass rejects definitively | `VenueRejected`; reject, release reservation, skip recovery refresh | Required #5854/#5863 behavior; current behavior tests pass only because of the bypass. |
| Network, transport timeout, HTTP 503, canceled after dispatch | `Ambiguous` | unchanged | Guard tests in this suite. |
| Local quota, local validation, canceled before dispatch | `NotSent` | unchanged | Existing local-failure test at `execution/submit.rs:1132`; guard tests in this suite. |

## Test map

All new tests are named with the `issue_281_` prefix.

### Classification tests in `crates/adapters/kalshi/src/execution/submit.rs`

- `issue_281_bare_4xx_and_authentication_are_venue_rejected` (7 cases, all
  fail on base): bare `Http` 400/401/403, bare `Status` 400/401/403, and
  `Authentication` must classify as `CommandFailure::VenueRejected`.
- `issue_281_headerless_429_is_ambiguous` (4 cases, pass on base):
  `Status(429)`, headerless `Http` 429, headerless `Venue` 429 with
  `too_many_requests`, and request-id-only 429 must classify as
  `CommandFailure::Ambiguous`. These pass at the classifier level; the failing
  behavior tests below prove resolve currently bypasses the classifier.
- `issue_281_headered_429_is_venue_rejected` (2 cases, fail on base):
  `Http` and `Venue` 429 with `Retry-After` evidence must classify as
  `CommandFailure::VenueRejected`.
- `issue_281_network_and_not_sent_classification_is_unchanged` (7 cases, pass
  on base): network, transport timeout, 503, and canceled-after-dispatch stay
  `Ambiguous`; quota, validation, and canceled-before-dispatch stay `NotSent`.

### Single-order behavior tests in `submit.rs`

- `issue_281_headerless_429_keeps_submission_uncertain_and_requests_recovery`
  (fails on base): `Status(429)` must not resolve, must not emit
  `OrderRejected`, must invalidate readiness/epoch, and must send
  `PrivateStreamCommand::Refresh`.
- `issue_281_headered_429_rejects_submission_and_skips_recovery` (passes on
  base): headered 429 resolves, emits one `OrderRejected` with reason
  `rate limited (HTTP 429)`, releases the reservation, preserves
  readiness/epoch, and sends no refresh. This is the #5854 guard.
- `issue_281_bare_403_rejects_submission_without_recovery` (fails on base):
  bare 403 resolves as a rejection, releases the reservation, preserves
  readiness/epoch, sends no refresh, and does not use the not-sent reason.

### Batch behavior tests in `crates/adapters/kalshi/src/execution/batch.rs`

- `issue_281_headerless_whole_batch_429_is_ambiguous` (fails on base):
  whole-batch `Status(429)` must be incomplete, reject no child, invalidate
  readiness/epoch, and send refresh.
- `issue_281_headered_whole_batch_429_rejects_every_child_and_skips_refresh`
  (passes on base): headered whole-batch 429 completes, rejects every child,
  releases every reservation, preserves epoch, and sends no refresh. This is
  the #5863 guard.
- `issue_281_bare_whole_batch_403_rejects_every_child_without_recovery`
  (fails on base): bare whole-batch 403 completes by rejecting every child,
  releases reservations, preserves readiness/epoch, and sends no refresh.

## Resolution direction

1. Make `classify_failure` the single classification boundary for submit,
   batch submit, and mutation failures. Remove the unconditional 429 bypasses
   in `Submission::resolve` and batch `resolve_submissions`, or gate them on
   the same headered-429 predicate used by `classify_failure`.
2. Classify bare `Http`/`Status` 400, 401, and 403 as `VenueRejected`.
   Classify `Authentication` as `VenueRejected` for command-failure purposes,
   matching Polymarket `Auth`. Do not let `is_definitely_not_sent` pre-empt
   that classification in `classify_failure`.
3. Classify 429 as `VenueRejected` only when response evidence contains
   `Retry-After` (`retry_after: Some(_)`). Headerless 429, including
   `Status(429)`, structured `too_many_requests` without `Retry-After`, and
   request-id-only evidence, is `Ambiguous`.
4. Preserve headered-429 behavior exactly: single order rejects with
   `rate limited (HTTP 429)`, releases the hold/reservation, and skips the
   immediate recovery refresh; whole batch rejects every child, releases every
   hold, and skips refresh.
5. Treat definitive bare/Auth failures consistently in single and batch paths:
   reject the order/children, release reservations, preserve readiness/epoch,
   and do not request recovery. Batch resolution must handle
   `VenueRejected` as a definitive child rejection, not only `NotSent`.
6. Keep network/timeout/5xx/canceled-after-dispatch as `Ambiguous` and local
   quota/validation/canceled-before-dispatch as `NotSent`.
7. Existing tests named `status_only_429_rejects_submission_and_releases_reservation`
   (`execution/submit.rs:868`) and
   `whole_batch_429_rejects_every_child_and_skips_refresh`
   (`execution/batch.rs:856`) encode the old headerless-429 behavior. The
   implementation must update those fixtures to headered 429 evidence or
   replace their expectations with the new ambiguous behavior; they are spec
   corrections, not regressions. This test-suite branch leaves them untouched
   so the base result remains 752 pre-existing passes.
