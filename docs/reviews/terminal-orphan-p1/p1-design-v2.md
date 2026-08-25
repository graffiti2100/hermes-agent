# Terminal Orphan P1 — Durable Settlement Design v2

Date: 2026-08-26 Asia/Taipei  
Status: `REVISED_AFTER_PRO_FAIL_AWAITING_BOUNDED_REREVIEW`  
Baseline: HEAD `e776cba914df71be166034ba410c014e4524a95c`, tree `07ab32f376808b13bd173d169e5a8aded6c9dcfc`

## 0. Revision statement

This v2 supersedes `p1-design.md` for future implementation. It absorbs all mandatory blockers B1–B9 from `pro-review-result.md`. The v1 design, Pro result and disposition remain immutable review history.

No schema/source/live-runtime mutation is authorized by this document.

## 1. Authority boundary

P1 keeps a terminal-specific additive ledger. It does not expand `gateway-managed-root-v1` or create a second Core execution for the same terminal call.

Authoritative truth:

- `terminal_executions`: logical settlement/control root;
- `terminal_execution_attempts`: generation-fenced owner attempt;
- `terminal_settlement_outbox`: safe terminal notification delivery.

Projections, not authorities:

- legacy `messages` rows;
- `sessions` counters/end state;
- UI running/terminal state;
- notification delivery.

Root state is deliberately only `open -> settled`. Dispatch/running/cleanup observations are diagnostics; they never imply retry safety.

## 2. Durable identity contract — B1 closed

### 2.1 Identity

`execution_id` is SHA-256 over canonical length-prefixed bytes of:

1. schema tag `terminal-execution-v2`;
2. `session_id`;
3. durable `assistant_message_id`;
4. `tool_call_id`;
5. `tool_call_ordinal`;
6. immutable request fingerprint.

Do not use naked NUL-delimited concatenation.

### 2.2 Uniqueness

- `UNIQUE(assistant_message_id, tool_call_id)`.
- Store `session_id`, assistant receipt, `tool_call_id`, ordinal and request fingerprint as immutable values.
- Admission requires the supplied tool ID occur exactly once in that assistant row and at the supplied ordinal.
- Same session + same provider/fallback call ID in a later assistant row is legal and creates another execution.
- `turn_id`, `api_request_id`, provider response ID and provider call ID are provenance columns only, not primary identity.

### 2.3 Protected rows

While root is open, exact assistant row may not be updated, deleted, archived, rewound or replaced. After settlement, exact assistant and authoritative result rows remain receipt-protected. Any future rewrite/compaction that needs to replace these rows requires a dedicated typed rewrite transaction preserving execution ID, terminal revision, one active authoritative result and receipt mapping. P1 does not implement that rewrite; generic destructive rewrite fails closed for protected rows.

## 3. Additive schema

### 3.1 `terminal_executions`

Required columns/invariants:

- identity/provenance fields above;
- `state IN ('open','settled')`;
- `current_generation`, `state_revision`, `terminal_revision` with positive bounded integer checks;
- declared timeout, durable settlement deadline;
- immutable request fingerprint;
- nullable terminal fields while open;
- complete result ID/fingerprint/outcome/settled-by/settled-at when settled;
- `resume_barrier_state IN ('none','manual_required','acknowledged')` plus barrier revision and explicit acknowledgement provenance;
- exact canonical artifact receipt if result uses spillover;
- consistency CHECKs for open vs settled.

Indexes only on new tables: session/open-root, state/deadline and result receipt. No historical `messages` index.

### 3.2 `terminal_execution_attempts`

- PK `attempt_id`;
- FK or equivalent enforced invariant to root;
- `UNIQUE(execution_id,generation)`;
- one-active partial unique index;
- state `active|settled|fenced`;
- owner UUID is authority identity;
- PID and Windows process create-time are diagnostics only;
- process create-time stored as exact integer ticks/text, never REAL safety fence;
- lease/state revisions and bounded generation guards.

### 3.3 `terminal_settlement_outbox`

Identity `(execution_id, terminal_revision)`; payload fingerprint; `pending|claimed|delivered`; claim ID, claim revision, lease expiry, attempts, updated time and last error. Claim/reclaim/delivered use claim ID + expected revision CAS. Delivery is at-least-once; consumer dedupes by `(execution_id, terminal_revision,payload_fingerprint)`.

## 4. Durable structural and model-entry barrier — B2/B5 closed

Typed APIs:

- `has_open_terminal_execution(session_id)`
- `assert_no_open_terminal_execution(session_id, operation)`
- `get_manual_terminal_resume_barrier(session_id)`
- `acknowledge_manual_terminal_resume(execution_id, expected_barrier_revision, explicit_user_turn_id)`

Every path below must fail closed while an open root exists:

- resume/reopen and replay sanitization;
- prompt submit/retry/truncate;
- rewind/undo/restore;
- replace/archive/compaction;
- clear/delete/bulk-delete/session rotation;
- provider request build/send;
- session inbox/goal/timer/notification automatic continuation.

DB triggers provide race-safe defense in depth for exact protected assistant/result update/delete, session reopen/delete and matching terminal result insertion.

`sanitize_replay_history()` must run only after the durable gate proves no open root. It may never erase the orphan assistant row before Supervisor settlement.

Unknown/orphan settlement atomically:

- writes `manual_required` barrier;
- conditionally ends session with `orphaned_tool_call`;
- cancels/fences continuation leases and pending automatic inbox/goal/timer ownership for the session;
- prevents every provider request and automatic continuation.

Only a fresh explicit user action may acknowledge the barrier. Acknowledgement permits a new turn; it never reruns the old command. Background/timer/inbox paths cannot acknowledge it.

## 5. Sole writer closure — B3 closed

### 5.1 DB writer guard

When a P1 root matches `(assistant_message_id,tool_call_id)`:

- generic `append_message(role='tool')` aborts;
- only the transaction-private terminal settlement writer may insert the authoritative result;
- exact protected assistant/result update/delete/archive aborts outside a typed protected rewrite context.

Use a connection-local, transaction-scoped settlement binding analogous in spirit to Core authority UDF fencing, but terminal-specific and not Core-domain ownership. The binding includes execution ID, attempt ID, generation, expected state revision and result fingerprint. It is cleared immediately after commit/rollback.

### 5.2 Writer inventory and activation

Before feature activation:

- inventory every `append_message`, flush, replacement and terminal result writer;
- all scoped foreground terminal results route through typed settlement;
- commit receipt stamps result row ID, digest and `_db_persisted` marker into the in-memory message;
- turn-end generic flush skips that exact receipt;
- old-version terminal creators and new authoritative creators may not coexist on one DB.

Acceptance wording: every execution has one immutable authoritative settlement receipt; active transcript has at most one authoritative matching result.

## 6. Time, lease and generation — B4 closed

- Process execution deadline uses `time.monotonic()`.
- Durable lease/deadline comparisons use one SQLite DB-time value per transaction.
- Initial lease 30 seconds; renew every 10 seconds; values remain constants in P1.
- Renewal requires open root, exact attempt/generation/owner UUID and expected lease revision. Expired lease may not renew.
- **Lease expiry does not revoke current-generation final-settlement authority.**
- Current executor settlement owner may submit one real canonical result while its generation remains current, even if lease expired.
- Supervisor eligibility requires both durable settlement deadline and lease expiry.
- When both expire, executor real result and Supervisor unknown result race the same root generation/state revision CAS.
- Supervisor generation++ commit permanently fences old owner.
- Detached backend daemon never holds the settlement primitive.
- Overflow fails closed and alerts; no wrap.

Clock forward jump may conservatively cause earlier unknown after both predicates; an optional confirmation window may reduce false takeover. Clock backward jump delays reconciliation, while the open-root gate continues blocking resume/model entry.

## 7. Transaction boundaries

### 7.1 Admission — one `BEGIN IMMEDIATE`

1. Acquire DB now once.
2. Verify session exists and no open root/manual barrier prevents a new command.
3. Resolve or insert exact assistant row.
4. Validate terminal tool ID exactly once, ordinal and canonical arguments fingerprint.
5. Exact identity/fingerprint duplicate returns existing admission receipt; conflict aborts.
6. Insert generation-1 open root.
7. Insert generation-1 active attempt + lease.
8. If assistant was inserted, update assistant-related counters exactly once.
9. Commit; only then stamp in-memory receipt, emit `tool.started`, checkpoint and dispatch.

Any failure rolls back and backend invocation count is zero.

### 7.2 Renewal

CAS open root + exact attempt/generation/owner UUID + expected lease revision. DB now and new expiry in same transaction.

### 7.3 Executor settlement

Before transaction, perform only pure deterministic shaping and prepare content-addressed artifacts with orphan-safe GC. Final transcript bytes and result fingerprint are fixed.

Transaction:

1. Re-read root/attempt.
2. Require root open and exact current generation/attempt/owner UUID/state revision; lease freshness is not required.
3. Activate transaction-private settlement binding.
4. Reject detached/conflicting authoritative result.
5. Insert one tool result; increment `message_count` once and do not re-add assistant `tool_call_count`.
6. attempt -> settled; root -> settled with terminal revision and complete receipt.
7. For unknown: set manual barrier, cancel/fence continuation leases, conditional session end.
8. Insert outbox row.
9. Commit and clear binding.

After commit only: stamp memory receipt, progress/complete callbacks, sticky UI and best-effort arbitrary hooks. A normal result may continue only after a fresh durable barrier check.

Exact duplicate fingerprint returns existing receipt. Changed fingerprint/stale generation conflicts and runs no post-effect.

### 7.4 Supervisor settlement

Eligibility: root open, settlement deadline expired, active lease expired.

One transaction:

1. Re-read predicates using DB now.
2. CAS generation N -> N+1 and state revision.
3. Fence old attempt.
4. Insert N+1 immediately-settled Supervisor audit attempt.
5. Activate settlement binding and insert synthetic `outcome_unknown` result.
6. Update counter/root receipt/terminal revision.
7. Set manual barrier, cancel continuations, conditional `end_reason='orphaned_tool_call'`.
8. Insert outbox; commit.

No durable `reconciling` intermediate/lease. No kill, retry or rollback.

## 8. Canonical result and post-effects — B6 closed

Classification:

- Pure deterministic shaping: before CAS.
- Content-addressed artifact preparation: before CAS, with shared-safe/orphan-safe GC.
- Side effects: after CAS winner only.

Before CAS: no arbitrary post hook, tool-complete callback, terminal UI complete event, guardrail/mutation durable write or model continuation. CAS loser performs none. Arbitrary post hooks are best-effort after commit and are not crash-replayed. Any correctness-critical reliable effect requires a separate purpose-built idempotent outbox key.

## 9. Supervisor lifecycle — B9 closed by read-only evidence

### 9.1 Gateway primary

Exact source confirms:

- `GatewayRunner` owns active-profile `SessionDB`;
- `start()` runs managed-root startup before adapters;
- `_startup_restore_in_progress` queues inbound work before adapters connect;
- auto-resume is scheduled later;
- background tasks are tracked/cancelled before SessionDB close;
- Windows watchdog revives Gateway but does not write transcript.

Required placement:

1. Create terminal supervisor per canonical DB path.
2. Set startup restore gate before adapters can accept work.
3. Run bounded startup reconciliation after DB/Core preparation and **before** platform connection/auto-resume/provider entry.
4. Only after successful or fail-closed reconciliation readiness may inbound dispatch open.
5. Start one periodic loop per process/DB path, 5-second interval with jitter, bounded batch and indexed new-table scan.
6. On DB unavailable, keep acceptance barrier closed for affected DB and retry conservatively.
7. During shutdown, stop and bounded-await supervisor before SessionDB close; do not rely only on bulk task cancellation.

### 9.2 TUI/Desktop fallback

One supervisor per canonical DB path; startup reconciliation before resume/prompt acceptance; periodic loop shares only DB CAS with Gateway. No process-local singleton assumption across processes.

### 9.3 Multi-profile

Each profile DB has an independent supervisor and readiness barrier. Secondary-profile adapter/message acceptance waits for that profile’s reconciliation readiness.

## 10. Feature activation and rollback — B7 closed

- No authoritative live shadow in P1.
- Optional observation uses a separate non-authoritative table/log; Supervisor, structural gates and writer guards ignore it.
- Feature off means P0 behavior; additive schema may exist.
- Activation preflight proves no old-version terminal creator can write the DB.
- Runtime activation is atomic only after full candidate passes; do not deploy schema/admission half-features independently.
- After first authoritative P1 admission, direct rollback to old code is forbidden.
- Rollback procedure requires new approval: stop admission, drain/settle open roots, resolve manual barriers, release/finish claimed outbox, confirm all terminal creators stopped, then switch.

## 11. Migration

Add tables/new-table indexes/necessary narrow triggers only. No historical messages index, FTS rebuild/optimize, checkpoint TRUNCATE, VACUUM, retention, compaction or Phase B2 work.

Rehearse on representative 2.8 GB DB copy: DDL duration, WAL growth, startup contention, old-release schema-open compatibility and query plans.

## 12. UI/outbox

UI reducer is sticky by `(execution_id,terminal_revision)`. Stale `tool.started` cannot override a durable terminal revision. Reconnect reconstructs from DB result/root/barrier. Unknown is not ordinary 124. Outbox poison events are observable but cannot change settlement truth.

PWA remains out of scope; if required, stop for a separate scope decision.

## 13. Acceptance tests

Minimum mandatory groups:

1. Identity/admission: same-session reused fallback call ID across assistant rows; duplicate ID within row rejected; SQL boundary rollback; backend count zero on failure.
2. Structural/model gates: every resume/reopen/replay sanitizer/rewrite/delete/provider/inbox/goal/timer path fails closed on open root.
3. Lease/CAS: expired lease before deadline still real-settles; executor/Supervisor race; renewal/takeover race; overflow/clock/WAL/Python lock.
4. Writer closure: raw append rejected; post-commit flush skips receipt; one counter/result/outbox; stale owner no effects.
5. Fault process tests: crash after admission, during transaction, after commit, descendant alive, Gateway/TUI startup reconciliation, PID reuse and complete cleanup.
6. Outbox/UI: claim ABA, old claimant rejection, at-least-once dedupe, sticky terminal revision and reconnect.
7. Migration/regression: representative DB copy; query plans only new indexes; P0/Windows/POSIX/concurrent/background/session/Core/Gateway/TUI suites; no maintenance side effects.

## 14. Non-goals

Approval provenance, broad Core adoption, Word/PWA, POSIX rewrite, concurrent/background terminal, Job Object/process-tree containment, descendant kill, filesystem rollback, automatic retry, FTS/retention/Phase B2, historical unique index/bulk repair and deployment remain separate.
