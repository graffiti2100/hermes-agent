# Terminal Orphan P1 v2 Implementation Plan

> **Status:** revised after Pro `FAIL`; awaiting bounded GitHub-primary design re-review and user approval. No implementation/schema/live mutation is authorized.

**Goal:** Implement the reviewed v2 terminal-specific durable settlement domain for one single foreground terminal call.

**Design:** `D:/Google antigravity/hermes-ops/learning/reviews/2026-08-26-terminal-orphan-p1-design-pro-review/p1-design-v2.md`

**Disposition:** `D:/Google antigravity/hermes-ops/learning/reviews/2026-08-26-terminal-orphan-p1-design-pro-review/pro-review-disposition.md`

## Hard gates

1. Bound v2 review through GitHub-primary evidence.
2. User text approval before implementation.
3. Visible, interactive Codex IDE only; no background Codex CLI.
4. Isolated worktree/temp DB only until candidate verified.
5. Separate approval before live schema activation, release build, pointer switch, restart, deployment or rollback.

## Task 0 — Exact baseline and creator inventory

- Verify HEAD/tree `e776cba...` / `07ab32f...` and clean isolated worktree.
- Inventory every terminal creator/result writer, `append_message`, provider entry, replay sanitizer, continuation, rewrite/delete and per-profile DB path.
- Prove no old-version creator can coexist at activation.
- Produce allowlist and tests before edits.

## Task 1 — RED identity/schema tests

Create focused repository tests for:

- `(assistant_message_id,tool_call_id)` identity and ordinal;
- same-session repeated fallback ID across different assistant rows;
- duplicate ID within one assistant row rejection;
- canonical length-prefixed fingerprint;
- root open/settled consistency;
- attempt one-active generation and bounded revisions;
- outbox claim ABA;
- SQL failure at every boundary rolls back and backend invocation remains zero.

## Task 2 — Additive repository/schema, feature off

Implement in `hermes_state.py` or a narrowly factored terminal-ledger repository:

- three v2 tables and new-table indexes;
- typed admission/renew/settle/reconcile/query/barrier/outbox APIs;
- connection-local transaction settlement binding;
- narrow DB triggers for protected rows/session/result writer;
- no messages index, FTS, maintenance or live shadow.

Verify on temp DB and representative 2.8 GB copy; no live DB.

## Task 3 — Durable structural and model-entry gates

Add `assert_no_open_terminal_execution` and manual-barrier checks at all inventoried chokepoints:

- resume/reopen before replay sanitization;
- retry/truncate/rewind/undo/restore;
- replace/archive/compact/clear/delete/rotation;
- every provider request build/send;
- session inbox, goal/timer/notification continuation;
- Gateway/TUI prompt submission.

Tests must show each fails closed and cannot erase orphan evidence.

## Task 4 — Strict admission before dispatch

- Resolve/insert assistant row + root + generation-1 attempt + lease in one `BEGIN IMMEDIATE`.
- Commit before `tool.started`, checkpoint or backend worker spawn.
- Admission failure invokes backend zero times.
- Stamp durable receipt only after commit.

## Task 5 — Sole writer closure and durable settlement

- Route scoped foreground terminal result exclusively through typed settlement.
- Reject generic matching raw append by DB guard.
- Complete repo-wide writer closure.
- Canonicalize final transcript bytes and content-addressed artifact receipt before CAS.
- Commit one result/counter/root/attempt/barrier/continuation fence/outbox transaction.
- Stamp result ID/digest/`_db_persisted` receipt after commit.
- No CAS-loser effects.

## Task 6 — Lease/generation semantics

- 30-second lease, 10-second renew with DB time.
- Expired lease blocks renew but not current-generation final settlement.
- Supervisor takeover only after deadline + lease expiry.
- Real executor result and Supervisor unknown race same CAS.
- Generation++ fences old writer; overflow fails closed.

## Task 7 — Continuation/manual-resume barrier

- Unknown settlement atomically sets `manual_required` and cancels/fences session continuations.
- Automatic inbox/goal/timer/notification cannot clear barrier.
- Explicit new user action CAS-acknowledges barrier and starts a new turn without rerunning old command.
- Normal completed result can continue only after post-commit durable gate recheck.

## Task 8 — Gateway-primary Supervisor and TUI fallback

Gateway wiring:

- one supervisor per canonical profile DB;
- startup reconcile before adapters, auto-resume and provider acceptance;
- keep startup acceptance barrier closed if DB unavailable;
- periodic 5-second+jitter bounded scan tracked by lifecycle;
- explicit bounded stop/await before SessionDB close.

TUI/Desktop:

- startup reconcile before resume/prompt acceptance;
- one loop per DB path;
- DB CAS only; no cross-process singleton assumption.

Windows watchdog remains liveness-only.

## Task 9 — Outbox/UI terminal revision

- At-least-once claim/reclaim with claim revision.
- Sticky UI reducer keyed by execution+terminal revision.
- Stale `tool.started` cannot override terminal.
- Reconnect reconstructs from durable DB.
- PWA changes require separate scope approval.

## Task 10 — Real crash/fault matrix

Harmless processes/temp DB only:

- crash after admission/before dispatch;
- crash during settlement;
- crash after commit/before callbacks/outbox;
- descendant remains alive;
- executor vs Supervisor and two-Supervisor races;
- lease expiry before deadline still real-settles;
- late stale owner no writes/effects;
- PID reuse, DB unavailable/recovery, Python lock/WAL contention;
- startup reconciliation Gateway/TUI/multi-profile;
- no leaked process/thread/temp file.

## Task 11 — Migration/regression verification

- representative DB-copy DDL duration/WAL/startup/query-plan evidence;
- feature-off exact P0 behavior;
- all P0 Windows drain/settlement tests;
- POSIX/concurrent/background unchanged;
- resume/rewind/compression/delete/provider/inbox/continuation suites;
- Core authority/adoption unchanged;
- Gateway/TUI lifecycle;
- no FTS/retention/Phase B2 side effects.

## Task 12 — Review/commit/deployment brake

- task-scoped commits: repository/schema; lifecycle gates; admission; settlement/effects; continuation barrier; Supervisor; outbox/UI.
- runtime activation only after complete candidate passes; no half-deployment.
- record exact HEAD/tree/tests/risks.
- stop before live schema/release/restart/deployment.

## Acceptance

- no dispatch without durable admission;
- one immutable settlement receipt and at most one active authoritative matching result;
- open root blocks every structural/model/automatic-continuation path;
- lease expiry creates no writer void;
- takeover permanently fences old generation;
- unknown never retries/kills/rolls back;
- commit precedes all non-idempotent post-effects;
- multi-Supervisor race produces one result/counter/end/barrier/outbox;
- reconnect clears ghost-running from durable truth;
- no protected adjacent system changes.

【守則檢視】：等待 GitHub-primary bounded review 與使用者文字核准後，才可交給可見 Codex IDE。
