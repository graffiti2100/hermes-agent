# Phase 4 Wave 2 — Acceptance Record

## Verdict

**LOCAL_PASS candidate for Phase 4 Wave 2; exact final Git binding is recorded in the post-commit Wave 2 checkpoint.**

This record is bound to accepted C1 base `85a03413135cabdac0a77e249d331bd519ece04e` (tree `bd5659e9a34c433842b26ee27e4ce908b7184fb5`) and isolated branch `codex/phase4-wave2-core-runtime`.

Acceptance is local engineering evidence only. It does not authorize merge, push, PR creation, deployment, restart, migration, surface cutover, live DB/config/service/runtime mutation, or release-pointer change.

## Task-scoped commit chain through Task 7

| Task | Commit | Tree | Subject |
| --- | --- | --- | --- |
| 1 | `01495301e875b259951752f5838a2065bba72d72` | `fa368f99cf9c95237d89e34c80fbd98710fe3af7` | `feat(core): define wave2 runtime state and reducer` |
| 2 | `5ea4f5576a2ab43b0d798c694e04689972b5f7e3` | `91ed5ee3dea2e785deee8d8f17b795969e52adbb` | `feat(core): add durable execution ledger` |
| 3 | `5eae8cb4ed3aae25f4d8ad17493745954e39ea81` | `415a6f10ca7dd757150fd74fde1b7aa56bbad3c3` | `feat(core): add bounded execution service` |
| 4 | `bcdc67e0951efb721cd68ccd1d78da337e5e8402` | `f39dd483079f93012662dabf3b6e74061f47101d` | `feat(core): bridge terminal outcomes to durable completion` |
| 5 | `e0b690dc4fb86d524ee01b9bc21f5909a4598d07` | `6e477689c7c31f14b3bc710f2b3aaeb994328706` | `feat(core): add executable admission compatibility seam` |
| 6 | `65692db48556aae55147a9435d7d8ff58a78fcdf` | `de9584f76f32ec2974c2d64727a6491b43a12fe2` | `feat(core): reconcile interrupted work and project execution truth` |
| 7 | `a9c70dc229565394d81acf3f1344440d83021ac9` | `43c3523ecbe17cf227e551e49da8db5ba3cd0c84` | `test(core): verify wave2 foundation and non-migration` |

Task 8 commit/HEAD/tree are recorded after the final task-scoped local commit.

## Task 7 RED → GREEN and integration evidence

RED before the Task 7 files existed:

```text
scripts/run_tests.sh tests/agent/core_runtime/test_integration.py tests/agent/core_runtime/test_surface_absence.py -q
No test files to run
exit 1
```

Focused GREEN, repeated after the Task 7 commit:

```text
2 files, 11 tests passed, 0 failed
```

The integration harness uses real temporary SQLite repositories and the existing durable completion rail. It covers:

- synthetic managed root, managed child, detached, maintenance, and standalone classes;
- blocked-worker concurrency with responsive query, another-lane admission, and truthful cancellation;
- parent/child lineage, retry identities, and stale-fence rejection;
- a fresh projection client after in-memory client destruction;
- Core/DB reopen after terminal persistence, startup completion reconciliation, claim, disposition, and ack;
- structural absence of Core imports/references in reviewed creators;
- exact Wave 2 allowlist and protected zero-diff checks.

## Creator/surface regression evidence and environment-limited omissions

The governing Task 7 command was executed exactly. Every collected file other than `tests/gateway/test_api_server.py` passed; the result was:

```text
47 files discovered
611 tests passed
0 test failures
1 collection error: ModuleNotFoundError: No module named 'aiohttp'
exit 1
```

The repository-standard narrower Gateway selection was then used as permitted by the governing plan:

```text
scripts/run_tests.sh \
  tests/gateway/test_config.py \
  tests/gateway/test_async_delivery_capability.py -q

2 files, 95 tests passed, 0 failed
```

A broader candidate selection including `test_multiplex_adapter_registry.py` was not used as acceptance evidence: its synchronous tests passed, but four async tests could not execute because `pytest-asyncio` is absent. No dependency manifest or environment was modified to make a tracker green. The API behavior suite remains an explicit environment-limited omission; structural PWA/API non-migration is independently enforced by `test_surface_absence.py` and Git zero-diff checks. No product test failure was hidden or relabeled.

## C1 and reviewed-artifact binding

The exact zero-diff gate passed against the accepted C1 base for `agent/core_contracts/**` and the frozen reviewed artifacts.

Current SHA-256 values match the frozen binding:

```text
reviewed-manifest-v6.json              5aad6e830c26054031436e575959b1b69da63898ab2f964915ea4cc42021c84a
reviewed-manifest-validate.py          c8cceee7648664e187a99afae2748f652d635b164519c8dfff1147586da2765f
reviewed-manifest-negative-tests.py    b577c1fdc88b869b1213d392cab48e7e6484e4d51751ed4047854aa865e8f7ab
```

The frozen manifest validator returned `PASS` with schema version 6, 9 stages, 31 rows, 1 cross-cutting contract, 69 planned tests, and no errors. The frozen negative-test script itself could not execute from its frozen destination because it looks for the original filename `phase4_p0e_manifest_validate.py`; that protected script was not changed. This is recorded as an artifact-runner path limitation, not a manifest failure.

## Temporary-database migration evidence

`tests/agent/core_runtime/test_repository.py` runs only against pytest temporary paths. Its 16 passing tests include:

- a fresh database with schema version 18 Core tables/indexes;
- declarative upgrade of a temporary existing v17 database;
- duplicate admission/command and sequence-race behavior;
- attempt fencing and terminal immutability;
- rollback after injected failure;
- atomic rollback after each admit/queue/attempt statement group;
- idempotent atomic admission with one recoverable active attempt;
- indexed late-observation replay/conflict beyond a 1,000-row reconnect page;
- read-only open that does not initialize schema.

No live DB was opened in write mode or migrated.

## Final Task 8 verification

Task 8 RED was the verified absence of both required documentation files (`test -f ...` exited 1). After the documents were created, the governing final commands returned:

```text
scripts/run_tests.sh tests/agent/core_contracts tests/agent/core_runtime -q
18 files, 254 tests passed, 0 failed

uv run --offline ruff check agent/core_runtime tests/agent/core_runtime \
  hermes_state.py tests/agent/core_contracts/test_import_boundary.py
All checks passed!

git diff --check
pass

git status --short
?? docs/architecture/phase4/WAVE2-ACCEPTANCE.md
?? docs/architecture/phase4/WAVE2-CORE-RUNTIME.md

git diff --exit-code 85a03413135cabdac0a77e249d331bd519ece04e -- <protected paths>
PROTECTED_ZERO_DIFF
```

The pre-commit status contained exactly the two Task 8 allowlisted documentation files. The same canonical test, ruff, diff, protected-path, branch/ancestry, HEAD/tree, and clean-status gates are repeated after the Task 8 commit; their exact binding is stored in the final checkpoint.

## Post-acceptance B1 crash-atomic admission remediation

GitHub Issue #27 was produced by GPT-5.6 Thinking rather than the requested Pro mode, so it is not accepted as the external Pro gate. Its B1 hypothesis was nevertheless reproduced independently against the fixed Task 8 candidate: an injected failure after durable `admit` left an `admitted`/nonterminal execution; startup reconciliation found no active attempt; and fresh-service replay failed with `RepositoryConflict: durable execution exists without a process-local worker`.

The remediation keeps lane reservation first and replaces the service's three separate durable calls with one transaction that records admission, `ADMIT`, `QUEUE`, and the initial active fenced attempt. Test-only failures after execution insertion, admit receipt/event, queue receipt/event, and attempt insertion/event all roll back to zero Core rows. A post-commit lane submission failure now removes the process-local worker record and persists terminal `interrupted`; process loss after commit remains recoverable through prior-epoch startup reconciliation without automatic replay.

RED and GREEN evidence:

```text
focused RED: 6 failed
  - 5 missing atomic-admission cases
  - 1 queued/nonterminal submit-failure orphan

focused GREEN: 6 passed
repository/service/reconcile: 28 passed
all Core runtime: 101 passed
Task 7 integration/non-migration: 11 passed
canonical Core/C1: 18 files, 261 passed
governing broad regression: 618 passed, 0 failed; unchanged aiohttp collection limitation
narrower Gateway selection: 95 passed
ruff: All checks passed!
git diff --check: pass
```

The remediation changes no schema version, creator/surface, dependency, configuration, launcher, endpoint, port, completion authority, or live database/runtime. Its exact commit/HEAD/tree and final post-commit reruns are recorded in the remediation checkpoint.

## Pro Issue #28 B2/B3 remediation

The compliant GPT-5.6 Pro review in GitHub Issue #28 confirmed B1 closed and returned `FAIL_WAVE2_BLOCKERS` for two additional correctness defects. Both were independently reproduced before production changes:

- B2: after 1,001 progress events, durable terminal truth existed but completion publication raised `CompletionBridgeError: terminal projection has no durable terminal event` because a bounded reconnect page was used as internal authority;
- B3: with ordinary control capacity deterministically full, a worker terminal observation raised `ControlQueueFull` because ordinary and non-droppable internal ingress shared the same fail-fast capacity.

The tests-only RED baseline is followed by two independent rollback units. B2 adds a direct lookup over the existing unique durable event-ID/fingerprint, performs exact replay/conflict determination before reducer transition validation, and sources completion `created_at` from persisted `core_executions.terminal_at`; public pagination remains capped and reconnectable. B3 retains one physical FIFO and one serialized authority, limits ordinary callers with fail-fast permits, and reserves bounded FIFO ingress calculated from active worker/cancel producers plus shutdown for lifecycle, terminal, cancellation, fallback, cleanup, and shutdown work.

Integrated verification:

```text
focused B2+B3: 51 passed
all Core runtime: 107 passed
canonical Core/C1: 18 files, 267 passed
governing broad regression: 624 passed, 0 failed; unchanged aiohttp collection limitation
narrower Gateway selection: 95 passed
ruff: All checks passed!
git diff --check: pass
manifest validator / protected zero-diff: pass
```

The two delegated leaf runs reached their 600-second execution limit without summaries or commits. Foreground readback found only allowlisted changes, independently inspected the diffs, ran focused tests, corrected one deterministic cancel-test ordering race, and created separate B2 and B3 local commits before controlled integration. No agent self-report was accepted as proof.

## Pro Issue #29 shutdown-lifecycle remediation

The compliant GPT-5.6 Pro review in GitHub Issue #29 confirmed B1, B2, and the original B3 saturation attack closed, but returned `FAIL_WAVE2_BLOCKERS` for B3-R1: `_call()` checked `_running` outside the physical insertion boundary, `stop(timeout=...)` began its deadline after an unbounded internal future wait, and concurrent stop/restart had no single-owner lifecycle.

Both primary chains were reproduced deterministically before the production change. A queue-insertion barrier proved that stop could set `_running=False` and consume its sentinel while an already accepted call had not yet entered the FIFO. A blocked control function proved that `stop(timeout=0.05)` remained alive beyond 0.3 seconds. The remediation adds an explicit private lifecycle state, linearizes acceptance/permit/FIFO insertion and the unique stop request under one lock, gives concurrent stop callers one shared completion future, starts one deadline before any wait, leaves a timed-out service in `STOPPING`, and permits restart only after the original control-loop finalizer reaches `STOPPED`.

The single physical FIFO and repository authority remain unchanged. Shutdown uses the existing reserved ingress, durably interrupts unresolved workers, and does not claim daemon worker threads were killed. Finalization fails pending calls with `ServiceControlFailed`, restores ordinary permits exactly once, clears stale process-local worker ownership, and records a bounded typed `ServiceHealthIssue` for control-owner, adapter fallback/close, cancel fallback, and cleanup failures that were previously swallowed.

Deterministic lifecycle/fault coverage includes:

- accepted-call versus stop-request ordering;
- a real bounded initial stop timeout and restart rejection while `STOPPING`;
- two concurrent stop callers, one stop request, and a clean restart;
- ordinary saturation plus stop ingress;
- adapter-return and adapter-exception fallback during stop;
- cancel-failure disposition during stop;
- unexpected control-owner exit, typed pending-future failure, exact permit restoration, and restart with no stale sentinel.

Integrated verification:

```text
service lifecycle/fallback matrix: 18 passed
all Core runtime: 114 passed
canonical Core/C1: 18 files, 274 passed
governing broad regression: 631 passed, 0 failed; unchanged aiohttp collection limitation
narrower Gateway selection: 95 passed
ruff: All checks passed!
git diff --check: pass
manifest validator / protected zero-diff / 26-file allowlist: pass
```

The remediation changes no schema, event/command/completion authority, creator/surface, dependency, configuration, launcher, endpoint, port, or live database/runtime. A fresh external review must bind the new exact SHA/tree; local GREEN evidence is not represented as external acceptance.

## Pro Issue #30 finalizer/deadline remediation

The compliant GPT-5.6 Pro review in GitHub Issue #30 retained B1, B2, the original B3 saturation property, and the normal stop-lifecycle improvements, but returned `FAIL_WAVE2_BLOCKERS` for three remaining B3-R1 paths. All three were independently reproduced against the repository before production changes:

- a `WorkerLane.shutdown(timeout=0.2)` call took approximately `0.4038s` because `wait_idle()` consumed one timeout and thread joins created a second;
- a barrier after the unexpected-owner final queue drain allowed a late ordinary call to remain blocked with no disposition;
- unexpected owner exit left durable terminal state unset, `_workers` populated, and captured lanes/signals accepting before restart.

The remediation propagates one absolute monotonic deadline through `BoundedWorkerLanes` and every `WorkerLane` wait/join while preserving shorter caller phase budgets such as nonblocking retirement. The unconditional control-loop finalizer now closes acceptance and captures the owner generation under the lifecycle lock before any final drain, durably interrupts unresolved workers when repository truth is available, makes captured lanes/signals nonaccepting, clears process-local worker ownership, fails the now-closed queue, and only then publishes `STOPPED`. Normal stop continues to use one FIFO stop request and does not duplicate retirement waits.

Deterministic Issue #30 RED/GREEN evidence:

```text
RED deadline: requested 0.2s, observed 0.4038s
RED final-drain race: late caller remained alive
RED stale generation: terminal_state remained None

focused deadline/finalizer GREEN: 3 passed
workers + service: 25 passed
all Core runtime: 117 passed
canonical Core/C1: 18 files, 277 passed
governing broad regression: 634 passed, 0 failed; unchanged aiohttp collection limitation
narrower Gateway selection: 95 passed
ruff / diff / manifest / protected / 26-file allowlist: pass
```

The deadline test now uses a deterministic monotonic clock and records the exact idle-wait deadline and join budget: after 50ms is consumed from a 200ms phase, the join receives only 150ms. This directly rejects a fresh 200ms join budget without depending on Windows scheduler latency.

The remediation changes no schema, repository/completion authority, physical FIFO count, reserved-ingress calculation, creator/surface, dependency, configuration, launcher, endpoint, port, or live database/runtime. A fresh external review must bind the final exact SHA/tree; no local GREEN result is represented as external acceptance.

## Pro Issue #31 generation-finalization remediation

The compliant GPT-5.6 Pro review in GitHub Issue #31 accepted the intended Issue #30 paths and retained B1, B2, original B3 saturation, terminal/fence/completion/schema/non-migration boundaries, but returned `FAIL_WAVE2_BLOCKERS` for universal failure containment. Foreground tests independently reproduced each path before production changes:

- a public stop during unexpected-finalizer `STOPPING` reached an untyped `AssertionError` because no shared finalization future/event existed;
- `_StopRequest` receipt set the normal-retirement flag before interruption/readiness succeeded, allowing an interruption failure to skip fallback retirement while old lanes/signals remained accepting;
- a lane-retirement exception escaped before the final FIFO drain, leaving a pending ordinary caller blocked and its permit held;
- one worker repository/query failure prevented a later independently readable worker from receiving durable `INTERRUPTED` truth;
- a normal leader retirement exception was raw and its readiness event could be mistaken for successful retirement.

The remediation creates/adopts the shared generation finalization context for every `STOPPING` transition, treats readiness as successful only when the shared future carries no leader-retirement failure, contains interruption and each lane/signal retirement phase independently, always dispositions the closed FIFO, and retains nonaccepting owner evidence in disposal-required `STOPPING` when cleanup cannot be proven. Worker interruption now continues record-by-record before raising one typed aggregate failure.

Deterministic Issue #31 RED/GREEN evidence:

```text
RED unexpected STOPPING follower: AssertionError
RED premature normal retirement: old lanes remained accepting
RED retirement exception: pending caller remained blocked
RED multi-worker interruption: later worker terminal_state remained None
RED leader retirement failure: raw RuntimeError

focused Issue #31 containment GREEN: 5 passed
service suite: 25 passed
all Core runtime: 122 passed
canonical Core/C1: 18 files, 282 passed
governing broad regression: 639 passed, 0 failed; unchanged aiohttp collection limitation
narrower Gateway selection: 95 passed
ruff / diff / manifest / protected / 26-file allowlist: pass
```

The remediation changes no schema, repository/completion authority, FIFO count, reserved-ingress formula, creator/surface, dependency, config, launcher, endpoint, port, or live runtime. A new external review must bind the exact clean candidate; Issue #31 is retained as a failed review, not acceptance.

## Pro Issue #32 shared-finalization completion remediation

GPT-5.6 Pro Issue #32 accepted all isolated Issue #31 paths and retained B1, B2, original B3, Issue #30, repository/fence/terminal/completion/schema/non-migration boundaries, but found that leader failure, control finalization, and pending-stop disposal could concurrently perform non-atomic `done()` then `set_*()` on one shared future.

A deterministic `RacingFuture` test forced leader and finalizer to snapshot `done=False` before either setter. The prior implementation returned raw `InvalidStateError`. The remediation makes the control finalizer the sole finalization completion authority: leader retirement failure is recorded in the generation context and readiness is set without future completion; control reads that typed failure and performs fallback retirement; pending `_StopRequest` drain does not complete the shared future. The finalizer publishes lifecycle/owner/queue truth and then completes the future once.

```text
RED composed completion race: InvalidStateError
GREEN composed completion authority + queued-stop disposition: 2 passed
service suite: 27 passed
all Core runtime: 124 passed
canonical Core/C1: 18 files, 284 passed
governing broad regression: 641 passed, 0 product failures; unchanged aiohttp limitation
narrower Gateway selection: 95 passed
ruff / diff / manifest / protected / 26-file allowlist: pass
```

No queue, authority, schema, dependency, config, creator/surface, endpoint/port, launcher, live runtime, or completion-boundary expansion was introduced. Issue #32 remains a failed review until a fresh exact-candidate Pro review closes it.

## Pro Issue #33 stale stop-leader generation-fence remediation

GPT-5.6 Pro Issue #33 confirmed the Issue #32 single-generation completion race was closed but found that a delayed old stop leader could write `_stop_retirement_failure` after `STOPPED` and restart because the service-wide field write was not fenced to the leader's captured stop future.

Two deterministic barrier tests establish the exact failure orderings. In both, the old control finalizer first publishes `STOPPED`, a fresh generation starts and accepts an ordinary control call, and the stale old leader is then released. One ordering releases it while the new generation is `RUNNING`; the other releases it after the new generation has entered `STOPPING`. Before remediation both tests observed the stale failure in the current generation.

The leader write is now accepted only under `_lifecycle_lock` when lifecycle state is `STOPPING`, the service's current stop future is the exact future captured by that leader, and no current retirement failure is already present. Rejected stale writes do not alter the old caller's typed `ServiceControlFailed` or captured readiness signal. Both orderings now leave current-generation context empty and permit a clean current-generation stop.

```text
Issue #33 focused stale-leader orderings: 2 passed
service suite: 29 passed
all Core runtime: 126 passed
canonical Core/C1: 18 files, 286 passed
governing broad regression: 643 passed, 0 product failures; unchanged aiohttp limitation
narrower Gateway selection: 95 passed
ruff / diff / manifest / protected / 26-file allowlist / ancestry / cleanliness: pass
```

No queue, repository authority, schema, dependency, config, creator/surface, endpoint/port, launcher, live runtime, or completion-boundary expansion was introduced. Issue #33 remains a failed review until a fresh exact-candidate Pro review closes it.

## Protected and non-action evidence

Required zero-diff paths include accepted C1 production modules, reviewed artifacts, all existing creators/surfaces, PWA-facing paths, launchers, config, dependency manifests, Desktop paths, and `hermes_cli/shared_completion.py`.

No merge, push, PR, deployment, restart, migration, live database/config/service/runtime action, endpoint/port change, release-pointer change, creator migration, or surface adoption occurred. Two isolated leaf subagents were used only for B2/B3 worktree implementation; both timed out and their artifacts were verified and completed by the foreground coordinator. The non-compliant Thinking advisory Issue #27 is not represented as a Pro acceptance result. Compliant Pro Issues #28 and #29 are represented as failed reviews whose B2/B3 and B3-R1 findings were independently reproduced and remediated locally. A fresh external review is required for the new exact SHA/tree.
