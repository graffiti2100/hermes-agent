# Phase 4 Wave 2 — Core Runtime Architecture

## Status and authorization boundary

Wave 2 adds a process-neutral Core execution foundation above the accepted C1 contracts. It does **not** migrate a creator or user-visible surface. No endpoint, port, launcher, configuration key, dependency, service, release pointer, or live database/runtime was changed.

This document describes local repository behavior only. A passing test suite, local commit, or Wave 2 acceptance is not authorization to merge, push, deploy, restart, migrate, or adopt Core in a live surface.

## Ownership model

`CoreExecutionService` is the single logical authority for admission, command ordering, attempt fencing, cancellation truth, and terminal disposition. One bounded physical FIFO applies state transitions through `CoreExecutionRepository`. Ordinary query/admission calls have fail-fast permits, while a separately calculated portion of that same FIFO is reserved for bounded internal worker, cancellation, cleanup, and shutdown producers; no priority bypass or second state authority exists.

Workers are adapters, not authorities. They receive an immutable `WorkerContext` and return typed `WorkerObservation` values through the Core observation sink. They do not receive a repository, parent transcript writer, completion manager, or execution registry. Existing creators continue to own their legacy behavior because none imports or calls `agent.core_runtime` in Wave 2.

Service ownership has an explicit `STOPPED → RUNNING → STOPPING → STOPPED` lifecycle. The lifecycle lock linearizes call acceptance and physical FIFO insertion with the single stop request: an accepted call is ahead of that request, while calls arriving after shutdown starts receive a typed rejection. Concurrent stop callers share one completion future and one stop request. One deadline covers lane/signal shutdown and control completion; timeout returns boundedly while the service remains `STOPPING`, and restart is rejected until the original control owner actually exits. The control-loop finalizer fails any pending futures, restores ordinary permits exactly once, records a bounded typed service-health disposition for unexpected callback/fallback/cleanup/control failures, and only then permits restart.

The deadline is propagated as one absolute monotonic bound through lane idle waits and thread joins; nested shutdown layers may shorten their phase budget but cannot reset it. Every transition into `STOPPING`, including an unexpected control-owner finalizer, creates or adopts one generation-scoped shared future, readiness event, and absolute deadline under the lifecycle lock. Public stop callers in that window therefore receive one bounded typed finalization outcome rather than relying on assertions.

Every control-loop exit first closes lifecycle acceptance under the same lock, then attempts durable interruption independently for each unresolved worker, makes each captured lane/signal owner nonaccepting under the shared deadline, and performs the final queue/future/permit disposition regardless of phase failures. Receipt of a stop request is not proof of successful owner retirement: the no-duplicate fast path is enabled only after the leader's readiness barrier completes without a shared retirement failure. If interruption or owner retirement cannot be proven, the service retains owner evidence and remains nonaccepting in disposal-required `STOPPING`; it does not publish `STOPPED` or permit restart. An unexpected owner exit therefore cannot accept a call after its last drain, strand a queued caller, or overlap a stale accepting owner generation after restart.

The control finalizer is the sole completion authority for the generation's shared stop future after finalization begins. A public leader records a typed retirement failure in the generation context and signals readiness without completing that future; pending `_StopRequest` FIFO disposal likewise removes the request without publishing the shared result. After queue, owner, and lifecycle invariants are published, the finalizer completes the future exactly once. This preserves completion meaning and prevents composed leader/finalizer or queued-stop races from leaking `InvalidStateError`.

A delayed public stop leader may write retirement failure only while the service is still `STOPPING` for the exact shared future captured by that leader. The lifecycle lock serializes this identity fence. Once the generation finalizer has published `STOPPED` or `start()` has installed another future, a stale leader still reports its typed failure to its own caller and signals its captured readiness event, but it cannot mutate the current generation's finalization truth.

## Lifecycle and truth model

Runtime truth keeps three independent dimensions:

- `ExecutionPhase`: admitted, queued, starting, running, waiting for user, terminal;
- `CancelPhase`: none, cancel requested, cancelling, acknowledged, cancel failed;
- `TerminalState`: completed, failed, cancelled, interrupted, rejected.

Commands are idempotent by exact `CommandKey` and request fingerprint. Reuse with conflicting bytes fails closed. Observation idempotency is owned by the durable unique event-ID/fingerprint index before reducer transition validation; bounded reconnect pages are never receipt authority. Attempt fences include attempt identity, runtime epoch, owner generation, and agent generation; stale observations cannot mutate durable truth. Terminal outcomes are immutable. A cancellation request or attempted signal is never represented as terminal `cancelled`; only an acknowledged cancellation observation can establish that terminal state.

## Lane policy

Wave 2 uses bounded in-process thread lanes because the characterized work is predominantly blocking I/O and existing subprocess-backed boundaries remain external to Core.

| Lane | Default active | Default queued | Intended class |
| --- | ---: | ---: | --- |
| `agent_io` | 4 | 8 | managed root/child and detached agent-style work |
| `maintenance` | 1 | 2 | bounded maintenance work |
| `external_io` | 2 | 4 | registered first-party/external compatibility adapters |

Limits are code defaults and test-overridable; Wave 2 adds no configuration key. Admission reserves lane capacity before durable admission, preventing an unbounded backlog. Cancel signaling uses a separately bounded lane. Ordinary callers cannot consume the control ingress reserved from the bounded active-worker/cancel-producer count plus shutdown. Internal insertion uses that bounded reserve and fails with typed service-health disposition if the producer-bound invariant is exhausted; it never performs an unbounded queue wait. Additional ordinary calls continue to fail fast. A blocked worker cannot block admission on another worker lane, and ordinary control saturation cannot reject lifecycle, terminal, cancellation, cleanup, or shutdown ingress. Bounded shutdown never claims a worker thread was killed; unresolved active work is persisted as `interrupted`.

## Durable repository and schema

The existing `SessionDB`/SQLite WAL schema is extended declaratively from schema version 17 to 18 with:

- `core_executions`: immutable admission/lineage plus lifecycle, terminal outcome, and completion marker;
- `core_execution_attempts`: attempt fence, lane/worker identity, active/terminal state, and cancellation observations;
- `core_execution_commands`: idempotent command identity, fingerprint, and result;
- `core_execution_events`: per-execution monotonically ordered durable events.

`CoreExecutionRepository` is the typed boundary over the narrow `SessionDB` transaction methods. The existing globally unique `core_execution_events.event_id` constraint supports a direct indexed event-ID/fingerprint lookup for technical replay/conflict truth; externally consumed event pages remain capped at 1,000 rows and reconnect through `since_sequence`. Tests use temporary databases only, including the v17-to-v18 declarative upgrade case. Read-only query opening does not initialize or migrate schema and classifies unavailable, locked, corrupt, and schema-missing outcomes without writing.

Service admission reserves bounded lane capacity first, then one `SessionDB` transaction durably records the immutable admission, `ADMIT` and `QUEUE` command receipts/events, and the initial active fenced attempt. Injected failures after each internal statement group roll back the whole transaction, so no `admitted` or `queued` execution can exist without its initial recoverable attempt. If lane submission fails after commit, Core removes the process-local worker record and persists a truthful terminal `interrupted` observation. If the process disappears after commit but before submission, the durable active attempt is visible to prior-epoch startup reconciliation; Core does not automatically replay unknown work.

Core tables do not contain model/tool logs or full transcript content, and Wave 2 adds no second completion table.

## Completion bridge and crash semantics

A terminal outcome and its `terminal_at` timestamp are committed in Core first. `CoreCompletionBridge` reads that durable row timestamp directly rather than scanning a bounded reconnect page, derives a deterministic event ID from execution identity, terminal revision, and terminal key, publishes an immutable `CompletionEnvelope` through the existing `SharedCompletionManager`, and only then marks the Core row as enqueued. An optional wake publication occurs last and is a latency hint only.

Managed child outcomes use the C1 `(ParentExecutionId, ChildInvocationId)` terminal key and route to the durable managed-root thread. Detached, maintenance, and standalone executions use local-only completion delivery in Wave 2.

At explicit startup, `CoreStartupReconciler`:

1. detects active attempts from an earlier runtime epoch;
2. persists a truthful `interrupted` outcome with unknown-worker-outcome limitations and a possible-rerun decision;
3. republishes terminal rows whose deterministic completion marker is absent.

Reconciliation is idempotent. In-flight work is not automatically replayed. Existing completion claim → disposition → ack state remains delivery truth across client/Core restart.

## Projection contract

`CoreProjectionReader` exposes bounded, credential-free durable projections: execution identity/class, lineage, lifecycle, protected terminal fields, artifact handles, and latest important event sequence. Query-since-sequence returns bounded important event pages for a future reconnect/SSE client without adding an endpoint.

It excludes admission payload fingerprints, credential grant identity, private worker detail, tool logs, retries, queue plumbing, worker IDs, and process-local adapter objects.

## Extension boundary

The registered executable compatibility seam is descriptive and admission-only. `TRUSTED_FIRST_PARTY` requires a reviewed first-party TCB descriptor. `OS_ISOLATED_RPC` requires current attestation that canonical DB and vault ACL access are absent and RPC is authenticated with the required OS identity properties. User/project/pip/arbitrary executables fail closed when that evidence is absent or stale.

Wave 2 does not import, wrap, launch, or migrate active ACP, MCP, terminal, browser, plugin, provider, or surface processes. Environment stripping is not treated as isolation.

## Exact Wave 2 changed-file allowlist

```text
agent/core_runtime/__init__.py
agent/core_runtime/models.py
agent/core_runtime/reducer.py
agent/core_runtime/repository.py
agent/core_runtime/workers.py
agent/core_runtime/service.py
agent/core_runtime/completion.py
agent/core_runtime/external.py
agent/core_runtime/reconcile.py
agent/core_runtime/projection.py
hermes_state.py
tests/agent/core_contracts/test_import_boundary.py
tests/agent/core_runtime/__init__.py
tests/agent/core_runtime/test_models.py
tests/agent/core_runtime/test_reducer.py
tests/agent/core_runtime/test_repository.py
tests/agent/core_runtime/test_workers.py
tests/agent/core_runtime/test_service.py
tests/agent/core_runtime/test_completion.py
tests/agent/core_runtime/test_external.py
tests/agent/core_runtime/test_reconcile.py
tests/agent/core_runtime/test_projection.py
tests/agent/core_runtime/test_integration.py
tests/agent/core_runtime/test_surface_absence.py
docs/architecture/phase4/WAVE2-CORE-RUNTIME.md
docs/architecture/phase4/WAVE2-ACCEPTANCE.md
```

## Protected zero-diff boundary

Relative to accepted C1 base `85a03413135cabdac0a77e249d331bd519ece04e`, Wave 2 requires zero diff in:

- `agent/core_contracts/**`;
- the reviewed manifest, validator, negative suite, and artifact binding;
- all existing creator/surface modules listed by the reviewed manifest;
- `run_agent.py`, `cli.py`, `gateway/**`, `tui_gateway/**`, `acp_adapter/**`, `cron/**`, `batch_runner.py`, delegation creators, and `hermes_cli/shared_completion.py`;
- PWA-facing `web/**`, launchers, configuration, dependency manifests, and Desktop package/runtime paths;
- every repository path not listed in the changed-file allowlist.

## Wave 3 prerequisites

Wave 3 requires a separately approved plan and authorization for:

1. a stable Core query/control client or endpoint contract;
2. an explicit migration order for PWA/API/Desktop/Gateway creators;
3. PWA projection cutover and deletion of `threadRuns` / API `_run_statuses` dual authority;
4. reconnect behavior over ordered Core events;
5. protection of existing startup/watchdog owners;
6. live database migration backup, rollback, deployment, and adoption authorization.

Wave 2 grants none of these permissions.
