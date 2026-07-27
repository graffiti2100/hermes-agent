# ADR: Process-Scoped Agent Executions and Simplified Completion Delivery

- **Status:** Accepted
- **Date:** 2026-07-27
- **Scope:** Hermes Desktop and Hermes Mobile PWA on the local Windows runtime

## Context

Hermes background delegation currently combines mutable physical session IDs,
ambient session context, multiple live runtime trees, durable completion events,
claim leases, replay, and separate Desktop/Gateway consumers. A production
canary proved that child construction can overwrite ambient session identity,
causing a completed child result to be addressed to the child session instead
of its parent.

The user does not use Telegram, Discord, Slack, or other messaging-platform
adapters. The supported clients for this design are Desktop and Mobile PWA.

## Decision

1. Background agent executions are **process-scoped**.
2. If the authoritative Agent Runtime exits, in-flight and not-yet-delivered
   background work is lost. Hermes will not replay or resume it.
3. Normal user and assistant transcript messages remain persistent.
4. The long-term execution model uses stable logical thread IDs and an explicit
   parent/child execution graph, following the Codex AgentControl pattern.
5. Parent identity is captured explicitly at spawn time. Process-global
   environment variables and ambient active-client state are never
   authoritative routing identities.
6. Child completions are queued on the parent thread and handled only at a safe
   turn boundary. Real queued user input has priority.
7. Desktop and Mobile PWA use one authoritative Agent Runtime built from one
   immutable release artifact.
8. Deployments switch a complete release pointer atomically. Live file-by-file
   overlays and independently mutable Desktop/service-runtime trees are
   transitional and will be retired.
9. Existing Thread B completion-ledger code is transitional. It will not be
   expanded and will be removed from the active path only after the replacement
   passes controlled canaries.
10. Existing completion tables remain in SQLite during transition; no
    destructive schema rollback is part of this change.

## Required invariants

- Context compaction never changes the logical thread ID.
- `/new` creates a new logical thread.
- `/branch` creates a new thread with explicit parent and fork-turn metadata.
- Every child has immutable execution, parent-thread, child-thread, and
  spawn-call IDs.
- Completion never routes through `os.environ["HERMES_SESSION_ID"]`, the
  current UI session, or whichever client happens to be active.
- Parent close cancels owned children and discards pending child results.
- Runtime restart produces no ghost execution and no completion replay.
- A child result becomes durable only when its assistant message is committed
  to the ordinary transcript.
- Desktop and PWA report the same immutable release ID.

## Consequences

### Positive

- Fewer state machines, recovery transitions, and cross-consumer races.
- Parent/child ownership becomes explicit and testable.
- Crash handling becomes simple and predictable.
- Atomic releases eliminate half-new/half-old runtime states and make rollback
  a single pointer switch.

### Accepted costs

- Runtime crash can lose useful background work.
- Users may need to rerun a child task after restart.
- The transition temporarily carries both Thread B and the replacement path.

## Non-goals

- Durable child execution or completion replay.
- Cross-platform notification fan-out.
- Generalizing this work to cron, terminal processes, watchers, or daemons.
- Destructive cleanup of historical completion rows or schema.
- Refactoring logical thread identity or AgentControl in the Phase 0-2 delivery;
  those begin only in Phase 3 and later.
