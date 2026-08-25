# Terminal Orphan P1 — Pro Review Disposition

Date: 2026-08-26  
Review verdict: `FAIL`  
Disposition status: `ALL_B1_B9_ACCEPTED_IN_V2; BOUNDED_REREVIEW_REQUIRED`

Source review: `pro-review-result.md`  
Revised design: `p1-design-v2.md`

## Review delivery clarification

Pro could not create a GitHub Issue because its available connector exposed no safe issue-creation action. It returned the complete review in the ChatGPT conversation instead. This was not an attachment/upload failure. The complete 25,432-character response was captured from the exact conversation after generation finished.

## Mandatory blocker disposition

| ID | Disposition | v2 closure |
|---|---|---|
| B1 identity constraint | ACCEPT | Replaced `UNIQUE(session_id,tool_call_id)` with `(assistant_message_id,tool_call_id)`, stored ordinal, exact-once row validation, length-prefixed hash and protected row contract. |
| B2 structural mutation gate | ACCEPT | Added typed open-root gates plus DB triggers for resume/reopen/rewrite/rewind/clear/delete/rotation and exact protected rows. |
| B3 legacy raw append | ACCEPT | Added transaction-private settlement writer binding, raw append rejection, repo-wide writer closure, activation mixed-version prohibition and in-memory receipt stamping. |
| B4 lease authority void | ACCEPT | Lease only controls takeover eligibility; current generation may final-settle after expiry until Supervisor generation++ wins. |
| B5 automatic continuation | ACCEPT | Added durable manual-resume barrier, provider-entry/inbox/goal/timer gates and atomic continuation cancellation/fencing. |
| B6 canonicalization/effects | ACCEPT | Final bytes/fingerprint and content-addressed artifact before CAS; side effects only after winner commit; arbitrary hooks not replayed. |
| B7 shadow/rollback | ACCEPT | Removed authoritative live shadow; optional observation is separate/non-authoritative; first admission creates no-direct-old-runtime rollback boundary. |
| B8 schema/outbox/process identity | ACCEPT | Added root/attempt consistency, owner UUID authority, exact process time diagnostics, bounded revisions, terminal revision and claim-revision outbox ABA defenses. |
| B9 exact Gateway lifecycle | ACCEPT + READ-ONLY VERIFIED | Read exact `gateway/run.py` start/stop paths and TUI resume entry. Defined startup scan before adapter/auto-resume acceptance, one loop per process/DB, explicit bounded shutdown before DB close and per-profile readiness. |

## Additional read-only evidence absorbed

- `agent/replay_cleanup.py`: dangling assistant tool-call tail is removed during resume; therefore open-root gate must precede sanitization.
- `hermes_cli/continuation_leases.py`: session-wide cancellation API exists, but settlement must integrate it transactionally or add equivalent DB primitive.
- `hermes_cli/session_inbox.py`: completion claims can synthesize prompts; inbox selection/claim/provider entry need manual/open-root gates.
- `agent/turn_context.py`: turn/task IDs are process-generated provenance, not durable execution identity.
- `gateway/run.py`: startup currently schedules auto-resume before general background watchers; terminal startup reconciliation must precede `_schedule_resume_pending_sessions()` and adapter acceptance. Shutdown currently cancels background task set before DB close; terminal supervisor needs explicit stop/await.
- `tui_gateway/server.py`: resume sanitizes dangling tool tails and `_run_prompt_submit()` is a provider-entry chokepoint; both need durable gate.
- `hermes_state.py`: replace/archive/rewind/reopen/clear/delete paths are concrete structural mutation chokepoints.

## Suggestions accepted

- Gateway primary, TUI/Desktop fallback, Windows watchdog liveness only.
- Root only `open -> settled`; no durable `settling` state.
- Supervisor N+1 attempt is immediately settled in the same transaction.
- 30/10 lease timing retained with corrected semantics.
- Outbox delivery described as at-least-once, not exactly-once.
- PWA remains separate; stop for scope decision if required.

## Remaining gate

This disposition is not implementation approval. Before Codex coding:

1. put v2 design/disposition on a durable GitHub review surface when repository/permission target is confirmed;
2. obtain bounded review of v2 deltas/B1–B9 closure rather than resending large attachments;
3. require explicit user approval of the revised implementation plan;
4. use visible interactive Codex IDE only;
5. keep deployment as a later separate approval.
