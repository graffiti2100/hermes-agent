# Core Completion Empty Notification Handoff - 2026-08-26

## Incident Summary

Session `20260826_011922_80fbed` received two unexpected system-inbox turns at
approximately 14:39 Asia/Taipei. Both were rendered as empty async-delegation
batches:

- `ASYNC DELEGATION BATCH COMPLETE`
- `0 subagent(s)`
- `Total duration: Nones`

These were not real zero-member delegation batches. They were delayed terminal
notifications for durable Core executions whose actual outcomes remained stored
in `state.db`.

## Verified Timeline

1. Two API-managed root executions were created earlier in the day:
   - `root-api-200d5862db69579c592ae913` at approximately 07:50.
   - `root-api-7c3f8108a8e57bda6b2e25c1` at approximately 07:51.
2. Startup reconciliation enqueued their terminal completions at approximately
   14:20.
3. The session inbox drained them after the target session became idle:
   - First inbox turn started at 14:39:23.
   - Second inbox turn started at 14:39:42.
4. Each malformed notification triggered an additional model turn. The model
   correctly observed that no usable new work appeared in the rendered prompt,
   but it could not see the durable Core outcome that the formatter had dropped.

## Durable Outcomes

The underlying records were not lost:

| Execution ID | Terminal state | Stored outcome |
| --- | --- | --- |
| `root-api-200d5862db69579c592ae913` | `completed` | A non-empty implementation/handoff summary is present in `outcome_reference_json`. |
| `root-api-7c3f8108a8e57bda6b2e25c1` | `failed` | Summary is `API managed root failed`. |

The defect is therefore in completion presentation and delivery semantics, not
in durable persistence.

## Root Cause

`agent/core_runtime/completion.py::CoreCompletionBridge.build_envelope()` emits
the new Core terminal payload shape:

```json
{
  "kind": "core_execution_terminal",
  "execution_id": "root-api-...",
  "outcome": {
    "terminal_state": "completed",
    "summary": "...",
    "verification": [],
    "blockers": [],
    "limitations": [],
    "decisions": [],
    "artifact_handles": []
  }
}
```

`hermes_cli/session_inbox.py::format_inbox_completion()` does not recognize this
producer-specific shape. It adapts every inbox completion into the legacy
async-delegation formatter and always supplies a `results` list:

```python
legacy_event = {
    "type": "async_delegation",
    "is_batch": isinstance(results, list),
    "results": results if isinstance(results, list) else [],
    # ...
}
```

For a Core terminal payload, no legacy `result` or `results` field exists, so
the adapter supplies `results=[]` and ignores `outcome.summary`.

`tools/process_registry.py::_format_async_delegation()` then classifies an
event as a batch when either `is_batch` is true or `results` is any list:

```python
if evt.get("is_batch") or isinstance(batch_results, list):
```

Because an empty list is still a list, every Core completion routed through
this adapter is rendered as a zero-subagent batch. Its real success/failure
state and summary are hidden.

## Severity and Impact

Recommended priority: **P1**.

This is more than a cosmetic notification defect:

- Successful Core execution summaries are suppressed.
- Failed Core executions may appear harmless, causing users to miss failures.
- The synthetic inbox prompt falsely claims a subagent fan-out occurred.
- Every malformed completion can trigger an unnecessary model turn and consume
  tokens.
- Startup reconciliation can replay several affected completions together,
  amplifying confusion and cost.
- Durable outcome data remains recoverable, so the issue does not currently
  meet the threshold for P0 data loss.

## Recommended Fix

1. Make `format_inbox_completion()` branch on durable producer/payload kind.
2. Add a dedicated formatter for `kind == "core_execution_terminal"` that
   surfaces:
   - execution ID and execution class;
   - terminal state;
   - `outcome.summary`;
   - non-empty verification, blockers, limitations, decisions, and artifact
     handles.
3. Send only genuine legacy delegation payloads to
   `_format_async_delegation()`.
4. Do not add a default empty `results` list to non-delegation completions.
5. Preserve the existing durable envelope schema and legacy delegation
   compatibility.
6. Keep restart-safe claim, acknowledgement, and logical deduplication behavior
   unchanged.

The preferred design is producer-aware formatting at the session-inbox edge.
Do not special-case Core data inside the legacy process-registry formatter,
because that would continue coupling unrelated completion contracts.

## Required Regression Tests

Add behavior-contract tests covering:

1. Completed managed-root Core execution:
   - includes the terminal state and stored summary;
   - does not contain `0 subagent(s)` or delegation-batch language.
2. Failed managed-root Core execution:
   - clearly displays failure and its summary.
3. Managed-child Core completion:
   - reaches the correct root session and preserves its outcome.
4. Legacy single async delegation:
   - retains its current formatting.
5. Legacy multi-result async delegation batch:
   - retains consolidated task formatting.
6. A genuine empty legacy batch edge case:
   - is handled deliberately rather than inferred from a default value.
7. Startup reconciliation and replay:
   - enqueue and delivery remain idempotent;
   - the same completion is not shown twice.
8. Formatter failure:
   - must not silently discard or incorrectly acknowledge the durable outcome.

Prefer real `SharedCompletionManager` and temporary `HERMES_HOME`/database
coverage for the inbox path rather than only mocked formatter calls.

## Safe Scope for the Next Agent

The next agent may:

- Reproduce the formatter mismatch with a minimal durable Core completion.
- Implement the producer-aware session-inbox formatter.
- Add focused unit tests plus a real temporary-database integration test.
- Run the relevant session-inbox, shared-completion, Core runtime, and TUI
  gateway regression suites.

The next agent must not, without fresh human approval:

- Modify the live `state.db` or completion ledger.
- Restart the live gateway or desktop backend.
- Change live configuration.
- Push, deploy, or alter cloud services.

## Relevant Files

- `agent/core_runtime/completion.py`
- `hermes_cli/session_inbox.py`
- `hermes_cli/shared_completion.py`
- `tools/process_registry.py`
- `tui_gateway/server.py`
- Session-inbox and Core-completion tests under `tests/`
