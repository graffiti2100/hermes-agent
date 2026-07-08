# Hermes Runaway Stability Handoff - 2026-07-08

## Incident Summary

Hermes became unresponsive after a long SillyTavern / AllTalk task. Logs showed
multiple sessions active around the same window, background process watch
notifications being re-entered as user turns, and desktop polling
`GET /v1/runs?limit=100` against an endpoint that did not exist before this fix.

Primary observed symptoms:

- Background process output woke desktop/TUI sessions without a human prompt.
- `GET /v1/runs?limit=100` returned 405 repeatedly before the fix.
- The gateway event loop reported stalls during the incident window.
- Old compression lineage ids continued appearing in runtime logs, while the DB
  had already marked the parent session ended by compression.

## Fixes Applied

1. Desktop/TUI process notifications are now status-only.
   - File: `tui_gateway/server.py`
   - Background process completion/watch notifications still appear in the UI,
     but they no longer trigger `_run_prompt_submit()`.

2. API server now supports run listing.
   - File: `gateway/platforms/api_server.py`
   - `GET /v1/runs?limit=100` returns a JSON list instead of 405.

3. `/v1/runs` tracks compression session rotation.
   - File: `gateway/platforms/api_server.py`
   - When `agent.session_id` changes during `run_conversation()`, the run status
     records the new `session_id` and the `previous_session_id`.

4. Regression tests were added/updated.
   - File: `tests/test_tui_gateway_server.py`
   - File: `tests/gateway/test_api_server_runs.py`

The same runtime changes were also applied to the live service-runtime checkout
under `C:/Users/User/AppData/Local/hermes/service-runtime/hermes-agent`.

## Verification Completed

- `tests/test_tui_gateway_server.py -k "notification_poller or notification_event_dedup_key"` passed.
- `tests/gateway/test_api_server_runs.py -k "ListRuns or RunStatus"` passed.
- `py_compile` passed for changed source/runtime files.
- `git diff --check` passed for changed source/runtime files.
- Live gateway restarted successfully.
- Live health endpoint returned `status=ok`.
- Recent live logs showed:
  - no `ws write slow`
  - no `event loop stalled`
  - no `/v1/runs?limit=100` 405
  - no new `conversation turn: session=`
  - no runaway `API call #`

## Safe Follow-Up Scope for Hermes

Hermes may do:

- Continue read-only log observation.
- Summarize any remaining anomalies.
- Propose tests for session lifecycle and compression lineage.
- Update documentation after human approval.

Hermes must not do without fresh human approval:

- Modify core runtime files.
- Restart gateway/desktop/backend processes.
- Start AllTalk or other long-running background processes.
- Enable background process watch patterns for desktop/TUI sessions.
- Push, deploy, or change live/cloud settings.

## Recommended Next Investigation

The remaining question is whether old compression parent ids in API logs are
only stale log context or a real concurrent loop. The next investigation should
trace the logging context around `agent.session_id` rotation and compare it with
the persisted session id after `compress_context()`.
