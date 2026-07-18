# Hermes context-compression upstream integration findings

## Scope and frozen baselines

- Local integration base: `4cd3b6f5d65243db3f45d2b8597ac5cec008cf19`.
- Reviewed upstream target: `c48d53413aa2c09f6d5703082361c2754f1d5350`, tagged locally as `context-compression-upstream-review-c48d53413`.
- Full history restored. Merge base: `605727e3b471f22a11ba3698f75d4171f5534674`; divergence at freeze: 13 local-only / 1564 upstream-only commits.
- Integration is isolated at `D:/Google antigravity/.hermes/worktrees/context-compression-integration` on branch `context-compression-integration`.
- No service-runtime copy, packaged Desktop replacement, restart, deployment, push, or PR is allowed in this stage.

## Behavior matrix before editing

| Behavior / invariant | Local implementation | Reviewed upstream implementation / provenance | Decision | Stage-2 / safety interaction |
|---|---|---|---|---|
| Provider-real anti-thrash | Rough savings and `_ineffective_compression_count`; no post-boundary provider-real verdict | Final evolution across `76381e2a8e`, `32f30d2a4f`, `d172445629`, `7f9485707d`, `2c6e5877a6`, `83000c7295`, `5ce827cac9` | Adapt final behavior, not intermediate commits | Preserve exact `request_id` usage pairing; shadow projection must never drive production breaker |
| Shared automatic gate / durable fallback streak | Automatic checks concentrated in `should_compress`; no durable fallback streak | `_automatic_compression_blocked()` and persisted/rotated fallback streak in `af7dceaf77` | Adapt | Manual `force=True` remains distinct; add observable reasons without enforcing shadow result |
| Runtime tuple and cooldown isolation | Partial runtime identity; no `auth_mode`; runtime switch resets pressure tracker but not all cooldown state | `fdc6c32d7d`, `c201b72f34`, `73057ed161`, `bcce700783`, `ef9e0c98f5` | Adapt compatible subset | Route fingerprint must use restored live runtime, include non-secret auth/route identity, and fail closed on incompatible tuple |
| Lock acquisition and rotation safety | Old-session lock and lease refresh exist; broad `AttributeError`/`TypeError` can fail open | Final structural-missing-vs-broken distinction in `2627933f33`; rotation transfer in `af7dceaf77` | Reuse semantics, adapt call sites | Contention/abort/no-op do not reset calibration; durable rewrite/rotation does |
| Summary tool-use continuity | Existing continuity and temporal metadata, but no explicit tool-use-active clause | `c7205040c3` plus historical-prefix stripping | Reuse semantics | Summary boundary only; no mid-session system/tool schema churn |
| Per-session Desktop compacting store | Already present and covered by four local tests | `715b691723`, `1eb13744b4` | Already present | Keep unchanged |
| Resume-output stale-state clearing | Clears on `message.start`, `message.complete`, and error only | Narrow resume-event logic and regression from `2d0f2185cf` | Adapt only compaction hunks | Keep `compactedTurnRef` until completion; do not import timer changes |
| Stored-session-ID rotation | Missing: active URL/selection can retain old stored ID after compression rotation | Three-file behavior from `39a93dc633` | Adapt and add missing direct tests | Must follow same runtime session without thread reload; no lifecycle-v2 ID yet |
| Stage-2 request-pressure observability | Content-free snapshots, exact usage pairing, six shadow replays; undeployed and non-enforcing | Upstream paths add middleware/preflight/app-server/runtime boundaries not covered locally | Reconcile and strengthen | Snapshot must be at terminal dispatch; attempt IDs must not reuse retry counters; unsupported Codex paths fail closed; privacy and shadow-only tests required |
| Ambient background completion wake | Local `2847bbcdb` makes Desktop/TUI process notifications status-only | Current upstream behavior differs | Explicitly exclude upstream wake behavior | Preserve local no-ambient-wake invariant |

## Explicit exclusions

- Whole upstream merge/rebase or whole-file replacement of compression god-files.
- Unrelated Desktop redesign, timer/stop-clock changes, cold-session transcript reset, and assistant-ui repository reset.
- Background process completion wake behavior.
- Projected-real enforcement, 30-minute anti-repeat, full-request target enforcement, and pruning expansion.
- Lifecycle-v2 `compaction_id`/terminal protocol implementation before the post-integration discussion gate.

## Newly identified Stage-2 reconciliation gaps

1. The current snapshot is before the true terminal provider dispatch; execution middleware and a second Codex preflight can still alter the wire request.
2. Codex app-server usage and native/manual app-server compaction bypass exact request pairing and calibration reset.
3. Attempt IDs derive from retry counters that upstream fallback paths may reset, allowing physical-dispatch ID reuse.
4. Route compatibility lacks `auth_mode`, endpoint path, serializer/request-schema identity, and lineage ownership.
5. Zero/partial usage currently consumes pending state too early; sequence gaps and unsupported routes need fail-closed behavior.
6. Stable unsalted digests permit cross-session correlation of low-entropy structures; arbitrary-object `repr()` should not become a sensitive side channel.
7. Shadow-only status needs explicit integration tests across every production gate and fail-open telemetry behavior.

## Integration status

This report will be updated after each integrated group with exact commits, tests, changed behavior, residual lifecycle gaps, and the revised Stage-3 recommendation.
