import type { StatusbarMenuItem } from '@/app/shell/statusbar-controls'
import type {
  CompressionProjection,
  CompressionProjectionState
} from '@/store/compaction'

const LOG_TAIL = 5

interface RpcEventLike {
  payload?: unknown
  type?: string
}

function asRecord(payload: unknown): Record<string, unknown> {
  return payload && typeof payload === 'object' ? (payload as Record<string, unknown>) : {}
}

const compressionStates = new Set<CompressionProjectionState>([
  'requested',
  'running',
  'cancelling',
  'succeeded',
  'failed',
  'cancelled',
  'interrupted'
])

export interface CoreExecutionProjection {
  executionId: string
  executionPhase: string
  executionRevision: number
  latestImportantEventSequence: number
  terminalState: string | null
}

export function parseCoreExecutionProjection(payload: unknown): CoreExecutionProjection | null {
  const value = asRecord(payload)
  const terminalState = value.terminal_state

  if (
    typeof value.execution_id !== 'string' ||
    typeof value.execution_phase !== 'string' ||
    !Number.isSafeInteger(value.execution_revision) ||
    !Number.isSafeInteger(value.latest_important_event_sequence) ||
    !(terminalState === null || typeof terminalState === 'string')
  ) {
    return null
  }

  if (value.execution_phase === 'terminal' && terminalState === null) {
    return null
  }

  if (value.execution_phase !== 'terminal' && terminalState !== null) {
    return null
  }

  return {
    executionId: value.execution_id,
    executionPhase: value.execution_phase,
    executionRevision: value.execution_revision as number,
    latestImportantEventSequence: value.latest_important_event_sequence as number,
    terminalState
  }
}

export function parseCoreCompressionProjection(
  payload: unknown,
  context: Pick<CompressionProjection, 'source' | 'transportGeneration' | 'uiRuntimeSessionId'>
): CompressionProjection | null {
  const value = asRecord(payload)

  if (
    typeof value.compression_operation_id !== 'string' ||
    typeof value.lineage_root_id !== 'string' ||
    typeof value.subject_tip_session_id !== 'string' ||
    !Number.isSafeInteger(value.compression_generation) ||
    !Number.isSafeInteger(value.compression_event_sequence) ||
    !Number.isSafeInteger(value.execution_state_revision) ||
    !Number.isSafeInteger(value.terminal_revision) ||
    typeof value.state !== 'string' ||
    !compressionStates.has(value.state as CompressionProjectionState) ||
    !(value.result_tip_session_id === null || typeof value.result_tip_session_id === 'string')
  ) {
    return null
  }

  if (
    (value.compression_generation as number) < 1 ||
    (value.compression_event_sequence as number) < 0 ||
    (value.execution_state_revision as number) < 0 ||
    (value.terminal_revision as number) < 0 ||
    context.transportGeneration < 1
  ) {
    return null
  }

  const optionalTip = (key: 'predecessor_tip_session_id' | 'successor_tip_session_id') => {
    const tip = value[key]

    return tip === undefined || tip === null || typeof tip === 'string' ? tip : false
  }

  const predecessor = optionalTip('predecessor_tip_session_id')
  const successor = optionalTip('successor_tip_session_id')

  if (predecessor === false || successor === false) {
    return null
  }

  return {
    compressionEventSequence: value.compression_event_sequence as number,
    compressionGeneration: value.compression_generation as number,
    compressionOperationId: value.compression_operation_id,
    executionStateRevision: value.execution_state_revision as number,
    lineageRootId: value.lineage_root_id,
    predecessorTipSessionId: predecessor,
    resultTipSessionId: value.result_tip_session_id as string | null,
    source: context.source,
    state: value.state as CompressionProjectionState,
    subjectTipSessionId: value.subject_tip_session_id,
    successorTipSessionId: successor,
    terminalRevision: value.terminal_revision as number,
    transportGeneration: context.transportGeneration,
    uiRuntimeSessionId: context.uiRuntimeSessionId
  }
}

/**
 * Whether an unscoped event (no `session_id`) must be dropped rather than
 * attributed to the focused chat.
 *
 * Only `subagent.*` qualifies: it describes background/async work that must
 * never attach to whichever chat happens to be focused. Every other scoped
 * event — message/reasoning/thinking/tool/status/prompt — is, when unscoped,
 * the active turn's own output. The gateway always stamps a *background*
 * session's events with that session's id, so a missing id can only mean "the
 * focused turn". #42178 dropped those too, which silently swallowed the live
 * answer; it then reappeared only after a transcript refetch (manual refresh).
 */
export function gatewayEventRequiresSessionId(eventType: string | undefined): boolean {
  return eventType?.startsWith('subagent.') ?? false
}

export function gatewayEventCompletedFileDiff(event: RpcEventLike): boolean {
  if (event.type !== 'tool.complete') {
    return false
  }

  const diff = asRecord(event.payload).inline_diff

  return typeof diff === 'string' && diff.trim().length > 0
}

export function buildGatewayLogItems(lines: readonly string[]): readonly StatusbarMenuItem[] {
  if (lines.length === 0) {
    return [
      {
        className: 'text-muted-foreground',
        disabled: true,
        id: 'gateway-log-empty',
        label: 'No recent gateway log lines'
      }
    ]
  }

  return lines.slice(-LOG_TAIL).map((line, index) => ({
    className: 'font-mono text-[0.68rem] text-muted-foreground',
    disabled: true,
    id: `gateway-log:${index}`,
    label: line.trim().slice(0, 120) || '(blank log line)'
  }))
}
