import { describe, expect, it } from 'vitest'

import {
  gatewayEventRequiresSessionId,
  parseCoreCompressionProjection,
  parseCoreExecutionProjection
} from './gateway-events'

describe('gateway event routing', () => {
  it('drops only unscoped subagent events (genuinely background work)', () => {
    expect(gatewayEventRequiresSessionId('subagent.progress')).toBe(true)
    expect(gatewayEventRequiresSessionId('subagent.start')).toBe(true)
  })

  it('attributes unscoped foreground turn events to the active chat', () => {
    // These must NOT be dropped when unscoped — they are the focused turn's own
    // output, and dropping them loses the live response until a refetch (#42178).
    expect(gatewayEventRequiresSessionId('message.delta')).toBe(false)
    expect(gatewayEventRequiresSessionId('message.complete')).toBe(false)
    expect(gatewayEventRequiresSessionId('reasoning.delta')).toBe(false)
    expect(gatewayEventRequiresSessionId('tool.start')).toBe(false)
    expect(gatewayEventRequiresSessionId('approval.request')).toBe(false)
  })

  it('allows global events to remain unscoped', () => {
    expect(gatewayEventRequiresSessionId('gateway.ready')).toBe(false)
    expect(gatewayEventRequiresSessionId('preview.restart.progress')).toBe(false)
    expect(gatewayEventRequiresSessionId('session.info')).toBe(false)
    expect(gatewayEventRequiresSessionId(undefined)).toBe(false)
  })

  it('parses exact durable execution terminal truth without assistant payload', () => {
    expect(
      parseCoreExecutionProjection({
        execution_id: 'exec-1',
        execution_phase: 'terminal',
        execution_revision: 9,
        latest_important_event_sequence: 8,
        terminal_state: 'completed'
      })
    ).toEqual({
      executionId: 'exec-1',
      executionPhase: 'terminal',
      executionRevision: 9,
      latestImportantEventSequence: 8,
      terminalState: 'completed'
    })
  })

  it('parses compression identity dimensions without conflating runtime and tips', () => {
    expect(
      parseCoreCompressionProjection(
        {
          compression_event_sequence: 5,
          compression_generation: 3,
          compression_operation_id: 'exec-compress-3',
          execution_state_revision: 8,
          lineage_root_id: 'lineage-1',
          result_tip_session_id: 'tip-b',
          state: 'succeeded',
          subject_tip_session_id: 'tip-a',
          terminal_revision: 8
        },
        { source: 'snapshot', transportGeneration: 4, uiRuntimeSessionId: 'runtime-ui' }
      )
    ).toMatchObject({
      compressionGeneration: 3,
      compressionOperationId: 'exec-compress-3',
      lineageRootId: 'lineage-1',
      resultTipSessionId: 'tip-b',
      subjectTipSessionId: 'tip-a',
      transportGeneration: 4,
      uiRuntimeSessionId: 'runtime-ui'
    })
  })

  it('rejects malformed or incomplete Core projection payloads', () => {
    expect(parseCoreExecutionProjection({ execution_id: 'exec-1' })).toBeNull()
    expect(
      parseCoreCompressionProjection(
        { compression_operation_id: 'exec-1' },
        { source: 'event', transportGeneration: 1, uiRuntimeSessionId: 'runtime-ui' }
      )
    ).toBeNull()
  })
})
