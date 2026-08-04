import { afterEach, beforeEach, describe, expect, it } from 'vitest'

import {
  $compactingSessions,
  $compactionActive,
  $compressionProjections,
  applyCompressionProjection,
  bindCompressionLineage,
  markCompressionDisconnected,
  setSessionCompacting
} from './compaction'
import { $activeSessionId } from './session'

describe('compaction store', () => {
  beforeEach(() => {
    $compactingSessions.set({})
    $compressionProjections.set({})
    $activeSessionId.set(null)
  })

  afterEach(() => {
    $compactingSessions.set({})
    $compressionProjections.set({})
    $activeSessionId.set(null)
  })

  const bind = (
    lineageRootId = 'lineage-a',
    transportGeneration = 1,
    subjectTipSessionId = 'tip-a'
  ) =>
    bindCompressionLineage({
      lineageRootId,
      subjectTipSessionId,
      transportGeneration,
      uiRuntimeSessionId: 'runtime-a'
    })

  const projection = (
    state: 'requested' | 'running' | 'cancelling' | 'succeeded' | 'failed' | 'cancelled' | 'interrupted',
    overrides: Record<string, unknown> = {}
  ) => ({
    compressionEventSequence: 1,
    compressionGeneration: 1,
    compressionOperationId: 'exec-compress-1',
    executionStateRevision: 1,
    lineageRootId: 'lineage-a',
    resultTipSessionId: null,
    source: 'event' as const,
    state,
    subjectTipSessionId: 'tip-a',
    terminalRevision: 0,
    transportGeneration: 1,
    uiRuntimeSessionId: 'runtime-a',
    ...overrides
  })

  it('shows only current requested/running and clears on cancelling or terminal', () => {
    $activeSessionId.set('runtime-a')
    bind()

    expect(applyCompressionProjection(projection('requested'))).toBe(true)
    expect($compactionActive.get()).toBe(true)
    expect(applyCompressionProjection(projection('running', { compressionEventSequence: 2 }))).toBe(true)
    expect($compactionActive.get()).toBe(true)
    expect(applyCompressionProjection(projection('cancelling', { compressionEventSequence: 3 }))).toBe(true)
    expect($compactionActive.get()).toBe(false)
    expect(
      applyCompressionProjection(
        projection('cancelled', { compressionEventSequence: 4, terminalRevision: 4 })
      )
    ).toBe(true)
    expect($compactionActive.get()).toBe(false)
  })

  it.each(['succeeded', 'failed', 'cancelled', 'interrupted'] as const)(
    'sticky-rejects delayed running after %s',
    terminal => {
      bind()
      expect(
        applyCompressionProjection(
          projection(terminal, {
            compressionEventSequence: 5,
            resultTipSessionId: terminal === 'succeeded' ? 'tip-b' : null,
            terminalRevision: 5
          })
        )
      ).toBe(true)
      expect(
        applyCompressionProjection(
          projection('running', { compressionEventSequence: 6, executionStateRevision: 6 })
        )
      ).toBe(false)
    }
  )

  it('preserves one operation/generation across in-place and rotated success', () => {
    bind()
    expect(
      applyCompressionProjection(
        projection('succeeded', {
          compressionEventSequence: 4,
          predecessorTipSessionId: 'tip-a',
          resultTipSessionId: 'tip-a',
          successorTipSessionId: 'tip-a',
          terminalRevision: 4
        })
      )
    ).toBe(true)
    expect($compressionProjections.get()['runtime-a'].resultTipSessionId).toBe('tip-a')

    bind('lineage-b', 2)
    expect(
      applyCompressionProjection(
        projection('succeeded', {
          compressionEventSequence: 2,
          compressionGeneration: 1,
          compressionOperationId: 'exec-compress-2',
          lineageRootId: 'lineage-b',
          predecessorTipSessionId: 'tip-a',
          resultTipSessionId: 'tip-b',
          successorTipSessionId: 'tip-b',
          terminalRevision: 2,
          transportGeneration: 2
        })
      )
    ).toBe(true)
    expect($compressionProjections.get()['runtime-a']).toMatchObject({
      compressionGeneration: 1,
      compressionOperationId: 'exec-compress-2',
      resultTipSessionId: 'tip-b'
    })
  })

  it('rejects old lineage, transport, generation, operation, sequence and parent replay', () => {
    bind('lineage-new', 7, 'tip-new')
    expect(
      applyCompressionProjection(
        projection('running', {
          compressionGeneration: 3,
          compressionOperationId: 'exec-current',
          lineageRootId: 'lineage-new',
          subjectTipSessionId: 'tip-new',
          transportGeneration: 7
        })
      )
    ).toBe(true)

    expect(applyCompressionProjection(projection('running'))).toBe(false)
    expect(
      applyCompressionProjection(
        projection('running', { lineageRootId: 'lineage-new', transportGeneration: 6 })
      )
    ).toBe(false)
    expect(
      applyCompressionProjection(
        projection('running', {
          compressionEventSequence: 2,
          compressionGeneration: 3,
          compressionOperationId: 'exec-current',
          lineageRootId: 'lineage-new',
          subjectTipSessionId: 'tip-old',
          transportGeneration: 7
        })
      )
    ).toBe(false)
    expect(
      applyCompressionProjection(
        projection('running', {
          compressionGeneration: 2,
          lineageRootId: 'lineage-new',
          transportGeneration: 7
        })
      )
    ).toBe(false)
    expect(
      applyCompressionProjection(
        projection('running', {
          compressionEventSequence: 2,
          compressionGeneration: 3,
          compressionOperationId: 'exec-other',
          lineageRootId: 'lineage-new',
          transportGeneration: 7
        })
      )
    ).toBe(false)
  })

  it('clears on disconnect and restores only from a current durable snapshot', () => {
    $activeSessionId.set('runtime-a')
    bind('lineage-a', 3)
    expect(
      applyCompressionProjection(projection('running', { transportGeneration: 3 }))
    ).toBe(true)
    expect($compactionActive.get()).toBe(true)

    markCompressionDisconnected('runtime-a', 3)
    expect($compactionActive.get()).toBe(false)
    expect(
      applyCompressionProjection(
        projection('running', { source: 'event', transportGeneration: 3 })
      )
    ).toBe(false)
    expect(
      applyCompressionProjection(
        projection('running', {
          compressionEventSequence: 2,
          source: 'snapshot',
          transportGeneration: 3
        })
      )
    ).toBe(true)
    expect($compactionActive.get()).toBe(true)
  })

  it('accepts a genuinely newer monotonic generation on the active lineage', () => {
    bind()
    expect(applyCompressionProjection(projection('failed', { terminalRevision: 1 }))).toBe(true)
    expect(
      applyCompressionProjection(
        projection('requested', {
          compressionGeneration: 2,
          compressionOperationId: 'exec-compress-2'
        })
      )
    ).toBe(true)
    expect($compressionProjections.get()['runtime-a'].compressionGeneration).toBe(2)
  })

  it('tracks compaction per session independently', () => {
    setSessionCompacting('session-a', true)
    setSessionCompacting('session-b', true)

    expect($compactingSessions.get()).toEqual({ 'session-a': true, 'session-b': true })
  })

  it('exposes only the active session via the focus-scoped view', () => {
    setSessionCompacting('session-a', true)

    expect($compactionActive.get()).toBe(false)

    $activeSessionId.set('session-a')
    expect($compactionActive.get()).toBe(true)

    $activeSessionId.set('session-b')
    expect($compactionActive.get()).toBe(false)
  })

  it('clears a session without disturbing the others', () => {
    setSessionCompacting('session-a', true)
    setSessionCompacting('session-b', true)

    setSessionCompacting('session-a', false)

    expect($compactingSessions.get()).toEqual({ 'session-b': true })
  })

  it('is a no-op when clearing an unknown session', () => {
    setSessionCompacting('session-a', true)
    const before = $compactingSessions.get()

    setSessionCompacting('session-missing', false)

    expect($compactingSessions.get()).toBe(before)
  })
})
