import { atom, computed } from 'nanostores'

import { $activeSessionId } from './session'

// Per-session flag while auto-compaction runs mid-turn. Without it the
// transcript looks like it reset; per-session so a background chat can't
// clobber the foreground view.
const keyFor = (sessionId: string | null | undefined): string => sessionId ?? ''

export const $compactingSessions = atom<Record<string, true>>({})

export type CompressionProjectionState =
  | 'requested'
  | 'running'
  | 'cancelling'
  | 'succeeded'
  | 'failed'
  | 'cancelled'
  | 'interrupted'

export interface CompressionProjection {
  compressionEventSequence: number
  compressionGeneration: number
  compressionOperationId: string
  executionStateRevision: number
  lineageRootId: string
  predecessorTipSessionId?: string | null
  resultTipSessionId: string | null
  source: 'event' | 'snapshot'
  state: CompressionProjectionState
  subjectTipSessionId: string
  successorTipSessionId?: string | null
  terminalRevision: number
  transportGeneration: number
  uiRuntimeSessionId: string
}

interface CompressionBinding {
  disconnected: boolean
  lineageRootId: string
  subjectTipSessionId: string
  transportGeneration: number
}

const compressionBindings: Record<string, CompressionBinding> = {}

export const $compressionProjections = atom<Record<string, CompressionProjection>>({})

export const $compactionActive = computed(
  [$compactingSessions, $activeSessionId],
  (sessions, activeId) => keyFor(activeId) in sessions
)

export function setSessionCompacting(sessionId: string | null | undefined, active: boolean): void {
  const key = keyFor(sessionId)
  const sessions = $compactingSessions.get()

  if (active) {
    if (key in sessions) {
      return
    }

    $compactingSessions.set({ ...sessions, [key]: true })

    return
  }

  if (!(key in sessions)) {
    return
  }

  const next = { ...sessions }
  delete next[key]
  $compactingSessions.set(next)
}

export function bindCompressionLineage(binding: {
  lineageRootId: string
  subjectTipSessionId: string
  transportGeneration: number
  uiRuntimeSessionId: string
}): void {
  compressionBindings[binding.uiRuntimeSessionId] = {
    disconnected: false,
    lineageRootId: binding.lineageRootId,
    subjectTipSessionId: binding.subjectTipSessionId,
    transportGeneration: binding.transportGeneration
  }
  setSessionCompacting(binding.uiRuntimeSessionId, false)
}

export function markCompressionDisconnected(
  uiRuntimeSessionId: string,
  transportGeneration: number
): void {
  const binding = compressionBindings[uiRuntimeSessionId]

  if (!binding || binding.transportGeneration !== transportGeneration) {
    return
  }

  binding.disconnected = true
  setSessionCompacting(uiRuntimeSessionId, false)
}

const terminalStates = new Set<CompressionProjectionState>([
  'succeeded',
  'failed',
  'cancelled',
  'interrupted'
])

export function applyCompressionProjection(next: CompressionProjection): boolean {
  const binding = compressionBindings[next.uiRuntimeSessionId]

  if (
    !binding ||
    binding.lineageRootId !== next.lineageRootId ||
    binding.subjectTipSessionId !== next.subjectTipSessionId ||
    binding.transportGeneration !== next.transportGeneration ||
    (binding.disconnected && next.source !== 'snapshot')
  ) {
    return false
  }

  const current = $compressionProjections.get()[next.uiRuntimeSessionId]

  if (current && current.lineageRootId === next.lineageRootId) {
    if (next.compressionGeneration < current.compressionGeneration) {
      return false
    }

    if (next.compressionGeneration === current.compressionGeneration) {
      if (next.compressionOperationId !== current.compressionOperationId) {
        return false
      }

      if (
        next.compressionEventSequence <= current.compressionEventSequence ||
        next.executionStateRevision < current.executionStateRevision ||
        next.terminalRevision < current.terminalRevision ||
        terminalStates.has(current.state)
      ) {
        return false
      }
    }
  }

  if (next.state === 'succeeded') {
    if (!next.resultTipSessionId) {
      return false
    }

    if (
      (next.predecessorTipSessionId === undefined) !==
      (next.successorTipSessionId === undefined)
    ) {
      return false
    }

    if (
      next.successorTipSessionId !== undefined &&
      next.successorTipSessionId !== next.resultTipSessionId
    ) {
      return false
    }

    if (
      next.predecessorTipSessionId !== undefined &&
      next.predecessorTipSessionId !== next.subjectTipSessionId
    ) {
      return false
    }
  }

  if (next.source === 'snapshot') {
    binding.disconnected = false
  }

  $compressionProjections.set({
    ...$compressionProjections.get(),
    [next.uiRuntimeSessionId]: next
  })
  setSessionCompacting(
    next.uiRuntimeSessionId,
    next.state === 'requested' || next.state === 'running'
  )

  return true
}
