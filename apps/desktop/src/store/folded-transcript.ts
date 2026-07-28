import { atom } from 'nanostores'

import type { FoldedTranscriptDescriptor } from '@/types/hermes'

export interface FoldedTranscriptState {
  descriptor: FoldedTranscriptDescriptor
  profile?: null | string
  storedSessionId: string
}

export const $foldedTranscriptByRuntimeId = atom<Record<string, FoldedTranscriptState>>({})

export function setFoldedTranscript(
  runtimeSessionId: string,
  state: FoldedTranscriptState | null
): void {
  const next = { ...$foldedTranscriptByRuntimeId.get() }

  if (state?.descriptor.exists) {
    next[runtimeSessionId] = state
  } else {
    delete next[runtimeSessionId]
  }

  $foldedTranscriptByRuntimeId.set(next)
}
