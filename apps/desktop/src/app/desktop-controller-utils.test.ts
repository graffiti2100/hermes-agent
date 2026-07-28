import { describe, expect, it } from 'vitest'

import type { SessionInfo, SessionMessage } from '@/hermes'
import type { FoldedTranscriptDescriptor } from '@/types/hermes'

import { messagingTranscriptSignature, sameCronSignature } from './desktop-controller-utils'

const session = (id: string, title: string | null): SessionInfo => ({ id, title }) as SessionInfo

describe('sameCronSignature', () => {
  it('is false when the lengths differ', () => {
    expect(sameCronSignature([session('a', 't')], [])).toBe(false)
  })

  it('is true when ids and titles match in order', () => {
    const a = [session('a', 'one'), session('b', 'two')]
    const b = [session('a', 'one'), session('b', 'two')]
    expect(sameCronSignature(a, b)).toBe(true)
  })

  it('is false when a title changed', () => {
    const a = [session('a', 'one')]
    const b = [session('a', 'renamed')]
    expect(sameCronSignature(a, b)).toBe(false)
  })

  it('is false when order differs', () => {
    const a = [session('a', 't'), session('b', 't')]
    const b = [session('b', 't'), session('a', 't')]
    expect(sameCronSignature(a, b)).toBe(false)
  })
})

describe('messagingTranscriptSignature', () => {
  const dialogue: SessionMessage[] = [
    { content: 'recent question', role: 'user', timestamp: 20 },
    { content: 'recent answer', role: 'assistant', timestamp: 21 }
  ]
  const folded: FoldedTranscriptDescriptor = {
    dialogue_count: 2,
    exists: true,
    last_compacted_at: 10,
    summary: 'first cumulative summary'
  }

  it('changes when only the folded descriptor advances', () => {
    const previous = messagingTranscriptSignature(dialogue, folded)
    const advanced = messagingTranscriptSignature(dialogue, {
      ...folded,
      dialogue_count: 4,
      last_compacted_at: 30,
      summary: 'second cumulative summary'
    })

    expect(advanced).not.toBe(previous)
  })

  it('is stable when recent dialogue and folded metadata are unchanged', () => {
    expect(messagingTranscriptSignature(dialogue, folded)).toBe(
      messagingTranscriptSignature([...dialogue], { ...folded })
    )
  })
})
