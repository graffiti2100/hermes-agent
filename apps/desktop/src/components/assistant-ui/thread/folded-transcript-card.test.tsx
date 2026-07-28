import { cleanup, fireEvent, render, screen, waitFor } from '@testing-library/react'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'

import { getSessionArchiveDialogue } from '@/hermes'
import type { FoldedTranscriptState } from '@/store/folded-transcript'

import { FoldedTranscriptCard } from './folded-transcript-card'

vi.mock('@/hermes', () => ({ getSessionArchiveDialogue: vi.fn() }))

const state: FoldedTranscriptState = {
  descriptor: {
    dialogue_count: 2,
    exists: true,
    last_compacted_at: 123,
    summary: '累積摘要'
  },
  storedSessionId: 'stable-session'
}

describe('FoldedTranscriptCard', () => {
  beforeEach(() => vi.mocked(getSessionArchiveDialogue).mockReset())
  afterEach(() => cleanup())

  it('renders one summary card and lazily loads dialogue-only rows', async () => {
    vi.mocked(getSessionArchiveDialogue).mockResolvedValue({
      data: [
        { id: 1, role: 'user', content: '較早問題', message_kind: 'user' },
        { id: 2, role: 'assistant', content: '較早回答', message_kind: 'assistant_final' }
      ],
      next_cursor: null,
      session_id: 'stable-session'
    })

    render(<FoldedTranscriptCard state={state} />)
    expect(screen.getByText('較早對話已壓縮')).toBeTruthy()
    expect(screen.getByText('累積摘要')).toBeTruthy()
    expect(screen.queryByText('較早問題')).toBeNull()

    fireEvent.click(screen.getByRole('button', { name: '查看較早對話' }))
    await waitFor(() => expect(screen.getByText('較早問題')).toBeTruthy())
    expect(screen.getByText('較早回答')).toBeTruthy()
    expect(getSessionArchiveDialogue).toHaveBeenCalledWith('stable-session', {
      cursor: null,
      limit: 50,
      profile: undefined
    })

    fireEvent.click(screen.getByRole('button', { name: '收合' }))
    expect(screen.queryByText('較早問題')).toBeNull()
  })

  it('keeps the card usable when archive loading fails', async () => {
    vi.mocked(getSessionArchiveDialogue).mockResolvedValue(undefined as never)
    render(<FoldedTranscriptCard state={state} />)
    fireEvent.click(screen.getByRole('button', { name: '查看較早對話' }))
    await waitFor(() => expect(screen.getByRole('alert').textContent).toContain('近期對話仍可正常使用'))
  })
})
