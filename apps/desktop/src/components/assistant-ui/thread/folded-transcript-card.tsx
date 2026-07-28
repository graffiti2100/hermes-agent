import { useCallback, useEffect, useState } from 'react'

import { getSessionArchiveDialogue, type SessionMessage } from '@/hermes'
import type { FoldedTranscriptState } from '@/store/folded-transcript'

interface FoldedTranscriptCardProps {
  state: FoldedTranscriptState
}

function messageText(message: SessionMessage): string {
  return typeof message.content === 'string' ? message.content : JSON.stringify(message.content ?? '')
}

export function FoldedTranscriptCard({ state }: FoldedTranscriptCardProps) {
  const [expanded, setExpanded] = useState(false)
  const [messages, setMessages] = useState<SessionMessage[]>([])
  const [cursor, setCursor] = useState<null | number>(null)
  const [hasMore, setHasMore] = useState(state.descriptor.dialogue_count > 0)
  const [loading, setLoading] = useState(false)
  const [error, setError] = useState('')

  useEffect(() => {
    setExpanded(false)
    setMessages([])
    setCursor(null)
    setHasMore(state.descriptor.dialogue_count > 0)
    setError('')
  }, [state.descriptor.last_compacted_at, state.storedSessionId])

  const loadPage = useCallback(async () => {
    if (loading || !hasMore) return
    setLoading(true)
    setError('')
    try {
      const page = await getSessionArchiveDialogue(state.storedSessionId, {
        cursor,
        limit: 50,
        profile: state.profile
      })
      if (!page || !Array.isArray(page.data)) throw new Error('Invalid archive response')
      setMessages(current => {
        const seen = new Set(current.map(message => message.source_message_id ?? message.id))
        return [...current, ...page.data.filter(message => !seen.has(message.source_message_id ?? message.id))]
      })
      setCursor(page.next_cursor)
      setHasMore(page.next_cursor != null)
    } catch {
      setError('較早對話暫時無法載入，近期對話仍可正常使用。')
    } finally {
      setLoading(false)
    }
  }, [cursor, hasMore, loading, state.profile, state.storedSessionId])

  const toggle = useCallback(async () => {
    const next = !expanded
    setExpanded(next)
    if (next && messages.length === 0 && hasMore) await loadPage()
  }, [expanded, hasMore, loadPage, messages.length])

  return (
    <section className="mb-(--conversation-turn-gap) rounded-xl border border-border/70 bg-(--composer-fill) p-4" data-slot="folded-transcript-card">
      <div className="flex items-center justify-between gap-3">
        <strong className="text-sm">較早對話已壓縮</strong>
        <button className="rounded-md border border-border px-2.5 py-1 text-xs hover:text-foreground" onClick={toggle} type="button">
          {expanded ? '收合' : '查看較早對話'}
        </button>
      </div>
      {state.descriptor.summary && <p className="mt-2 whitespace-pre-wrap text-sm text-muted-foreground">{state.descriptor.summary}</p>}
      <p className="mt-2 text-xs text-muted-foreground">已折疊：{state.descriptor.dialogue_count} 則對答</p>
      {expanded && (
        <div className="mt-4 flex flex-col gap-3" data-slot="folded-transcript-dialogue">
          {messages.map(message => (
            <article
              className={message.message_kind === 'user' ? 'ml-auto max-w-[85%] rounded-xl bg-muted px-3 py-2 text-sm' : 'max-w-[92%] whitespace-pre-wrap text-sm'}
              data-role={message.message_kind === 'user' ? 'user' : 'assistant'}
              key={message.id ?? `${message.role}:${message.timestamp}`}
            >
              {messageText(message)}
            </article>
          ))}
          {error && <p className="text-xs text-destructive" role="alert">{error}</p>}
          {hasMore && (
            <button className="mx-auto rounded-full border border-border px-3 py-1 text-xs" disabled={loading} onClick={() => void loadPage()} type="button">
              {loading ? '載入中…' : '載入更多'}
            </button>
          )}
        </div>
      )}
    </section>
  )
}
