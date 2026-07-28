import type { SessionInfo, SessionMessage } from '@/hermes'
import type { FoldedTranscriptDescriptor } from '@/types/hermes'

function hashString(hash: number, value: string): number {
  let next = hash

  for (let i = 0; i < value.length; i++) {
    next ^= value.charCodeAt(i)
    next = Math.imul(next, 16777619)
  }

  return next >>> 0
}

export function messagingTranscriptSignature(
  messages: SessionMessage[],
  folded: FoldedTranscriptDescriptor
): string {
  let hash = 2166136261

  for (const message of messages) {
    hash = hashString(hash, message.role)
    hash = hashString(hash, String(message.timestamp ?? ''))
    hash = hashString(
      hash,
      typeof message.content === 'string' ? message.content : (JSON.stringify(message.content) ?? '')
    )
  }

  hash = hashString(hash, String(folded.exists))
  hash = hashString(hash, folded.summary)
  hash = hashString(hash, String(folded.dialogue_count))
  hash = hashString(hash, String(folded.last_compacted_at))

  return `${messages.length}:${hash}`
}

// Cheap signature compare so a poll only swaps the atom (and re-renders the
// sidebar) when the visible rows actually changed.
export function sameCronSignature(a: SessionInfo[], b: SessionInfo[]): boolean {
  if (a.length !== b.length) {
    return false
  }

  return a.every((session, i) => {
    const other = b[i]

    return (
      other != null &&
      session.id === other.id &&
      session._lineage_root_id === other._lineage_root_id &&
      session.title === other.title &&
      session.source === other.source &&
      session.profile === other.profile &&
      session.preview === other.preview &&
      session.message_count === other.message_count &&
      session.last_active === other.last_active &&
      session.ended_at === other.ended_at
    )
  })
}
