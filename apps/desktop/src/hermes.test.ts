import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'

import {
  getCronJobs,
  getGlobalModelInfo,
  getGlobalModelOptions,
  getHermesConfig,
  getHermesConfigDefaults,
  getProfiles,
  getSessionArchiveDialogue,
  getSessionDisplayMessages,
  getSessionMessages,
  getStatus,
  listAllProfileSessions,
  listSessions
} from './hermes'
import { refreshActiveProfile } from './store/profile'

const emptySessionsResponse = {
  limit: 0,
  offset: 0,
  sessions: [],
  total: 0
}

describe('Hermes REST session helpers', () => {
  let api: ReturnType<typeof vi.fn>

  beforeEach(() => {
    api = vi.fn().mockResolvedValue(emptySessionsResponse)
    Object.defineProperty(window, 'hermesDesktop', {
      configurable: true,
      value: { api }
    })
  })

  afterEach(() => {
    vi.restoreAllMocks()
    Reflect.deleteProperty(window, 'hermesDesktop')
  })

  it('uses a longer timeout for the single-profile session list', async () => {
    await listSessions(50, 1)

    expect(api).toHaveBeenCalledWith(
      expect.objectContaining({
        path: '/api/sessions?limit=50&offset=0&min_messages=1&archived=exclude&order=recent',
        timeoutMs: 60_000
      })
    )
  })

  it('uses a longer timeout for the all-profile session list', async () => {
    await listAllProfileSessions(50, 1)

    expect(api).toHaveBeenCalledWith(
      expect.objectContaining({
        path: '/api/profiles/sessions?limit=50&offset=0&min_messages=1&archived=exclude&order=recent&profile=all',
        timeoutMs: 60_000
      })
    )
  })

  it('uses a longer timeout for profile listing during desktop startup', async () => {
    api.mockResolvedValue({ profiles: [] })

    await getProfiles()

    expect(api).toHaveBeenCalledWith(
      expect.objectContaining({
        path: '/api/profiles',
        timeoutMs: 60_000
      })
    )
  })

  it('uses a longer timeout for active profile refresh during desktop startup', async () => {
    api.mockResolvedValueOnce({ current: 'default' }).mockResolvedValueOnce({ profiles: [] })

    await refreshActiveProfile()

    expect(api).toHaveBeenNthCalledWith(
      1,
      expect.objectContaining({
        path: '/api/profiles/active',
        timeoutMs: 60_000
      })
    )
    expect(api).toHaveBeenNthCalledWith(
      2,
      expect.objectContaining({
        path: '/api/profiles',
        timeoutMs: 60_000
      })
    )
  })

  it('gives the whole startup data burst the long timeout, not just profiles', async () => {
    api.mockResolvedValue({})

    const bootCalls: [() => Promise<unknown>, string][] = [
      [getHermesConfig, '/api/config'],
      [getHermesConfigDefaults, '/api/config/defaults'],
      [getGlobalModelInfo, '/api/model/info'],
      [() => getGlobalModelOptions(), '/api/model/options'],
      [getCronJobs, '/api/cron/jobs']
    ]

    for (const [call, path] of bootCalls) {
      api.mockClear()
      await call()
      expect(api).toHaveBeenCalledWith(expect.objectContaining({ path, timeoutMs: 60_000 }))
    }
  })

  it('keeps the liveness poll on the short default so a dead backend fails fast', async () => {
    api.mockResolvedValue({})
    api.mockClear()

    await getStatus()

    // /api/status must NOT carry the long startup timeout — it is the runtime
    // liveness probe and has to fail quickly when the backend drops.
    const call = api.mock.calls[0]?.[0] as { path: string; timeoutMs?: number }
    expect(call.path).toBe('/api/status')
    expect(call.timeoutMs).toBeUndefined()
  })

  it('tags cross-profile message reads for Electron routing and backend lookup', async () => {
    api.mockResolvedValue({ messages: [], session_id: 'session-1' })

    await getSessionMessages('session-1', 'xiaoxuxu')

    expect(api).toHaveBeenCalledWith({
      path: '/api/sessions/session-1/messages?profile=xiaoxuxu',
      profile: 'xiaoxuxu'
    })
  })

  it('uses the typed folded display view for Desktop transcript hydration', async () => {
    const folded = {
      dialogue_count: 0,
      exists: false,
      last_compacted_at: 0,
      summary: ''
    }

    api.mockResolvedValue({ data: [], folded, session_id: 'session-1' })

    await expect(getSessionDisplayMessages('session-1', 'xiaoxuxu')).resolves.toEqual({
      data: [],
      folded,
      session_id: 'session-1'
    })

    expect(api).toHaveBeenCalledWith({
      path: '/api/sessions/session-1/messages?view=display&profile=xiaoxuxu',
      profile: 'xiaoxuxu'
    })
  })

  it('normalizes the legacy Desktop sidecar messages response', async () => {
    const messages = [{ content: 'legacy history', role: 'user' }]
    api.mockResolvedValue({ messages, session_id: 'session-1' })

    await expect(getSessionDisplayMessages('session-1')).resolves.toEqual({
      data: messages,
      folded: {
        dialogue_count: 0,
        exists: false,
        last_compacted_at: 0,
        summary: ''
      },
      session_id: 'session-1'
    })
  })

  it('normalizes a legacy API server data response without folded metadata', async () => {
    const data = [{ content: 'legacy API history', role: 'assistant' }]
    api.mockResolvedValue({ data, object: 'list', session_id: 'session-1' })

    await expect(getSessionDisplayMessages('session-1')).resolves.toEqual({
      data,
      folded: {
        dialogue_count: 0,
        exists: false,
        last_compacted_at: 0,
        summary: ''
      },
      object: 'list',
      session_id: 'session-1'
    })
  })

  it('rejects a malformed folded descriptor with a contract-specific error', async () => {
    api.mockResolvedValue({
      data: [],
      folded: { exists: true },
      session_id: 'session-1'
    })

    await expect(getSessionDisplayMessages('session-1')).rejects.toThrow(
      'Invalid session display response: malformed folded descriptor'
    )
  })

  it('requests lazy archive pages with stable cursor and bounded limit', async () => {
    api.mockResolvedValue({ data: [], next_cursor: null, session_id: 'session-1' })

    await getSessionArchiveDialogue('session-1', { cursor: 41, limit: 25, profile: 'xiaoxuxu' })

    expect(api).toHaveBeenCalledWith({
      path: '/api/sessions/session-1/messages?limit=25&view=archive_dialogue&cursor=41&profile=xiaoxuxu',
      profile: 'xiaoxuxu'
    })
  })
})
