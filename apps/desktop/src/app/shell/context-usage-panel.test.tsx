import { cleanup, render, screen, waitFor } from '@testing-library/react'
import { afterEach, describe, expect, it, vi } from 'vitest'

import type { ContextBreakdown } from '@/types/hermes'

import { ContextUsagePanel } from './context-usage-panel'

vi.mock('@/i18n', () => ({
  useI18n: () => ({
    t: {
      shell: {
        statusbar: {
          contextUsagePanel: {
            categories: {
              compression_summaries: 'Compression summaries',
              conversation: 'User and assistant',
              delegation_results: 'Delegation results',
              mcp: 'MCP',
              memory: 'Memory',
              other_tool_results: 'Other tool results',
              rules: 'Rules',
              skills: 'Skill catalog',
              skill_payloads: 'Loaded skill content',
              subagent_definitions: 'Subagent definitions',
              system_prompt: 'System prompt',
              tool_calls: 'Tool calls',
              tool_definitions: 'Tool definitions',
              unknown_tool_results: 'Unknown tool results'
            },
            compositionEstimate: (tokens: string) => `COMPOSITION ${tokens}`,
            empty: 'EMPTY',
            loading: 'LOADING',
            percentFull: (percent: number) => `FULL ${percent}`,
            title: 'Context usage',
            tokenSummary: (used: string, max: string) => `TOTAL ${used}/${max}`
          }
        }
      }
    }
  })
}))

afterEach(() => {
  cleanup()
  vi.clearAllMocks()
})

describe('ContextUsagePanel', () => {
  it('separates the measured request total from the current estimated composition', async () => {
    const breakdown: ContextBreakdown = {
      categories: [
        { color: 'red', id: 'skills', label: 'fallback catalog', tokens: 852 },
        { color: 'orange', id: 'skill_payloads', label: 'fallback payloads', tokens: 12_000 },
        { color: 'blue', id: 'conversation', label: 'fallback conversation', tokens: 198_227 }
      ],
      context_max: 372_000,
      context_percent: 46,
      context_used: 169_900,
      context_used_source: 'measured',
      estimated_total: 211_079,
      model: 'test-model'
    }

    const requestGateway = vi.fn().mockResolvedValue(breakdown)

    render(
      <ContextUsagePanel
        currentUsage={{ calls: 0, input: 0, output: 0, total: 0 }}
        requestGateway={requestGateway}
        sessionId="session-1"
      />
    )

    await waitFor(() => expect(screen.getByText('TOTAL 169.9k/372k')).toBeTruthy())

    expect(requestGateway).toHaveBeenCalledWith('session.context_breakdown', { session_id: 'session-1' })
    expect(screen.getByText('COMPOSITION 211.1k')).toBeTruthy()
    expect(screen.getByText('Skill catalog')).toBeTruthy()
    expect(screen.getByText('852 · 0.4%')).toBeTruthy()
    expect(screen.getByText('Loaded skill content')).toBeTruthy()
    expect(screen.getByText('12k · 5.7%')).toBeTruthy()
    expect(screen.getByText('198.2k · 93.9%')).toBeTruthy()
  })
})
