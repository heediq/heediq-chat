import { describe, it, expect, vi, beforeEach } from 'vitest'

const mockStream = vi.hoisted(() => vi.fn())

// Module-boundary mock of the Anthropic SDK (no msw here — heediq-chat tests the streaming
// contract via a fake client instead of network-level mocking, per the worker's design decision).
vi.mock('@anthropic-ai/sdk', () => ({
  default: vi.fn().mockImplementation(() => ({ messages: { stream: mockStream } })),
}))

const { ClaudeProvider, DeltaBatcher } = await import('../provider.js')

function makeFakeStream(deltas: string[]) {
  const handlers: Record<string, ((d: string) => void)[]> = {}
  return {
    on(event: string, cb: (d: string) => void) {
      handlers[event] = handlers[event] ?? []
      handlers[event].push(cb)
      return this
    },
    async finalMessage() {
      for (const delta of deltas) {
        for (const cb of handlers['text'] ?? []) cb(delta)
      }
      return { content: [{ type: 'text', text: deltas.join('') }] }
    },
  }
}

beforeEach(() => vi.clearAllMocks())

describe('ClaudeProvider.streamTurn', () => {
  it('places a cache_control breakpoint on the context-memory system block', async () => {
    mockStream.mockReturnValue(makeFakeStream(['hi']))
    const provider = new ClaudeProvider('test-key', 'claude-sonnet-4-6')

    await provider.streamTurn({ contextMemory: 'memory block', history: [], onDelta: async () => undefined })

    const call = mockStream.mock.calls[0][0]
    expect(call.system).toEqual([
      { type: 'text', text: 'memory block', cache_control: { type: 'ephemeral' } },
    ])
    expect(call.model).toBe('claude-sonnet-4-6')
  })

  it('accumulates streamed text deltas into the final result', async () => {
    mockStream.mockReturnValue(makeFakeStream(['Hel', 'lo', ' world']))
    const provider = new ClaudeProvider('test-key', 'claude-haiku-4-5-20251001')

    const result = await provider.streamTurn({ contextMemory: 'm', history: [], onDelta: async () => undefined })

    expect(result.content).toBe('Hello world')
    expect(result.model).toBe('claude-haiku-4-5-20251001')
  })

  it('batches deltas to onDelta rather than pushing per-token', async () => {
    vi.useFakeTimers()
    try {
      mockStream.mockReturnValue(makeFakeStream(['a', 'b', 'c']))
      const onDelta = vi.fn().mockResolvedValue(undefined)
      const provider = new ClaudeProvider('test-key', 'claude-sonnet-4-6')

      const turn = provider.streamTurn({ contextMemory: 'm', history: [], onDelta })
      await vi.runAllTimersAsync()
      await turn

      const pushed = onDelta.mock.calls.map((c) => c[0]).join('')
      expect(pushed).toBe('abc')
      expect(onDelta.mock.calls.length).toBeLessThan(3)
    } finally {
      vi.useRealTimers()
    }
  })
})

describe('DeltaBatcher', () => {
  it('flushes buffered text on a fixed cadence, preserving order', async () => {
    vi.useFakeTimers()
    try {
      const received: string[] = []
      const batcher = new DeltaBatcher(async (chunk) => {
        received.push(chunk)
      })
      batcher.start()

      batcher.push('a')
      batcher.push('b')
      await vi.advanceTimersByTimeAsync(100)
      batcher.push('c')
      await vi.advanceTimersByTimeAsync(100)
      await batcher.stop()

      expect(received.join('')).toBe('abc')
    } finally {
      vi.useRealTimers()
    }
  })

  it('stop() flushes any remaining buffered text', async () => {
    vi.useFakeTimers()
    try {
      const received: string[] = []
      const batcher = new DeltaBatcher(async (chunk) => {
        received.push(chunk)
      })
      batcher.start()
      batcher.push('leftover')
      await batcher.stop()

      expect(received.join('')).toBe('leftover')
    } finally {
      vi.useRealTimers()
    }
  })
})
