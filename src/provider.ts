import Anthropic from '@anthropic-ai/sdk'

export interface ChatTurn {
  role: 'user' | 'assistant'
  content: string
}

export interface ChatTurnInput {
  // The assembled Context memory block (context-memory.ts) — the stable, cacheable prefix.
  contextMemory: string
  // Full conversation history in chronological order, including the new user turn as the last item.
  history: ChatTurn[]
  // Called with each batched delta as it's ready (~100ms cadence, D-139). Errors thrown by onDelta
  // are swallowed here (never fails the turn) — a dropped intermediate delta is recoverable, unlike
  // a failed chat_complete/chat_failed.
  onDelta: (delta: string) => Promise<void>
}

export interface ChatTurnResult {
  content: string
  model: string
}

// Provider interface (D-032, mirrors heediq-worker-summarization's ExtractionProvider) — swap
// model/vendor without rewriting the worker.
export interface ChatProvider {
  streamTurn(input: ChatTurnInput): Promise<ChatTurnResult>
}

const DELTA_BATCH_MS = 100

// Accumulates streamed text and flushes it on a fixed cadence rather than per-token, so WS pushes
// stay at a sane rate regardless of how fast the model emits tokens (D-139).
export class DeltaBatcher {
  private buffer = ''
  private timer: ReturnType<typeof setInterval> | undefined
  private pending: Promise<void> = Promise.resolve()

  constructor(private readonly onDelta: (delta: string) => Promise<void>) {}

  start(): void {
    this.timer = setInterval(() => this.flush(), DELTA_BATCH_MS)
  }

  push(text: string): void {
    this.buffer += text
  }

  // Serialized so pushes reach the client in order even if one take longer than the interval.
  private flush(): void {
    if (!this.buffer) return
    const chunk = this.buffer
    this.buffer = ''
    this.pending = this.pending
      .then(() => this.onDelta(chunk))
      .catch(() => undefined)
  }

  async stop(): Promise<void> {
    if (this.timer) clearInterval(this.timer)
    this.flush()
    await this.pending
  }
}

export class ClaudeProvider implements ChatProvider {
  private readonly client: Anthropic
  private readonly model: string

  constructor(apiKey: string, model: string) {
    this.client = new Anthropic({ apiKey })
    this.model = model
  }

  async streamTurn(input: ChatTurnInput): Promise<ChatTurnResult> {
    const batcher = new DeltaBatcher(input.onDelta)
    batcher.start()

    let full = ''
    try {
      const stream = this.client.messages.stream({
        model: this.model,
        max_tokens: 4096,
        // cache_control breakpoint (D-139, mandatory): the context-memory block is a large stable
        // prefix reused across every turn on this Context — only the user turns after it are
        // uncached, turning the recurring cost into a ~0.1x cache read after the first turn.
        system: [{ type: 'text', text: input.contextMemory, cache_control: { type: 'ephemeral' } }],
        messages: input.history.map((t) => ({ role: t.role, content: t.content })),
      })

      stream.on('text', (delta) => {
        full += delta
        batcher.push(delta)
      })

      await stream.finalMessage()
    } finally {
      await batcher.stop()
    }

    return { content: full, model: this.model }
  }
}
