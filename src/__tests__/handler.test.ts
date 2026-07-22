import { describe, it, expect, vi, beforeEach } from 'vitest'
import type { SQSEvent } from 'aws-lambda'

const mockLoadContextMemory = vi.fn()
const mockLoadConversationHistory = vi.fn()
const mockWriteAssistantMessage = vi.fn()
const mockTouchConversation = vi.fn()
const mockStreamTurn = vi.fn()
const mockPushToUser = vi.fn()

vi.mock('../config.js', () => ({
  loadConfig: vi.fn().mockResolvedValue({
    conversationsTable: 'heediq-conversations',
    chatMessagesTable: 'heediq-chat-messages',
    contextsTable: 'heediq-contexts',
    extractedItemsTable: 'heediq-extracted-items',
    decisionLedgerTable: 'heediq-decision-ledger',
    wsConnectionsTable: 'heediq-ws-connections',
    wsManagementEndpoint: 'https://abc123.execute-api.eu-west-1.amazonaws.com/ws',
    claudeApiKey: 'test-key',
    awsRegion: 'eu-west-1',
  }),
}))
vi.mock('@aws-sdk/client-dynamodb', () => ({ DynamoDBClient: vi.fn().mockReturnValue({}) }))
vi.mock('@aws-sdk/lib-dynamodb', () => ({
  DynamoDBDocumentClient: { from: vi.fn().mockReturnValue({}) },
}))
vi.mock('@aws-sdk/client-apigatewaymanagementapi', () => ({
  ApiGatewayManagementApiClient: vi.fn().mockReturnValue({}),
}))
vi.mock('../context-memory.js', () => ({
  loadContextMemory: mockLoadContextMemory,
  buildContextMemoryBlock: vi.fn().mockReturnValue('rendered memory block'),
}))
vi.mock('../writer.js', () => ({
  loadConversationHistory: mockLoadConversationHistory,
  writeAssistantMessage: mockWriteAssistantMessage,
  touchConversation: mockTouchConversation,
}))
vi.mock('../provider.js', () => ({
  ClaudeProvider: vi.fn().mockImplementation(() => ({ streamTurn: mockStreamTurn })),
}))
vi.mock('../wsPush.js', () => ({ pushToUser: mockPushToUser }))

const { handler } = await import('../handler.js')

function makeSQSEvent(body: object, receiveCount = '1'): SQSEvent {
  return {
    Records: [
      {
        messageId: 'test-id',
        receiptHandle: 'test-receipt',
        body: JSON.stringify(body),
        attributes: { ApproximateReceiveCount: receiveCount } as any,
        messageAttributes: {},
        md5OfBody: '',
        eventSource: 'aws:sqs',
        eventSourceARN: 'arn:aws:sqs:eu-west-1:123:heediq-chat',
        awsRegion: 'eu-west-1',
      },
    ],
  }
}

const VALID_MSG = {
  jobId: '00000000-0000-0000-0000-000000000001',
  conversationId: '00000000-0000-0000-0000-000000000002',
  contextId: '00000000-0000-0000-0000-000000000003',
  orgId: '00000000-0000-0000-0000-000000000004',
  userId: 'user-1',
  userMessageId: '00000000-0000-0000-0000-000000000005',
  tier: 'free',
}

beforeEach(() => {
  vi.clearAllMocks()
  mockLoadContextMemory.mockResolvedValue({ context: {}, keptItems: [], ledgerAnswers: [] })
  mockLoadConversationHistory.mockResolvedValue([
    { conversationId: VALID_MSG.conversationId, sk: 's', messageId: VALID_MSG.userMessageId, role: 'user', content: 'hi', createdAt: 'x' },
  ])
  mockStreamTurn.mockResolvedValue({ content: 'the reply', model: 'claude-haiku-4-5-20251001' })
  mockWriteAssistantMessage.mockResolvedValue(undefined)
  mockTouchConversation.mockResolvedValue(undefined)
  mockPushToUser.mockResolvedValue(undefined)
})

describe('handler', () => {
  it('streams a turn, persists the reply, and pushes chat_complete', async () => {
    await handler(makeSQSEvent(VALID_MSG), {} as any, () => undefined)

    expect(mockLoadContextMemory).toHaveBeenCalledWith(
      VALID_MSG.contextId,
      'heediq-contexts',
      'heediq-extracted-items',
      'heediq-decision-ledger',
      expect.anything(),
    )
    expect(mockStreamTurn).toHaveBeenCalledOnce()
    expect(mockWriteAssistantMessage).toHaveBeenCalledWith(
      VALID_MSG.conversationId,
      expect.any(String),
      'the reply',
      'claude-haiku-4-5-20251001',
      expect.anything(),
      'heediq-chat-messages',
    )
    expect(mockTouchConversation).toHaveBeenCalledOnce()

    const eventTypes = mockPushToUser.mock.calls.map((c) => c[1].type)
    expect(eventTypes).toEqual(['chat_complete'])
  })

  it('pushes chat_delta via onDelta as the provider streams', async () => {
    mockStreamTurn.mockImplementation(async (input: any) => {
      await input.onDelta('partial')
      return { content: 'partial', model: 'claude-haiku-4-5-20251001' }
    })

    await handler(makeSQSEvent(VALID_MSG), {} as any, () => undefined)

    const eventTypes = mockPushToUser.mock.calls.map((c) => c[1].type)
    expect(eventTypes).toEqual(['chat_delta', 'chat_complete'])
  })

  it('does not push chat_failed before the final attempt, but rethrows', async () => {
    mockStreamTurn.mockRejectedValue(new Error('Claude API down'))

    await expect(
      handler(makeSQSEvent(VALID_MSG, '1'), {} as any, () => undefined),
    ).rejects.toThrow('Claude API down')

    expect(mockPushToUser).not.toHaveBeenCalled()
    expect(mockWriteAssistantMessage).not.toHaveBeenCalled()
  })

  it('pushes chat_failed only on the final attempt (D-145)', async () => {
    mockStreamTurn.mockRejectedValue(new Error('Claude API down'))

    await expect(
      handler(makeSQSEvent(VALID_MSG, '3'), {} as any, () => undefined),
    ).rejects.toThrow('Claude API down')

    expect(mockPushToUser).toHaveBeenCalledOnce()
    const [userId, envelope] = mockPushToUser.mock.calls[0]
    expect(userId).toBe(VALID_MSG.userId)
    expect(envelope.type).toBe('chat_failed')
    expect(envelope.payload.conversationId).toBe(VALID_MSG.conversationId)
    expect(envelope.payload.error).toBe('Claude API down')
  })

  it('throws (SQS retries) on invalid message body without touching the provider', async () => {
    await expect(
      handler(makeSQSEvent({ bad: 'payload' }), {} as any, () => undefined),
    ).rejects.toThrow()
    expect(mockStreamTurn).not.toHaveBeenCalled()
  })

  it('instantiates ClaudeProvider with haiku model for free tier', async () => {
    const { ClaudeProvider } = await import('../provider.js')
    await handler(makeSQSEvent({ ...VALID_MSG, tier: 'free' }), {} as any, () => undefined)
    expect(ClaudeProvider).toHaveBeenCalledWith(expect.any(String), 'claude-haiku-4-5-20251001')
  })

  it('instantiates ClaudeProvider with sonnet model for paid tier', async () => {
    const { ClaudeProvider } = await import('../provider.js')
    await handler(makeSQSEvent({ ...VALID_MSG, tier: 'paid' }), {} as any, () => undefined)
    expect(ClaudeProvider).toHaveBeenCalledWith(expect.any(String), 'claude-sonnet-4-6')
  })
})
