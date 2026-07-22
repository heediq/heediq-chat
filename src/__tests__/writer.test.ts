import { describe, it, expect, vi } from 'vitest'
import { loadConversationHistory, writeAssistantMessage, touchConversation } from '../writer.js'

const CONV = '00000000-0000-0000-0000-0000000000c1'
const MSG = '00000000-0000-0000-0000-0000000000c2'

function makeDynamoMock() {
  return { send: vi.fn().mockResolvedValue({}) } as any
}

describe('loadConversationHistory', () => {
  it('queries by conversationId in chronological order', async () => {
    const dynamodb = { send: vi.fn().mockResolvedValue({ Items: [] }) } as any

    await loadConversationHistory(CONV, 'heediq-chat-messages', dynamodb)

    const cmd = dynamodb.send.mock.calls[0][0]
    expect(cmd.input.TableName).toBe('heediq-chat-messages')
    expect(cmd.input.KeyConditionExpression).toBe('conversationId = :cid')
    expect(cmd.input.ExpressionAttributeValues[':cid']).toBe(CONV)
    expect(cmd.input.ScanIndexForward).toBe(true)
  })

  it('parses each row and follows pagination until LastEvaluatedKey is exhausted', async () => {
    const row = (sk: string, role: 'user' | 'assistant') => ({
      conversationId: CONV,
      sk,
      messageId: MSG,
      role,
      content: 'hello',
      createdAt: '2026-07-22T00:00:00.000Z',
    })
    const dynamodb = {
      send: vi
        .fn()
        .mockResolvedValueOnce({
          Items: [row('2026-07-22T00:00:00.000Z#a', 'user')],
          LastEvaluatedKey: { k: 1 },
        })
        .mockResolvedValueOnce({ Items: [row('2026-07-22T00:00:01.000Z#b', 'assistant')] }),
    } as any

    const messages = await loadConversationHistory(CONV, 'heediq-chat-messages', dynamodb)

    expect(messages).toHaveLength(2)
    expect(messages[0].role).toBe('user')
    expect(messages[1].role).toBe('assistant')
    expect(dynamodb.send).toHaveBeenCalledTimes(2)
  })
})

describe('writeAssistantMessage', () => {
  it('persists the assistant reply keyed by the caller-supplied messageId', async () => {
    const dynamodb = makeDynamoMock()

    await writeAssistantMessage(CONV, MSG, 'the reply', 'claude-sonnet-4-6', dynamodb, 'heediq-chat-messages')

    const cmd = dynamodb.send.mock.calls[0][0]
    expect(cmd.input.TableName).toBe('heediq-chat-messages')
    const item = cmd.input.Item
    expect(item.conversationId).toBe(CONV)
    expect(item.messageId).toBe(MSG)
    expect(item.role).toBe('assistant')
    expect(item.content).toBe('the reply')
    expect(item.model).toBe('claude-sonnet-4-6')
    expect(item.sk.endsWith(`#${MSG}`)).toBe(true)
  })
})

describe('touchConversation', () => {
  it('bumps updatedAt on the conversation row', async () => {
    const dynamodb = makeDynamoMock()

    await touchConversation(CONV, dynamodb, 'heediq-conversations')

    const cmd = dynamodb.send.mock.calls[0][0]
    expect(cmd.input.TableName).toBe('heediq-conversations')
    expect(cmd.input.Key).toEqual({ conversationId: CONV })
    expect(cmd.input.UpdateExpression).toBe('SET updatedAt = :now')
    expect(typeof cmd.input.ExpressionAttributeValues[':now']).toBe('string')
  })
})
