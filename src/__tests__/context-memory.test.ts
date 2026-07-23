import { describe, it, expect, vi } from 'vitest'
import { loadContextMemory, buildContextMemoryBlock } from '../context-memory.js'

const CTX = '00000000-0000-0000-0000-0000000000c1'

const CONTEXT_ROW = {
  contextId: CTX,
  orgId: '00000000-0000-0000-0000-0000000000a1',
  userId: 'user-1',
  domain: 'work',
  name: 'Auth revamp',
  description: 'Migrating to Cognito',
  visibility: 'personal',
  status: 'active',
  createdAt: '2026-07-01T00:00:00.000Z',
  updatedAt: '2026-07-01T00:00:00.000Z',
}

describe('loadContextMemory', () => {
  it('loads the Context, kept items, and ledger answers in parallel', async () => {
    const dynamodb = {
      send: vi.fn().mockImplementation((cmd: any) => {
        if (cmd.input.Key) return Promise.resolve({ Item: CONTEXT_ROW })
        if (cmd.input.IndexName === 'by-context') {
          return Promise.resolve({
            Items: [{ category: 'requirements', text: 'Support SSO', status: 'kept' }],
          })
        }
        // Decision-ledger query — must bind :cid, or DynamoDB rejects the
        // KeyConditionExpression with a ValidationException at runtime.
        expect(cmd.input.KeyConditionExpression).toBe('contextId = :cid')
        expect(cmd.input.ExpressionAttributeValues[':cid']).toBe(CTX)
        return Promise.resolve({
          Items: [{ topic: 'Auth provider', answer: 'Cognito', status: 'confirmed' }],
        })
      }),
    } as any

    const memory = await loadContextMemory(CTX, 'heediq-contexts', 'heediq-extracted-items', 'heediq-decision-ledger', dynamodb)

    expect(memory.context.name).toBe('Auth revamp')
    expect(memory.keptItems).toEqual([{ category: 'requirements', text: 'Support SSO' }])
    expect(memory.ledgerAnswers).toEqual([{ topic: 'Auth provider', answer: 'Cognito', status: 'confirmed' }])
  })

  it('throws when the Context is not found', async () => {
    const dynamodb = { send: vi.fn().mockResolvedValue({ Item: undefined, Items: [] }) } as any

    await expect(
      loadContextMemory(CTX, 'heediq-contexts', 'heediq-extracted-items', 'heediq-decision-ledger', dynamodb),
    ).rejects.toThrow('Context not found')
  })

  it('filters kept items server-side via FilterExpression and follows pagination', async () => {
    const dynamodb = {
      send: vi.fn().mockImplementation((cmd: any) => {
        if (cmd.input.Key) return Promise.resolve({ Item: CONTEXT_ROW })
        if (cmd.input.IndexName === 'by-context') {
          expect(cmd.input.FilterExpression).toBe('#status = :kept')
          expect(cmd.input.ExpressionAttributeValues[':kept']).toBe('kept')
          if (!cmd.input.ExclusiveStartKey) {
            return Promise.resolve({
              Items: [{ category: 'requirements', text: 'a', status: 'kept' }],
              LastEvaluatedKey: { k: 1 },
            })
          }
          return Promise.resolve({ Items: [{ category: 'decisions', text: 'b', status: 'kept' }] })
        }
        return Promise.resolve({ Items: [] })
      }),
    } as any

    const memory = await loadContextMemory(CTX, 'heediq-contexts', 'heediq-extracted-items', 'heediq-decision-ledger', dynamodb)

    expect(memory.keptItems).toEqual([
      { category: 'requirements', text: 'a' },
      { category: 'decisions', text: 'b' },
    ])
  })

  it('drops ledger entries with a null answer (open status)', async () => {
    const dynamodb = {
      send: vi.fn().mockImplementation((cmd: any) => {
        if (cmd.input.Key) return Promise.resolve({ Item: CONTEXT_ROW })
        if (cmd.input.IndexName === 'by-context') return Promise.resolve({ Items: [] })
        return Promise.resolve({
          Items: [
            { topic: 'Answered', answer: 'yes', status: 'confirmed' },
            { topic: 'Unanswered', answer: null, status: 'open' },
          ],
        })
      }),
    } as any

    const memory = await loadContextMemory(CTX, 'heediq-contexts', 'heediq-extracted-items', 'heediq-decision-ledger', dynamodb)

    expect(memory.ledgerAnswers).toEqual([{ topic: 'Answered', answer: 'yes', status: 'confirmed' }])
  })
})

describe('buildContextMemoryBlock', () => {
  it('renders the Context name/domain/description, kept items, and ledger answers', () => {
    const block = buildContextMemoryBlock({
      context: CONTEXT_ROW as any,
      keptItems: [{ category: 'requirements', text: 'Support SSO' }],
      ledgerAnswers: [{ topic: 'Auth provider', answer: 'Cognito', status: 'confirmed' }],
    })

    expect(block).toContain('Auth revamp')
    expect(block).toContain('work')
    expect(block).toContain('Migrating to Cognito')
    expect(block).toContain('[requirements] Support SSO')
    expect(block).toContain('Auth provider: Cognito')
  })

  it('flags needs_review ledger answers as unconfirmed and falls back to placeholders when empty', () => {
    const block = buildContextMemoryBlock({
      context: CONTEXT_ROW as any,
      keptItems: [],
      ledgerAnswers: [{ topic: 'Auth provider', answer: 'Maybe Cognito', status: 'needs_review' }],
    })

    expect(block).toContain('(none yet)')
    expect(block).toContain('Maybe Cognito (unconfirmed)')
  })
})
