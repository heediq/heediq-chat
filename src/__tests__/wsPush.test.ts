import { describe, it, expect, vi, beforeEach } from 'vitest'
import { buildWsEvent } from '@heediq/shared'
import { pushToUser } from '../wsPush.js'

const uuid = '00000000-0000-0000-0000-000000000002'

const envelope = buildWsEvent({
  scope: { kind: 'user', userId: 'user-1' },
  type: 'chat_delta',
  payload: { conversationId: uuid, messageId: uuid, delta: 'hi' },
})

function makeDynamoMock() {
  return { send: vi.fn() } as any
}

function makeApiGwMock() {
  return { send: vi.fn() } as any
}

beforeEach(() => vi.clearAllMocks())

describe('pushToUser', () => {
  it('queries the by-user GSI and posts to every connection found', async () => {
    const dynamodb = makeDynamoMock()
    dynamodb.send.mockResolvedValueOnce({ Items: [{ connectionId: 'c1' }, { connectionId: 'c2' }] })
    const apiGw = makeApiGwMock()
    apiGw.send.mockResolvedValue({})

    await pushToUser('user-1', envelope, dynamodb, 'heediq-ws-connections', apiGw)

    expect(dynamodb.send).toHaveBeenCalledWith(
      expect.objectContaining({
        input: expect.objectContaining({ IndexName: 'by-user', TableName: 'heediq-ws-connections' }),
      }),
    )
    expect(apiGw.send).toHaveBeenCalledTimes(2)
  })

  it('deletes the connection row on GoneException instead of throwing', async () => {
    const dynamodb = makeDynamoMock()
    dynamodb.send
      .mockResolvedValueOnce({ Items: [{ connectionId: 'stale' }] })
      .mockResolvedValueOnce({}) // the DeleteCommand
    const apiGw = makeApiGwMock()
    const gone = Object.assign(new Error('gone'), { name: 'GoneException' })
    apiGw.send.mockRejectedValueOnce(gone)

    await expect(
      pushToUser('user-1', envelope, dynamodb, 'heediq-ws-connections', apiGw),
    ).resolves.toBeUndefined()

    expect(dynamodb.send).toHaveBeenCalledWith(
      expect.objectContaining({ input: expect.objectContaining({ Key: { connectionId: 'stale' } }) }),
    )
  })

  it('propagates non-GoneException push errors', async () => {
    const dynamodb = makeDynamoMock()
    dynamodb.send.mockResolvedValueOnce({ Items: [{ connectionId: 'c1' }] })
    const apiGw = makeApiGwMock()
    apiGw.send.mockRejectedValueOnce(new Error('boom'))

    await expect(
      pushToUser('user-1', envelope, dynamodb, 'heediq-ws-connections', apiGw),
    ).rejects.toThrow('boom')
  })

  it('does nothing when no connections are found', async () => {
    const dynamodb = makeDynamoMock()
    dynamodb.send.mockResolvedValueOnce({ Items: [] })
    const apiGw = makeApiGwMock()

    await pushToUser('user-1', envelope, dynamodb, 'heediq-ws-connections', apiGw)

    expect(apiGw.send).not.toHaveBeenCalled()
  })
})
