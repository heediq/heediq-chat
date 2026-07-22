import { randomUUID } from 'node:crypto'
import { DynamoDBClient } from '@aws-sdk/client-dynamodb'
import { DynamoDBDocumentClient } from '@aws-sdk/lib-dynamodb'
import { ApiGatewayManagementApiClient } from '@aws-sdk/client-apigatewaymanagementapi'
import type { SQSHandler } from 'aws-lambda'
import type { Tier } from '@heediq/shared'
import { ChatJobMessageSchema, buildWsEvent, createLogger } from '@heediq/shared'
import { loadConfig } from './config.js'
import { loadContextMemory, buildContextMemoryBlock } from './context-memory.js'
import { loadConversationHistory, writeAssistantMessage, touchConversation } from './writer.js'
import { ClaudeProvider } from './provider.js'
import { pushToUser } from './wsPush.js'

const MODELS: Record<Tier, string> = {
  free: 'claude-haiku-4-5-20251001',
  paid: 'claude-sonnet-4-6',
}

// Matches ChatStack's SQS redrive policy (heediq-infra/lib/chat/chat-stack.ts) — only the final
// attempt pushes chat_failed (D-145); earlier attempts retry silently in case a transient error
// (e.g. a Claude API blip) resolves on its own.
const MAX_RECEIVE_COUNT = 3

const logger = createLogger('heediq-chat')

// Config and clients are initialised once per cold start — not per invocation.
let cachedDynamodb: DynamoDBDocumentClient | undefined
let cachedApiGwManagement: ApiGatewayManagementApiClient | undefined
let cachedApiKey: string | undefined
let cachedConversationsTable: string | undefined
let cachedChatMessagesTable: string | undefined
let cachedContextsTable: string | undefined
let cachedExtractedItemsTable: string | undefined
let cachedDecisionLedgerTable: string | undefined
let cachedWsConnectionsTable: string | undefined

async function getClients(tier: Tier) {
  if (!cachedDynamodb || !cachedApiGwManagement || !cachedApiKey) {
    const config = await loadConfig()
    cachedDynamodb = DynamoDBDocumentClient.from(new DynamoDBClient({ region: config.awsRegion }))
    cachedApiGwManagement = new ApiGatewayManagementApiClient({
      endpoint: config.wsManagementEndpoint,
    })
    cachedApiKey = config.claudeApiKey
    cachedConversationsTable = config.conversationsTable
    cachedChatMessagesTable = config.chatMessagesTable
    cachedContextsTable = config.contextsTable
    cachedExtractedItemsTable = config.extractedItemsTable
    cachedDecisionLedgerTable = config.decisionLedgerTable
    cachedWsConnectionsTable = config.wsConnectionsTable
  }
  return {
    dynamodb: cachedDynamodb,
    apiGwManagement: cachedApiGwManagement,
    provider: new ClaudeProvider(cachedApiKey, MODELS[tier]),
    conversationsTable: cachedConversationsTable!,
    chatMessagesTable: cachedChatMessagesTable!,
    contextsTable: cachedContextsTable!,
    extractedItemsTable: cachedExtractedItemsTable!,
    decisionLedgerTable: cachedDecisionLedgerTable!,
    wsConnectionsTable: cachedWsConnectionsTable!,
  }
}

export const handler: SQSHandler = async (event) => {
  // ChatStack wires batchSize=1; iterate defensively in case that ever changes
  for (const record of event.Records) {
    const msg = ChatJobMessageSchema.parse(JSON.parse(record.body))
    const clients = await getClients(msg.tier)
    const { dynamodb, apiGwManagement, provider } = clients

    const receiveCount = Number(record.attributes.ApproximateReceiveCount ?? '1')
    const isFinalAttempt = receiveCount >= MAX_RECEIVE_COUNT

    // Allocated up front (not just on success) — chat_failed carries "the assistant message id the
    // worker had allocated for this turn" (D-145) even when the turn never gets far enough to write it.
    const assistantMessageId = randomUUID()

    logger.info('Chat turn started', {
      conversationId: msg.conversationId,
      jobId: msg.jobId,
      tier: msg.tier,
      attempt: receiveCount,
    })

    let stage: 'loading_memory' | 'streaming' | 'writing_result' = 'loading_memory'
    try {
      const memory = await loadContextMemory(
        msg.contextId,
        clients.contextsTable,
        clients.extractedItemsTable,
        clients.decisionLedgerTable,
        dynamodb,
      )
      const contextMemory = buildContextMemoryBlock(memory)
      const history = await loadConversationHistory(msg.conversationId, clients.chatMessagesTable, dynamodb)

      stage = 'streaming'
      const result = await provider.streamTurn({
        contextMemory,
        history: history.map((m) => ({ role: m.role, content: m.content })),
        onDelta: (delta) =>
          pushToUser(
            msg.userId,
            buildWsEvent({
              scope: { kind: 'user', userId: msg.userId },
              type: 'chat_delta',
              payload: { conversationId: msg.conversationId, messageId: assistantMessageId, delta },
            }),
            dynamodb,
            clients.wsConnectionsTable,
            apiGwManagement,
          ).catch((err: unknown) => {
            // A dropped intermediate delta is recoverable — the frontend just sees a gap in the
            // stream, not a failed turn. chat_complete/chat_failed are what actually matter.
            logger.warn('Failed to push chat_delta', {
              conversationId: msg.conversationId,
              error: err instanceof Error ? err.message : String(err),
            })
          }),
      })

      stage = 'writing_result'
      await writeAssistantMessage(
        msg.conversationId,
        assistantMessageId,
        result.content,
        result.model,
        dynamodb,
        clients.chatMessagesTable,
      )
      await touchConversation(msg.conversationId, dynamodb, clients.conversationsTable)

      await pushToUser(
        msg.userId,
        buildWsEvent({
          scope: { kind: 'user', userId: msg.userId },
          type: 'chat_complete',
          payload: { conversationId: msg.conversationId, messageId: assistantMessageId },
        }),
        dynamodb,
        clients.wsConnectionsTable,
        apiGwManagement,
      )

      logger.info('Chat turn done', {
        conversationId: msg.conversationId,
        jobId: msg.jobId,
        messageId: assistantMessageId,
      })
    } catch (err) {
      // Log conversation/job IDs only — never message content (D-038 PII rule); the logger's own
      // denylist also strips it if it were ever accidentally passed as metadata.
      logger.error('Chat turn failed', {
        conversationId: msg.conversationId,
        jobId: msg.jobId,
        stage,
        attempt: receiveCount,
        error: (err as Error).message,
      })

      if (isFinalAttempt) {
        await pushToUser(
          msg.userId,
          buildWsEvent({
            scope: { kind: 'user', userId: msg.userId },
            type: 'chat_failed',
            payload: {
              conversationId: msg.conversationId,
              messageId: assistantMessageId,
              error: (err as Error).message,
            },
          }),
          dynamodb,
          clients.wsConnectionsTable,
          apiGwManagement,
        ).catch(() => undefined)
      }
      throw err
    }
  }
}
