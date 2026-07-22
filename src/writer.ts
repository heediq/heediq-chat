import {
  DynamoDBDocumentClient,
  QueryCommand,
  PutCommand,
  UpdateCommand,
} from '@aws-sdk/lib-dynamodb'
import { ChatMessageSchema, type ChatMessage } from '@heediq/shared'

// Loads a conversation's full history in chronological order (sk = `<ts>#<messageId>` sorts
// naturally, D-138). The last row is the user turn heediq-api just persisted before enqueueing
// this job — no separate lookup by userMessageId is needed.
export async function loadConversationHistory(
  conversationId: string,
  chatMessagesTable: string,
  dynamodb: DynamoDBDocumentClient,
): Promise<ChatMessage[]> {
  const messages: ChatMessage[] = []
  let lastKey: Record<string, unknown> | undefined

  do {
    const result = await dynamodb.send(
      new QueryCommand({
        TableName: chatMessagesTable,
        KeyConditionExpression: 'conversationId = :cid',
        ExpressionAttributeValues: { ':cid': conversationId },
        ScanIndexForward: true,
        ExclusiveStartKey: lastKey,
      }),
    )
    for (const item of result.Items ?? []) {
      messages.push(ChatMessageSchema.parse(item))
    }
    lastKey = result.LastEvaluatedKey
  } while (lastKey)

  return messages
}

// Persists the assistant's reply. `messageId` is allocated by the caller up front (handler.ts) so
// it can be threaded through chat_delta/chat_complete before this write happens.
export async function writeAssistantMessage(
  conversationId: string,
  messageId: string,
  content: string,
  model: string,
  dynamodb: DynamoDBDocumentClient,
  chatMessagesTable: string,
): Promise<void> {
  const now = new Date().toISOString()
  const message = ChatMessageSchema.parse({
    conversationId,
    sk: `${now}#${messageId}`,
    messageId,
    role: 'assistant',
    content,
    model,
    createdAt: now,
  })
  await dynamodb.send(new PutCommand({ TableName: chatMessagesTable, Item: message }))
}

// Bumps the Conversation's updatedAt so the `by-context` GSI's most-recently-active-first order
// (D-138) reflects this turn.
export async function touchConversation(
  conversationId: string,
  dynamodb: DynamoDBDocumentClient,
  conversationsTable: string,
): Promise<void> {
  await dynamodb.send(
    new UpdateCommand({
      TableName: conversationsTable,
      Key: { conversationId },
      UpdateExpression: 'SET updatedAt = :now',
      ExpressionAttributeValues: { ':now': new Date().toISOString() },
    }),
  )
}
