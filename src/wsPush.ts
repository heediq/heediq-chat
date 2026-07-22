import { QueryCommand, DeleteCommand, type DynamoDBDocumentClient } from '@aws-sdk/lib-dynamodb'
import {
  ApiGatewayManagementApiClient,
  PostToConnectionCommand,
} from '@aws-sdk/client-apigatewaymanagementapi'
import { createLogger, type WsEventEnvelope } from '@heediq/shared'

const logger = createLogger('heediq-chat')

// heediq-chat is a separate Lambda/repo from heediq-api and can't import its internal
// src/lib/wsPush.ts (D-109) — this mirrors that module's pushToUser, the only scope chat events
// use, kept deliberately duplicated rather than shared (see repo README "Gotchas").
function isAwsError(err: unknown): err is { name: string } {
  return typeof err === 'object' && err !== null && 'name' in err
}

export async function pushToUser(
  userId: string,
  envelope: WsEventEnvelope,
  dynamodb: DynamoDBDocumentClient,
  wsConnectionsTable: string,
  apiGwManagement: ApiGatewayManagementApiClient,
): Promise<void> {
  const res = await dynamodb.send(
    new QueryCommand({
      TableName: wsConnectionsTable,
      IndexName: 'by-user',
      KeyConditionExpression: 'userId = :v',
      ExpressionAttributeValues: { ':v': userId },
    }),
  )
  const connectionIds = (res.Items ?? []).map((item) => item['connectionId'] as string)
  const body = Buffer.from(JSON.stringify(envelope))

  await Promise.all(
    connectionIds.map(async (connectionId) => {
      try {
        await apiGwManagement.send(
          new PostToConnectionCommand({ ConnectionId: connectionId, Data: body }),
        )
      } catch (err: unknown) {
        if (isAwsError(err) && err.name === 'GoneException') {
          await dynamodb.send(
            new DeleteCommand({ TableName: wsConnectionsTable, Key: { connectionId } }),
          )
          logger.info('Removed stale WS connection', { connectionId })
          return
        }
        logger.error('Failed to push WS event to connection', {
          connectionId,
          type: envelope.type,
          error: err instanceof Error ? err.message : String(err),
        })
        throw err
      }
    }),
  )
}
