import { DynamoDBDocumentClient, GetCommand, QueryCommand } from '@aws-sdk/lib-dynamodb'
import { ContextSchema, type Context, type LedgerEntryStatus } from '@heediq/shared'

export interface KeptItem {
  category: string
  text: string
}

export interface LedgerAnswer {
  topic: string
  answer: string
  status: LedgerEntryStatus
}

export interface ContextMemory {
  context: Context
  keptItems: KeptItem[]
  ledgerAnswers: LedgerAnswer[]
}

// Assembles the grounding memory for a chat turn (D-138/D-139): the Context itself, its `kept`
// ExtractedItems (D-135), and any Decision Ledger entries with a settled answer (D-136). Ledger
// entries with `answer: null` (status `open`) carry nothing to ground on and are skipped.
//
// KNOWN GAP (D-139's "full-source fallback"): D-139 describes falling back to full Source content
// when a Context has little/no curated memory yet. That needs a `heediq-sources` read grant this
// worker doesn't have (ChatStack only wires contexts/extracted-items/decision-ledger) — deferred as
// a fast-follow, same as the summarization worker's deferred group-Context lookup.
export async function loadContextMemory(
  contextId: string,
  contextsTable: string,
  extractedItemsTable: string,
  decisionLedgerTable: string,
  dynamodb: DynamoDBDocumentClient,
): Promise<ContextMemory> {
  const [context, keptItems, ledgerAnswers] = await Promise.all([
    loadContext(contextId, contextsTable, dynamodb),
    loadKeptItems(contextId, extractedItemsTable, dynamodb),
    loadLedgerAnswers(contextId, decisionLedgerTable, dynamodb),
  ])
  return { context, keptItems, ledgerAnswers }
}

async function loadContext(
  contextId: string,
  contextsTable: string,
  dynamodb: DynamoDBDocumentClient,
): Promise<Context> {
  const result = await dynamodb.send(
    new GetCommand({ TableName: contextsTable, Key: { contextId } }),
  )
  if (!result.Item) throw new Error(`Context not found: ${contextId}`)
  return ContextSchema.parse(result.Item)
}

const BY_CONTEXT_INDEX = 'by-context'

async function loadKeptItems(
  contextId: string,
  extractedItemsTable: string,
  dynamodb: DynamoDBDocumentClient,
): Promise<KeptItem[]> {
  const items: KeptItem[] = []
  let lastKey: Record<string, unknown> | undefined

  do {
    const result = await dynamodb.send(
      new QueryCommand({
        TableName: extractedItemsTable,
        IndexName: BY_CONTEXT_INDEX,
        KeyConditionExpression: 'contextId = :cid',
        FilterExpression: '#status = :kept',
        ExpressionAttributeNames: { '#status': 'status' },
        ExpressionAttributeValues: { ':cid': contextId, ':kept': 'kept' },
        ExclusiveStartKey: lastKey,
      }),
    )
    for (const item of result.Items ?? []) {
      const category = item['category']
      const text = item['text']
      if (typeof category === 'string' && typeof text === 'string') {
        items.push({ category, text })
      }
    }
    lastKey = result.LastEvaluatedKey
  } while (lastKey)

  return items
}

async function loadLedgerAnswers(
  contextId: string,
  decisionLedgerTable: string,
  dynamodb: DynamoDBDocumentClient,
): Promise<LedgerAnswer[]> {
  const answers: LedgerAnswer[] = []
  let lastKey: Record<string, unknown> | undefined

  do {
    const result = await dynamodb.send(
      new QueryCommand({
        TableName: decisionLedgerTable,
        KeyConditionExpression: 'contextId = :cid',
        ExpressionAttributeValues: { ':cid': contextId },
        ExclusiveStartKey: lastKey,
      }),
    )
    for (const item of result.Items ?? []) {
      const topic = item['topic']
      const answer = item['answer']
      const status = item['status']
      if (typeof topic === 'string' && typeof answer === 'string' && typeof status === 'string') {
        answers.push({ topic, answer, status: status as LedgerEntryStatus })
      }
    }
    lastKey = result.LastEvaluatedKey
  } while (lastKey)

  return answers
}

// Renders the assembled memory as the stable prefix of the system prompt (D-139). This block is
// identical for every turn on a given Context — the caller places the `cache_control` breakpoint
// right after it (provider.ts) so only the new user turn is uncached.
export function buildContextMemoryBlock(memory: ContextMemory): string {
  const itemLines = memory.keptItems.length
    ? memory.keptItems.map((i) => `- [${i.category}] ${i.text}`).join('\n')
    : '(none yet)'

  const ledgerLines = memory.ledgerAnswers.length
    ? memory.ledgerAnswers
        .map((e) => `- ${e.topic}: ${e.answer}${e.status === 'needs_review' ? ' (unconfirmed)' : ''}`)
        .join('\n')
    : '(none yet)'

  return `You are chatting with the user about their Context "${memory.context.name}" (domain: ${memory.context.domain}).${
    memory.context.description ? `\n${memory.context.description}` : ''
  }

Known information extracted from the user's sources:
${itemLines}

Decision Ledger (key decisions/answers already established for this Context):
${ledgerLines}

Ground your answers in the information above and the conversation history. If the user asks
something this information doesn't cover, say so honestly instead of guessing.`
}
