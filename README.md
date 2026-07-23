# heediq-chat

## Purpose

Node.js Lambda worker that runs one streamed Claude chat turn per job: assembles a Context's
durable memory (kept ExtractedItems + Decision Ledger), streams the assistant's reply over
WebSocket as it generates, and persists the finished turn (D-138/D-139, §11 step 4c-ii). Unlike
`heediq-worker-summarization`, this worker pushes WS events itself rather than via a DynamoDB
stream — see "Gotchas" below. Deployed by CI (`aws lambda update-function-code`) — infra shell is
`heediq-infra`'s `ChatStack`.

## Key Files

- `src/handler.ts` — SQS handler entry point; orchestrates load memory/history → stream turn →
  persist → push `chat_complete`/`chat_failed`
- `src/lambda.ts` — Lambda entrypoint re-export
- `src/config.ts` — loads runtime config; fetches Claude API key from Secrets Manager at cold start
- `src/context-memory.ts` — `loadContextMemory` (Context + kept ExtractedItems + settled Decision
  Ledger answers, in parallel) + `buildContextMemoryBlock` (renders the cacheable system-prompt prefix)
- `src/provider.ts` — `ChatProvider` interface + `ClaudeProvider.streamTurn` (D-032, mirrors the
  summarization worker's provider abstraction); `DeltaBatcher` batches streamed text to a ~100ms
  push cadence
- `src/wsPush.ts` — standalone `pushToUser` (by-user GSI query + `PostToConnection`, prunes stale
  connections on `GoneException`) — this worker's own WS-push, not a shared import
- `src/writer.ts` — `loadConversationHistory` (chronological), `writeAssistantMessage` (caller
  allocates `messageId` up front), `touchConversation` (bumps `updatedAt`)
- `.github/workflows/ci.yml` — PR gate: typecheck + unit tests
- `.github/workflows/deploy.yml` — push gate: test → esbuild bundle → `lambda update-function-code`
  per environment

## Data Flow

```
SQS heediq-chat (batchSize=1)
  │  ChatJobMessage { jobId, conversationId, contextId, orgId, userId, userMessageId, tier }
  ▼
Lambda handler
  ├── allocate assistantMessageId up front (needed even if the turn fails before persisting)
  ├── loadContextMemory(contextId)      → heediq-contexts (Get) + heediq-extracted-items (kept,
  │                                        by-context GSI) + heediq-decision-ledger (by contextId)
  ├── buildContextMemoryBlock(memory)   → stable system-prompt prefix, identical per Context
  ├── loadConversationHistory(conversationId) → heediq-chat-messages, chronological (the last row
  │                                        is the user turn heediq-api already persisted)
  ├── ClaudeProvider.streamTurn({ contextMemory, history, onDelta })
  │       system = [{ text: contextMemory, cache_control: 'ephemeral' }]  (D-139, mandatory caching)
  │       free: claude-haiku-4-5-20251001 · paid: claude-sonnet-4-6 (D-067)
  │       onDelta → pushToUser(..., 'chat_delta')  (~100ms batched; a dropped delta is non-fatal)
  ├── writeAssistantMessage(...)        → heediq-chat-messages (role='assistant', model=...)
  ├── touchConversation(...)            → heediq-conversations.updatedAt
  └── pushToUser(..., 'chat_complete')
      (on error: log via createLogger; push 'chat_failed' ONLY on the final SQS delivery attempt
       (ApproximateReceiveCount >= 3, matching ChatStack's maxReceiveCount) — D-145; always rethrow
       so reportBatchItemFailures/DLQ still functions on earlier attempts)
```

## Contracts

### SQS message — ChatJobMessage (`@heediq/shared`)

| Field | Type | Notes |
|---|---|---|
| `jobId` | UUID | Correlation id for logs, not a table key |
| `conversationId` | UUID | Key attribute of `heediq-conversations` and `heediq-chat-messages` |
| `contextId` | UUID | Key attribute of `heediq-contexts`; queried on the other two tables' GSIs |
| `orgId` | UUID | Carried for tenant-scoped logging; not read from a table by this worker |
| `userId` | string | WS push scope (`chat_delta`/`chat_complete`/`chat_failed` are all user-scoped) |
| `userMessageId` | UUID | The user turn heediq-api already persisted before enqueueing; not looked up separately — it's the last row `loadConversationHistory` returns |
| `tier` | `'free' \| 'paid'` | Selects Claude model: free → Haiku, paid → Sonnet (D-067) |

### DynamoDB reads & writes

- `heediq-contexts` (R): `Key: { contextId }` — Context name/domain/description for the system prompt
- `heediq-extracted-items` (R, via `by-context` GSI): items with `status='kept'` only
- `heediq-decision-ledger` (R): all entries for `contextId`; entries with `answer: null` (`open`) skipped
- `heediq-chat-messages` (RW): `Key: { conversationId, sk }` (`sk` = `<ts>#<messageId>`) — reads full
  history, writes the assistant reply
- `heediq-conversations` (W): `Key: { conversationId }` — bumps `updatedAt`
- `heediq-ws-connections` (RW, via `by-user` GSI): reads connections to push to; deletes stale rows

### Environment variables (CDK-injected, D-038)

| Var | Source |
|---|---|
| `CONVERSATIONS_TABLE_NAME` | DynamoDB table name (CDK-injected) |
| `CHAT_MESSAGES_TABLE_NAME` | DynamoDB table name (CDK-injected) |
| `CONTEXTS_TABLE_NAME` | DynamoDB table name (CDK-injected) |
| `EXTRACTED_ITEMS_TABLE_NAME` | DynamoDB table name (CDK-injected) |
| `DECISION_LEDGER_TABLE_NAME` | DynamoDB table name (CDK-injected) |
| `WS_CONNECTIONS_TABLE_NAME` | DynamoDB table name (CDK-injected) — this worker's own WS-push needs it directly; `grantPush()` only grants IAM, not this var |
| `WS_MANAGEMENT_ENDPOINT` | API Gateway Management API endpoint (CDK-injected) |
| `CLAUDE_SECRET_NAME` | Hardcoded by CDK |
| `AWS_REGION` | Injected automatically by Lambda runtime |

Claude API key is fetched from Secrets Manager at cold start — never passed as an env var in
plaintext (D-038).

### IAM grants (from `ChatStack`)

- `heediq-contexts`: Read
- `heediq-extracted-items` (+ `by-context` GSI): Read
- `heediq-decision-ledger`: Read
- `heediq-chat-messages`: ReadWrite
- `heediq-conversations`: Write
- `heediq-ws-connections` (+ `by-user` GSI): ReadWrite, plus `execute-api:ManageConnections` on the WS API stage (`grantPush()`)
- Secrets Manager: `GetSecretValue` on the Claude API key secret

## Dependencies

- **Upstream**: `heediq-infra/ChatStack` (SQS queue + DLQ, Lambda shell, IAM grants, env vars) —
  must be deployed first
- **Upstream**: `heediq-api`'s `POST /conversations/:id/messages` route — persists the user turn and
  enqueues the job this worker consumes
- **Downstream**: nothing — `chat_delta`/`chat_complete`/`chat_failed` are consumed directly by the
  frontend over the existing WS connection (D-109)
- **Shared**: `@heediq/shared` (`ChatJobMessage`, `Conversation`/`ChatMessage`/`Context` schemas, WS
  event contracts) — pinned to `^0.15.3`. Renovate (D-048) keeps this pin current; bump only when a
  published change is actually consumed here.

## Testing

```bash
pnpm install
pnpm run test:pre-pr   # typecheck + unit tests
pnpm run test          # unit tests only
```

Tests mock at the module boundary (`config`, `context-memory`, `writer`, `provider`, `wsPush`),
matching `heediq-worker-summarization`'s convention — handler tests verify orchestration order and
the `chat_failed`-on-final-attempt-only gating, not DynamoDB internals. Unlike the summarization
worker, Claude streaming is **not** mocked with `msw`: `provider.test.ts` mocks `@anthropic-ai/sdk`
itself with a fake stream object exposing `on('text', ...)`/`finalMessage()`, since the SDK's
streaming interface (event emitter + deferred final message) doesn't map cleanly onto a single
HTTP response mock. `DeltaBatcher`'s cadence is tested with Vitest fake timers.

### E2E smoke (`tests/e2e/`, D-147)
`tests/e2e/chat-smoke.mjs` (`pnpm run e2e:chat`) is a scripted happy-path smoke against the **real
deployed stack** — create Context → conversation → post → assert `chat_delta`/`chat_complete` over
WS. It runs **deliberately after a deploy**, not in the pre-PR gate, and catches deploy/config/wiring
gaps no mocked test can. See `tests/e2e/README.md` for env vars and how to get an ID token.

## Gotchas & Constraints

- **This worker pushes WS directly — it does not follow the summarization worker's DDB-stream
  pattern.** `job_status`/`classification_ready` are triggered by a DynamoDB stream watched by
  `heediq-api`; chat needs sub-second incremental pushes as Claude streams tokens, which a
  DDB-stream-per-write can't deliver. `wsPush.ts` here is therefore a standalone duplicate of
  `heediq-api/src/lib/wsPush.ts`'s `pushToUser` — kept duplicated by explicit decision (not
  extracted into `@heediq/shared`) because D-109 deliberately keeps that package free of AWS SDK
  dependencies (the frontend also depends on it), and there are only two consumers today. Revisit
  extraction into a dedicated package once a third worker needs WS push (rule of three).
- **Full-source fallback (D-139) is not implemented.** D-139 describes falling back to full Source
  content when a Context has little/no curated memory yet. That needs a `heediq-sources` read grant
  this worker doesn't have — `ChatStack` only wires `contexts`/`extracted-items`/`decision-ledger`.
  Deferred as a fast-follow; today a thin Context falls back to an honest "I don't know" from the
  system prompt's own instruction, not a crash.
- **`messageId` is allocated by the handler, not the writer.** `writeAssistantMessage` takes
  `messageId` as a parameter so the same id can be threaded through `chat_delta`/`chat_complete`
  (and `chat_failed`, if the turn never reaches persistence) before the row is ever written.
- **Claude API key fetched at cold start** — any Secrets Manager error on init fails all warm
  invocations until the next cold start.
- **Module-level client caching** — `handler.ts` caches DynamoDB, API Gateway Management, and table
  names at module level via `getClients()`; a new `ClaudeProvider` is constructed per invocation
  since its model depends on the job's `tier`. Tests mock at the module boundary to avoid state
  leakage between tests.
- **Mandatory prompt caching (D-139)** — the `cache_control: 'ephemeral'` breakpoint MUST sit
  immediately after the context-memory block in `system`. Any change to `provider.ts` that
  interleaves per-turn content before that breakpoint defeats the caching and multiplies cost.
- **`@heediq/shared` install:** CI uses `NODE_AUTH_TOKEN: ${{ secrets.GITHUB_TOKEN }}` to pull from
  GitHub Packages. Local dev requires a GitHub PAT with `read:packages` scope set as
  `NODE_AUTH_TOKEN` — add `//npm.pkg.github.com/:_authToken=<PAT>` to `~/.npmrc` or export the var
  before running `pnpm install`.
- **Structured logging (D-085/D-093):** logs via `@heediq/shared`'s `createLogger('heediq-chat')` —
  structured JSON correlated by `conversationId`/`jobId`. Message **content is never logged** (D-038
  PII rule) — only ids, stage, and error text. Raw `console.log`/`console.error` is disallowed
  (D-093).
