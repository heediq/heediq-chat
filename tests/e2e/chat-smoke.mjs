#!/usr/bin/env node
// Context-chat E2E happy-path smoke (D-147). Runs against the REAL deployed stack (real auth token,
// real API, real WS, real chat SQS + worker) — NOT part of the local pre-PR gate. Run deliberately
// after deploying the chat feature to an environment and before calling it done.
//
// Flow: create Context -> start conversation -> post a message -> observe chat_delta streaming and a
// chat_complete over the WS, assembling the reply. Cleans up the ephemeral Context afterward.
//
// This is the first D-147 instance; it caught 7 real deploy/config/wiring gaps on the first dev run
// (stale RBAC seed D-146, roles PATCH reserved word, heediq-chat OIDC trust, missing Claude secrets,
// a ledger-query bug, the WS-CD gap, and a WS zip filename) that no mocked unit/integration test could.
//
// Usage:
//   API_BASE=https://<api-id>.execute-api.eu-west-1.amazonaws.com \
//   WS_URL=wss://<ws-id>.execute-api.eu-west-1.amazonaws.com/ws \
//   ID_TOKEN=<cognito id token>            # or TOKEN_FILE=/path/to/token
//   node tests/e2e/chat-smoke.mjs
//
// Get an ID token by signing in as a dev user (USER_PASSWORD_AUTH) and using the IdToken. The token
// must be the Cognito **ID** token (carries custom:orgId/custom:role), not the access token.
// Exit code: 0 pass, 1 assertion fail, 2 fatal error.
import { readFileSync } from 'node:fs'

const API = required('API_BASE', process.env.API_BASE)
const WS = required('WS_URL', process.env.WS_URL)
const TOKEN = resolveToken()

const H = { Authorization: `Bearer ${TOKEN}`, 'Content-Type': 'application/json' }
const log = (...a) => console.log(new Date().toISOString().slice(11, 23), ...a)

const DELTA_TIMEOUT_MS = Number(process.env.TIMEOUT_MS ?? 90_000)
const WS_OPEN_TIMEOUT_MS = 15_000

function required(name, value) {
  if (!value) {
    console.error(`Missing required env ${name}. See usage at the top of this file.`)
    process.exit(2)
  }
  return value
}

function resolveToken() {
  const raw = process.env.ID_TOKEN ?? (process.env.TOKEN_FILE && readFileSync(process.env.TOKEN_FILE, 'utf8'))
  if (!raw) {
    console.error('Missing auth token: set ID_TOKEN or TOKEN_FILE. See usage at the top of this file.')
    process.exit(2)
  }
  return raw.trim()
}

async function api(method, path, body) {
  const res = await fetch(`${API}${path}`, { method, headers: H, body: body && JSON.stringify(body) })
  const text = await res.text()
  let json
  try {
    json = JSON.parse(text)
  } catch {
    json = text
  }
  if (!res.ok) throw new Error(`${method} ${path} -> ${res.status}: ${text}`)
  return json.data ?? json
}

function openWs() {
  return new Promise((resolve, reject) => {
    const ws = new WebSocket(`${WS}?token=${encodeURIComponent(TOKEN)}`)
    const t = setTimeout(() => reject(new Error('WS open timeout')), WS_OPEN_TIMEOUT_MS)
    ws.addEventListener('open', () => {
      clearTimeout(t)
      resolve(ws)
    })
    ws.addEventListener('error', (e) => {
      clearTimeout(t)
      reject(new Error(`WS error: ${e.message ?? e}`))
    })
  })
}

async function main() {
  log('Opening WS...')
  const ws = await openWs()
  log('WS open.')

  const frames = []
  ws.addEventListener('message', (ev) => {
    try {
      const f = JSON.parse(ev.data)
      frames.push(f)
      if (f.type === 'chat_delta') process.stdout.write('.')
      else log('\nWS frame:', f.type, JSON.stringify(f.payload))
    } catch {
      /* ignore non-JSON frames */
    }
  })

  log('POST /contexts')
  const { context } = await api('POST', '/api/v1/contexts', {
    name: `E2E smoke ${new Date().toISOString()}`,
    domain: 'work',
    description: 'Ephemeral Context created by the chat E2E smoke test.',
  })
  const contextId = context.contextId
  log('contextId =', contextId)

  log('POST /conversations')
  const { conversation } = await api('POST', `/api/v1/conversations?contextId=${contextId}`, {
    title: 'E2E smoke thread',
  })
  const conversationId = conversation.conversationId
  log('conversationId =', conversationId)

  log('POST message (enqueues chat job)')
  await api('POST', `/api/v1/conversations/${conversationId}/messages`, {
    content: 'Reply with exactly the word: PONG. Nothing else.',
  })

  log(`Waiting for chat_delta/chat_complete (${DELTA_TIMEOUT_MS / 1000}s max)...`)
  const outcome = await new Promise((resolve) => {
    const deadline = setTimeout(() => resolve('timeout'), DELTA_TIMEOUT_MS)
    const iv = setInterval(() => {
      const done = frames.find((f) => f.type === 'chat_complete' && f.payload.conversationId === conversationId)
      const failed = frames.find((f) => f.type === 'chat_failed' && f.payload.conversationId === conversationId)
      if (done || failed) {
        clearInterval(iv)
        clearTimeout(deadline)
        resolve(done ? 'complete' : 'failed')
      }
    }, 250)
  })

  const deltas = frames.filter((f) => f.type === 'chat_delta' && f.payload.conversationId === conversationId)
  const assembled = deltas.map((f) => f.payload.delta).join('')
  log('\n--- RESULT ---')
  log('outcome          :', outcome)
  log('chat_delta frames:', deltas.length)
  log('assembled reply  :', JSON.stringify(assembled))

  const pass = outcome === 'complete' && deltas.length > 0 && assembled.trim().length > 0
  log(pass ? '✅ PASS' : '❌ FAIL')

  ws.close()
  // Clean up the ephemeral Context so the dev tree stays tidy (conversation/message rows are
  // harmless dev noise).
  try {
    await api('DELETE', `/api/v1/contexts/${contextId}`)
    log('Cleaned up Context', contextId)
  } catch (e) {
    log('Cleanup skipped:', e.message)
  }

  process.exit(pass ? 0 : 1)
}

main().catch((e) => {
  console.error('FATAL', e)
  process.exit(2)
})
