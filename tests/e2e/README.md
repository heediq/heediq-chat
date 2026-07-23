# E2E smoke (`tests/e2e/`)

D-147: each user-facing feature ships a scripted happy-path smoke that runs against the **real
deployed stack** (real auth token, real API, real WS + chat SQS/worker). These run **deliberately** —
after deploying a feature to an environment, before calling it done — **not** as part of the local
pre-PR gate (D-030 layer table). They exist to catch deploy/config/wiring/permission gaps that mocked
unit + integration tests structurally cannot.

## `chat-smoke.mjs` — Context chat happy path
Creates a Context → starts a conversation → posts a message → asserts `chat_delta` frames stream and a
`chat_complete` arrives over the WS, with a non-empty assembled reply. Cleans up the ephemeral Context.

Standalone Node script (Node ≥ 22 for global `fetch`/`WebSocket`) — no test framework, per D-147's
"lightweight Node script is acceptable for headless API+WS/queue flows."

### Run
```sh
API_BASE=https://<api-id>.execute-api.eu-west-1.amazonaws.com \
WS_URL=wss://<ws-id>.execute-api.eu-west-1.amazonaws.com/ws \
ID_TOKEN=<cognito ID token> \
node tests/e2e/chat-smoke.mjs
# or: pnpm run e2e:chat   (same env vars)
```
- **`ID_TOKEN`** must be the Cognito **ID** token (carries `custom:orgId`/`custom:role`), not the
  access token. Alternatively point `TOKEN_FILE` at a file containing it.
- Get a token by signing a dev user in via `USER_PASSWORD_AUTH` and taking the `IdToken`.
- Optional: `TIMEOUT_MS` (default 90000) for the delta/complete wait.
- Exit code: `0` pass · `1` assertion fail · `2` fatal/config error.

### History
First D-147 instance. Its first real dev run (2026-07-23) surfaced 7 gaps invisible to in-repo tests:
stale RBAC seed (D-146), a `roles` PATCH reserved-word bug, heediq-chat's OIDC immutable-subject trust,
two missing Claude secrets, a ledger-query bug, the WS-CD deploy gap, and a WS zip filename mismatch.
