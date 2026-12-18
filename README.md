# Financial Infrastructure + AI Risk Engine

A simulated financial infrastructure backend with a separate risk-processing path. This is a learning and portfolio project; it does not handle real money or connect to banking systems.

## Project goals

The project demonstrates financial correctness and backend reliability through a double-entry ledger, PostgreSQL transactions, safe transfer retries, asynchronous event delivery, reconciliation, and explainable risk review.

PostgreSQL is the source of truth for accounts, journals, ledger entries, idempotency records, and operational records. Redis and BullMQ are used to distribute background work. Delivery is at least once; handlers should make repeated delivery safe through stable event IDs and database uniqueness constraints.

## Current implementation

### Ledger and transfers

- Money is represented in integer minor units, such as `50000` paise for INR 500.
- Journal transactions start as `DRAFT`. Posting locks the journal row, validates entries, currencies, customer account eligibility, and debit-credit equality, then commits `POSTED` and `posted_at` atomically.
- PostgreSQL prevents updating or deleting entries of a posted journal and prevents moving draft entries into a posted journal.
- Ledger balances are calculated from posted entries; balances are not accepted from clients or maintained as a separate source of truth.
- Transfers lock source and destination accounts in stable order, check active status, currency, and available balance, then create and post the debit and credit in one PostgreSQL transaction.

### Idempotency

- `POST /api/v1/transfers` requires an `Idempotency-Key` header.
- The normalized transfer request is SHA-256 hashed. Reusing a key with another request body returns 422.
- Keys remain permanently reserved. Successful responses are stored for 24 hours; matching retries return the stored response.
- An expired response returns 409 with `IDEMPOTENCY_KEY_EXPIRED` and the original resource ID. The outbox relay clears expired response bodies while retaining the key and resource ID.
- Incomplete reservations have a 30-second ownership lease. A matching request can conditionally take over an expired lease, and the transfer transaction verifies its ownership token before creating the financial effect.

### Outbox, queues, and webhooks

- The transfer transaction writes a `transfer.posted` outbox event in the same PostgreSQL transaction as the journal and ledger entries.
- The outbox relay claims rows with `FOR UPDATE SKIP LOCKED`, then enqueues BullMQ jobs using the outbox event UUID as the job ID.
- The event consumer runs risk assessment and creates unique webhook-delivery rows for active endpoints.
- Webhook delivery signs the exact JSON request body with HMAC-SHA256 and sends `x-financial-signature` and `x-financial-event-id` headers.
- Webhook secrets are encrypted in PostgreSQL with AES-256-GCM. The delivery worker decrypts them only to sign outbound requests.
- Webhook destinations must use HTTPS and resolve to public addresses. The worker pins the validated address for the connection and does not follow redirects.
- Delivery attempts, HTTP status, errors, next attempt time, and terminal status are stored in PostgreSQL.

### API access and security controls

- `GET /api/v1` and the health routes are public. Financial operations and webhook registration require an operator bearer token. Risk review listing and resolution require a separate reviewer bearer token.
- Configure distinct `API_OPERATOR_TOKEN` and `API_REVIEWER_TOKEN` values, each at least 32 characters. Review attribution comes from `API_REVIEWER_NAME`, not a client-supplied request field.
- Configure `WEBHOOK_SECRET_ENCRYPTION_KEY` as a base64-encoded 32-byte key. Keep a protected backup: losing it makes stored webhook secrets undecryptable. Secret-key rotation is not automated.
- Security headers are provided by Helmet. CORS remains disabled until a frontend origin is explicitly selected.
- JSON bodies are limited to 100 KB and malformed/oversized JSON receives a sanitized JSON error. API requests are limited to 120 per minute per IP, with webhook registration limited to 20 per minute per IP.
- Database and application errors are logged without raw error details or request bodies. The readiness response does not disclose individual dependency status.

### Observability and operational readiness

- Application logs are single-line JSON with an ISO timestamp, level, service, event, and safe scalar fields. HTTP logs include method, route template, status, duration, and request ID. Tokens, request bodies, webhook payloads/secrets, connection strings, and raw error messages are excluded.
- `LOG_LEVEL` optionally sets `debug`, `info`, `warn`, or `error` (default `info`); `SERVICE_NAME` optionally labels the emitted service.
- The API accepts `X-Request-ID` only when it is a UUID; otherwise it generates one. It returns the ID in the same response header. Transfer request IDs are stored as outbox correlation IDs and propagated to event and webhook jobs without changing signed webhook payloads.
- Workers log job start, success, retry/terminal failure, attempt, duration, queue, job/event/delivery IDs, and correlation ID where available. BullMQ retains per-minute completed/failed job counts for the previous day.
- `GET /health/live` reports process liveness without dependency checks. `GET /health/ready` returns ready only when PostgreSQL and Redis respond; `/health/db` remains a PostgreSQL-only check. Responses do not expose dependency addresses or credentials.
- Readiness represents the complete request and background-processing path. PostgreSQL remains authoritative: a Redis outage can make readiness false while already committed transfer/outbox records remain safe for later relay.
- Operator-authenticated `GET /metrics` returns HTTP request counts/durations, PostgreSQL pool usage, oldest/pending outbox age, webhook delivery states, pending risk-review count, BullMQ state counts, and per-minute job completions/failures. Metrics are lightweight and process-local where noted; worker durations are in structured logs.
- The event consumer checks PostgreSQL for published but unconsumed outbox events and pending webhook deliveries at startup and every 30 seconds. It recreates missing queue jobs with stable IDs, using database delivery state and retry eligibility as the source of truth; BullMQ terminal failures remain visible for operator review.
- The API and workers handle `SIGINT` and `SIGTERM`, stop accepting work, drain in-flight work, and close their database/Redis resources. The API image has a liveness health check; Redis uses AOF persistence and a named Docker volume.

### Reconciliation and risk

- Simulated settlement records are imported with an external reference, currency, direction, integer amount, and settlement timestamp.
- Reconciliation compares posted ledger and settlement totals by currency and debit/credit direction. Each differing group is stored as a mismatch.
- The initial risk engine is deterministic and rules-based, not a trained ML model. It scores large amounts and one-hour debit velocity and stores human-readable reasons.
- High scores create a pending review. Reviewers can approve or decline and record notes.

## Technology

- Node.js 22, TypeScript, Express 5 (ES modules)
- PostgreSQL 17 with `pg` and `node-pg-migrate`
- Redis 7, BullMQ, and ioredis
- Docker Compose for Redis; PostgreSQL is expected to be available separately in the current local setup

## Repository layout

```text
backend/
  migrations/                 PostgreSQL schema migrations
  src/config/database.ts      PostgreSQL connection pool
  src/config/testDatabase.ts  Guarded TEST_DATABASE_URL pool for integration tests
  src/observability/           JSON logging, request context, metrics, shutdown
  src/utils/withTransaction.ts
  src/modules/ledger/         Posting, transfer, and balance logic
  src/modules/reconciliation/ Settlement import and comparison
  src/modules/risk/           Risk rules, review operations, tests
  src/workers/                Outbox, event, and webhook workers and PostgreSQL/Redis integration tests
  Dockerfile                  Multi-stage API image
  docker-compose.yml          Redis service only
```

## Local setup

1. Install Node.js 22 and Docker Desktop.
2. Configure `backend/.env` with `DB_HOST`, `DB_PORT`, `DB_USER`, `DB_PASSWORD`, and `DB_NAME`. `REDIS_URL` is optional and defaults to `redis://127.0.0.1:6379`. Set `DB_SSL=true` when PostgreSQL requires TLS; certificate verification remains enabled.
3. Add API credentials and a webhook encryption key to `backend/.env`. Generate independent values in PowerShell:

   ```powershell
   [Convert]::ToBase64String([Security.Cryptography.RandomNumberGenerator]::GetBytes(32))
   ```

   Use separate generated values for `API_OPERATOR_TOKEN`, `API_REVIEWER_TOKEN`, and `WEBHOOK_SECRET_ENCRYPTION_KEY`; tokens must differ and each must be at least 32 characters. Set `API_REVIEWER_NAME` to the reviewer's audit label. Do not commit these values.
4. From `backend/`, start Redis:

   ```powershell
   docker compose up -d redis
   ```

5. Start or verify the PostgreSQL 17 instance configured by `.env`. The repository's Compose file intentionally does not create a second PostgreSQL volume.
6. Before applying migrations to an existing database, verify the selected database and role, take a custom-format `pg_dump` backup, and protect both the backup and webhook encryption key. Migration 014 encrypts webhook secrets and is intentionally irreversible. Keep `WEBHOOK_SECRET_ENCRYPTION_KEY` available during and after the migration. The backup and migration commands must target the same database explicitly; do not reset or clean an existing database.

   For an already configured database, confirm that `DATABASE_URL` resolves to the intended target, then run:

   ```powershell
   npm run migrate:up
   ```

### Isolated integration-test database

Integration tests use only `TEST_DATABASE_URL`. They do not fall back to `DATABASE_URL` or the normal `DB_HOST`/`DB_PORT`/`DB_NAME` settings. The test connection module refuses to start when `TEST_DATABASE_URL` is missing, malformed, or points to the same host, port, and database as either the configured `DATABASE_URL` or the configured development `DB_HOST`/`DB_PORT`/`DB_NAME` target. The integration test passes this dedicated pool into the posting transaction; it does not use the application pool.

Create a dedicated database once using the configured PostgreSQL host and role (the project Compose file starts Redis only):

```powershell
createdb --host $env:DB_HOST --port $env:DB_PORT --username $env:DB_USER financial_infrastructure_integration_test
```

Set `TEST_DATABASE_URL` in the environment used to run tests, with credentials for that database. Do not use the development database URL. Migrate only the dedicated test database by temporarily overriding `DATABASE_URL` for the migration command:

```powershell
$testDatabaseUrl = "postgresql://appuser:<password>@localhost:5432/financial_infrastructure_integration_test"
$previousDatabaseUrl = $env:DATABASE_URL
try {
  $env:DATABASE_URL = $testDatabaseUrl
  npm run migrate:up
  if ($LASTEXITCODE -ne 0) { throw "Test database migration failed" }
} finally {
  if ($null -eq $previousDatabaseUrl) { Remove-Item Env:DATABASE_URL -ErrorAction SilentlyContinue }
  else { $env:DATABASE_URL = $previousDatabaseUrl }
}
$env:TEST_DATABASE_URL = $testDatabaseUrl
```

The outbox reliability suite also requires a dedicated Redis instance. Start one separately from development Redis, for example:

```powershell
docker run -d --name financial-redis-integration -p 6380:6379 redis:7-alpine
$env:TEST_REDIS_URL = "redis://127.0.0.1:6380/0"
```

`TEST_REDIS_URL` is mandatory for the outbox and webhook integration tests. Its host, port, and Redis database index are checked against `REDIS_URL` (or the development default); a matching target is rejected. Tests use unique BullMQ queue names and remove only their test queues. Do not point it at the persistent development Redis instance.

Then run integration tests with both dedicated URLs set:

```powershell
npm run test:integration
```

The integration test pool is constructed only from `TEST_DATABASE_URL`; it never imports or reuses the application's development pool. Tests use uniquely generated fixture IDs and clean up only their own records. The project does not automatically create, reset, truncate, or migrate the test database: provision and migrate the dedicated database explicitly as shown above.

7. Start the API:

   ```powershell
   npm run dev
   ```

8. In separate terminals, start each worker:

   ```powershell
   npm run worker:outbox
   npm run worker:events
   npm run worker:webhooks
   ```

If Redis loses queue state, the event consumer automatically recreates missing jobs. To run the same database-backed repair once:

```powershell
npm run worker:recover-queues
```

To explicitly retry terminal BullMQ jobs whose PostgreSQL event/delivery state is still pending, use `npm run worker:recover-queues -- --retry-failed`. Review queue failure counts and database state before using that option; it removes the matching failed BullMQ job and recreates it with the same stable ID. It does not delete or reset PostgreSQL records.

### PostgreSQL backup and restore

Create a custom-format backup using the configured PostgreSQL host and role. `pg_dump` prompts for the password if required. Keep backups outside Git and protect them as sensitive data; they contain ledger/account records and encrypted webhook secrets. Preserve a separate protected backup of `WEBHOOK_SECRET_ENCRYPTION_KEY` as well.

```powershell
New-Item -ItemType Directory -Force -Path .\backups | Out-Null
$stamp = Get-Date -Format "yyyyMMdd-HHmmss"
$backupFile = Join-Path (Resolve-Path .\backups) "financial-infrastructure-$stamp.dump"
pg_dump --format=custom --no-owner --host $env:DB_HOST --port $env:DB_PORT --username $env:DB_USER --file $backupFile $env:DB_NAME
```

For a restore check, create a **new, separate, empty** database with an unmistakable name, then restore without `--clean` or `--create`. Verify the target name before running the command. Do not restore into the configured development database.

```powershell
$restoreDatabase = "financial_infrastructure_restore_check"
if ($restoreDatabase -eq $env:DB_NAME) { throw "Refusing restore: target matches the configured development database" }
createdb --host $env:DB_HOST --port $env:DB_PORT --username $env:DB_USER $restoreDatabase
pg_restore --exit-on-error --no-owner --host $env:DB_HOST --port $env:DB_PORT --username $env:DB_USER --dbname $restoreDatabase $backupFile
```

The Compose Redis service has append-only persistence enabled and stores data in the `financial-redis-data` named volume. PostgreSQL remains the source of truth. AOF and the volume reduce queue loss and replay time; after Redis data loss, the event consumer reconstructs unconsumed published events and pending webhook jobs from PostgreSQL. Back up the Redis volume only while Redis is stopped cleanly, store that archive securely, and validate a Redis restore in a new isolated volume/container before switching `REDIS_URL`. Never overwrite the existing development Redis volume as a restore test.

## API routes

| Method | Route | Purpose |
|---|---|---|
| `GET` | `/api/v1` | Public API identity and status |
| `GET` | `/health/db` | Public PostgreSQL health |
| `GET` | `/health/live` | Public process liveness |
| `GET` | `/health/ready` | Public readiness status |
| `GET` | `/metrics` | Operator: operational metrics snapshot |
| `POST` | `/api/v1/journal-transactions/:id/post` | Operator: validate and post a draft journal |
| `GET` | `/api/v1/ledger-accounts/:id/balance` | Operator: read a posted-entry balance |
| `POST` | `/api/v1/transfers` | Operator: create an idempotent transfer |
| `POST` | `/api/v1/settlements` | Operator: import a simulated settlement record |
| `POST` | `/api/v1/reconciliation/runs` | Operator: reconcile up to 366 days |
| `POST` | `/api/v1/webhook-endpoints` | Operator: register a public HTTPS receiver |
| `POST` | `/api/v1/risk/assessments/:transactionId` | Operator: calculate a risk assessment |
| `GET` | `/api/v1/risk/reviews` | Reviewer: list pending reviews |
| `POST` | `/api/v1/risk/reviews/:id/resolve` | Reviewer: resolve a review |

### Transfer request example

`amountMinor` is a decimal string containing positive integer minor units. For INR 500, send `"50000"`.

```powershell
$body = @{
  sourceAccountNumber = "ACC1001"
  destinationAccountNumber = "ACC1002"
  amountMinor = "50000"
  currency = "INR"
} | ConvertTo-Json

Invoke-RestMethod `
  -Uri "http://localhost:3000/api/v1/transfers" `
  -Method POST `
  -Headers @{ "Authorization" = "Bearer <API_OPERATOR_TOKEN>"; "Idempotency-Key" = "transfer-demo-001" } `
  -ContentType "application/json" `
  -Body $body
```

## Database migrations

The migrations currently cover:

1. Accounts
2. Ledger accounts
3. Journal transactions
4. Ledger entries
5. Posted-entry immutability trigger
6. Idempotency records
7. Idempotency ownership lease
8. Transactional outbox
9. Webhook endpoints and deliveries
10. Settlement records and reconciliation
11. Risk assessments and human reviews
12. Hardened posted-entry immutability
13. Idempotency response retention rules
14. Encryption of existing webhook secrets and removal of plaintext secret storage
15. Outbox request-correlation identifiers
16. Outbox consumer checkpoint for queue recovery

Migration 014 encrypts existing webhook secrets and removes the plaintext column. Set `WEBHOOK_SECRET_ENCRYPTION_KEY` before applying migrations. Migration 014 deliberately cannot be rolled back because its down migration would restore plaintext secrets. Migrations 015 and 016 add outbox correlation metadata and the consumer checkpoint used for recovering queue state. Migrations 014 through 016 were applied to the dedicated integration database. During backend release-readiness verification, the configured development database was backed up in custom PostgreSQL format, then migrated from 013 through 016. The backup and a protected copy of the environment file containing the matching encryption key are stored outside the repository under `%LOCALAPPDATA%\FinancialInfrastructure\backups`. All four existing webhook secrets were verified decryptable after migration, and the plaintext `secret` column is absent. The development database was not reset or cleaned.

## Checks run

From `backend/`:

```powershell
npm test
npm run test:integration
npm run typecheck
npm run build
docker compose config --quiet
```

Unit and integration checks are described below. PostgreSQL and Redis integration tests use dedicated instances; HTTP receiver tests run on ephemeral local ports. On 2026-12-18, `npm test` passed all 5 tests (3 risk-rule tests and 2 webhook destination tests); `npm run test:integration` passed all 34 tests (1 posting, 8 idempotency, 4 financial validation, 6 outbox reliability, 5 webhook reliability, and 10 security/operations tests; 0 failed); `npm run typecheck` and `npm run build` passed. `docker compose -f backend/docker-compose.yml config --quiet` and `git diff --check` also passed from the repository root. The final integration suite used the fresh E2E PostgreSQL database and Redis, not the development or prior integration database. The development database migration occurred separately after a verified backup; it was not reset or cleaned.

### Standalone E2E verification (2026-12-18)

The workflow used new loopback-only PostgreSQL 17 and Redis 7 containers on ports 5434 and 6382, with a fresh `financial_infrastructure_e2e` database and no reused volume. Migrations 001–016 were applied to that database only. The API and all three workers ran as separate production-mode Node processes; the controlled HTTP receiver ran on loopback. To test local delivery without weakening production destination validation, the endpoint was an E2E-only encrypted database fixture and the webhook worker used its existing local-network request options. No external webhook was called.

Three transfers returned HTTP 201 and each finished with one POSTED journal, exactly two ledger entries (one debit and one credit), one published and consumed outbox event, one risk assessment, and one DELIVERED webhook row with one attempt and HTTP 200. The corrected receiver verified the exact-body HMAC and event ID on both requests it observed after receiver restart. Its first run used an incorrect Base64 decoding of the test secret and reported a false signature mismatch; that receiver harness was corrected before the verified follow-up and recovery runs. Replaying an idempotent request after API restart returned the original transaction. Replaying completed event and webhook jobs left one journal, two entries, one outbox row, one risk assessment, one delivery row, and did not send a second webhook.

Recovery was driven by PostgreSQL and queue state checks: a transfer created while the relay was stopped remained unpublished; restarting the relay published it. The E2E event job was then removed from E2E Redis, and a restarted consumer recovered it from the published/unprocessed outbox row. After the consumer created a pending webhook row, that E2E delivery job was removed; restarting the consumer restored it from PostgreSQL, and restarting the webhook worker delivered it once. API restart was verified by successful liveness/readiness probes and a matching idempotency retry. `service_shutdown_completed` logs were captured for the API, outbox relay, event consumer, and webhook worker; the local receiver also logged shutdown completion.

The release test setup used `financial-e2e-pg-*` and `financial-e2e-redis-*` containers, with credentials in a protected local E2E config outside the repository. Recreate a fresh E2E environment on unused ports with loopback bindings:

```powershell
docker run -d --name financial-e2e-pg-<runid> -p 127.0.0.1:5434:5432 `
  -e POSTGRES_DB=financial_infrastructure_e2e -e POSTGRES_USER=e2e_user `
  -e POSTGRES_PASSWORD=$env:E2E_POSTGRES_PASSWORD postgres:17-alpine
docker run -d --name financial-e2e-redis-<runid> -p 127.0.0.1:6382:6379 `
  redis:7-alpine redis-server --save "" --appendonly no
$previousDatabaseUrl = $env:DATABASE_URL
try {
  $env:DATABASE_URL = $env:E2E_DATABASE_URL
  $env:WEBHOOK_SECRET_ENCRYPTION_KEY = $env:E2E_WEBHOOK_SECRET_ENCRYPTION_KEY
  npm run migrate:up
  if ($LASTEXITCODE -ne 0) { throw "E2E migration failed" }
} finally {
  $env:DATABASE_URL = $previousDatabaseUrl
}
npm run build
```

Set the API/worker `DB_*` variables and `REDIS_URL` to those E2E endpoints in each terminal, then start these as separate processes:

```powershell
node dist/startServer.js
```

```powershell
node dist/workers/outboxRelay.js
```

```powershell
node dist/workers/eventConsumer.js
```

```powershell
node --import tsx --input-type=module -e "import { startWebhookDeliveryWorker } from './src/workers/webhookDelivery.ts'; startWebhookDeliveryWorker('webhook-deliveries', process.env.REDIS_URL, undefined, { allowPrivateNetworks: true, allowInsecureHttp: true });"
```

Use an E2E-only local receiver and encrypted endpoint fixture. The webhook worker's local-network options are for this controlled E2E only; do not enable them in normal service processes. Keep the receiver and E2E credentials out of Git.

The idempotency integration tests verify: concurrent identical requests produce one journal, two ledger entries, and one outbox event; concurrent different bodies return one 201 and one 422 with one financial effect; an in-retention retry returns the original response data; expired response returns 409 with `IDEMPOTENCY_KEY_EXPIRED` and the original resource ID; expired lease supports conditional HTTP takeover; a financial execution using the retired token is rejected and produces no extra effects; retries do not duplicate journals, entries, or outbox events; and an accepted request ID is stored on its outbox event. Each case asserts HTTP results and PostgreSQL state; the stale-token scenario additionally calls the service execution boundary with the stale token to directly verify its ownership guard. The suite uses uniquely generated test accounts and keys, posts a test opening journal to provide funds, then removes only those fixtures from the dedicated test database.

The financial validation integration tests verify: an over-balance transfer returns HTTP 409 and creates no journal, entries, or outbox event while fixture balances remain unchanged; an unbalanced journal returns HTTP 409 and remains DRAFT with no posted effect; an INR journal containing a USD ledger entry is rejected with HTTP 409 and remains DRAFT; and frozen source or closed destination accounts each return HTTP 409 without changing balances or creating financial records. These tests use the same unique PostgreSQL fixtures and verify both route responses and database state.

The outbox integration tests verify: a valid transfer event is enqueued and `published_at` is persisted; a real BullMQ client pointed at an unreachable Redis test port leaves the event unpublished with a retry time and error, then the live isolated Redis instance allows recovery; an injected crash after enqueue leaves the event leased and unpublished, and a later relay retry reuses the stable job ID; two relay batches overlap while PostgreSQL holds row locks, the second skips the locked rows, and the first eventually publishes all events; processing the same event twice creates one risk assessment, one webhook delivery record, and one stable delivery job; and missing event/delivery queue jobs are restored from the outbox checkpoint and pending delivery rows with their correlation IDs and retry eligibility intact. Crash-window, lock-overlap, and queue recovery tests use deterministic synchronization and real PostgreSQL/Redis.

The integration command without `TEST_DATABASE_URL` was verified to fail closed with a clear error. Using the development `DATABASE_URL` as `TEST_DATABASE_URL` was rejected before connection. The test Redis guard rejects a target matching development Redis. A run with a placeholder PostgreSQL URL missing its password failed authentication; final test runs used valid isolated URLs and passed. Manual verification also covered transfer posting and retries, a concurrent overspend attempt, posted-entry immutability, both matched and mismatched reconciliation, and risk review creation/resolution.

The webhook reliability integration tests use real BullMQ workers backed by the isolated Redis service, PostgreSQL delivery rows, and local HTTP receivers. They verify: HTTP 200 persists `DELIVERED`, one attempt, and status 200; the transmitted JSON is signed with HMAC-SHA256 over its exact raw bytes and carries the event ID/signature headers; HTTP 500 records a pending retry, status, error, and the configured database retry time, then a later HTTP 200 succeeds; receiver unavailability records an unsuccessful attempt and future retry without marking delivery successful; repeated HTTP 503 responses end in `FAILED` after eight attempts with final error/status preserved; and invoking the processor again after success sends no second request and keeps one delivery row. The tests use short test-only BullMQ backoff delays to advance retries deterministically while leaving the production attempt policy and PostgreSQL retry-time calculation unchanged.

The security/operations integration checks verify: requests without a valid operator token cannot create transfer idempotency records; operator credentials cannot access reviewer operations, while reviewer credentials can; risk-review audit identity comes from server configuration even if the request supplies a different name; malformed and over-100-KB JSON receives JSON errors; Helmet headers are present while cross-origin access remains disabled; webhook registration rejects a private IP destination without writing a row; registration rate limiting returns HTTP 429; valid request IDs are returned while invalid ones are replaced; liveness and readiness are distinct and do not disclose dependencies; and the protected metrics response includes HTTP, database, backlog, delivery, review, and queue data. Unit tests also verify private IP/HTTP destination rejection and that 3xx responses are not followed. The migration and webhook delivery integration test verify encrypted-at-rest secrets can still be used for valid signatures.

## Current limitations and next backend work

- Outbox recovery and relay concurrency are covered with real PostgreSQL/Redis, though the crash window is simulated at the enqueue/update boundary rather than by killing an OS process. Duplicate downstream and webhook processing are tested by invoking their handlers again; concurrent duplicate HTTP sends and BullMQ crash redelivery are not tested. Webhook network failure, retry recovery, and eight-attempt exhaustion are covered; retry timing under production-scale load and concurrent processing of one pending delivery remain untested. Integration tests require dedicated `TEST_DATABASE_URL` and `TEST_REDIS_URL` targets and a migrated test schema.
- E2E lifecycle, API restart, outbox recovery, webhook delivery recovery, duplicate processing, and shutdown completion were verified with a fresh isolated E2E database/Redis. The E2E recovery was simulated by removing queue jobs from the isolated Redis while leaving PostgreSQL authoritative; a full Redis server/data loss restore and PostgreSQL restore were not tested. Earlier pending work in the preexisting integration database was not used by this E2E run.
- API authentication uses two shared, environment-configured bearer tokens rather than individual user identities, token expiry, or automated rotation. Rate limits are in-memory per process and do not coordinate across replicas. The SSRF guard checks resolved addresses and pins a selected address, but deployment network egress rules should still prevent access to internal services. Encryption-key rotation is manual; losing the configured key prevents webhook delivery until the key is restored. TLS termination and production Redis authentication/network isolation must be configured by the deployment environment.
- Metrics request counters are process-local and reset on restart; deploy one scrape per process or an external collector to retain and aggregate them. A custom-format development database backup was created and its archive listing verified before migration, but a restore has not been tested. Backup cadence, off-site retention, Redis volume archive/restore, and terminal queue repair remain operator procedures. The recovery integration test verifies missing jobs are recreated from PostgreSQL; it does not simulate a full Redis volume loss or test a production restore.
- Reconciliation imports are simulated and do not connect to a payment provider or settlement file format.
- Risk rules and thresholds are illustrative, INR-oriented heuristics; this is not an AI/ML fraud model and does not automatically block transfers.
- Shared bearer tokens are a simple project-level access control, not per-user identity management. Add token rotation and user-specific credentials if the project grows. Configure allowed CORS origins if a browser frontend is hosted separately.
- Add distributed tracing, automated backup scheduling/retention, TLS termination, and production Redis authentication/network isolation before deployment beyond a trusted local environment.
- The React dashboard has not started. It should begin only after the backend work is accepted as complete.

## Git and secrets

Keep `.env` variants, database credentials, webhook secrets, and production keys out of Git. `backend/.env`, `backend/.env.*` (except a future `.env.example`), `backend/backups/`, `backend/dist`, and `backend/node_modules` are ignored; the Docker build context also excludes environment files and backups. The secret scan found no credential patterns in the remaining repository files. `README_structure.md` is an outdated blueprint and is ignored by the corrected root ignore rule. The backend source, tests, migrations 002–016, Docker files, and package manifests/lockfile are included as implementation files. The blueprint remains excluded until it is updated or intentionally replaced.
