# DurableFlow

DurableFlow is a learning project for a durable job and workflow execution system. The current slice provides a job API and a simple worker for `demo.add`, `demo.sleep`, and `demo.flaky`. PostgreSQL stores jobs, attempts, and ordered events.

## Prerequisites

- Node.js LTS (22 or newer) and npm
- Docker with the Compose plugin and a running Docker engine

## Start the database and apply migrations

```sh
cp .env.example .env
docker compose up -d db
npm install
npm run db:migrate
npm run typecheck
```

PostgreSQL listens only on `127.0.0.1:5432`. The credentials in `.env.example` are for local development only. Compose stores database data in the `postgres_data` volume, so restarting the container does not erase it. Changing database credentials in `.env` after the volume is initialized does not change existing PostgreSQL credentials.

## How migrations work

SQL files in `packages/database/migrations` run in filename order. The runner records each applied file and its SHA-256 checksum in `schema_migrations`. Each file and its record commit in one transaction. If a file fails, its changes roll back. A PostgreSQL advisory lock prevents simultaneous runners from applying the same migration. Never edit an applied migration; add a new one instead. The runner detects edits and stops.

The first migration runs `SELECT 1` to verify the migration path. The second creates the job, attempt, and event tables. The third creates the restricted application role and grants its permissions. The migration runner also configures that role's password from `APP_DATABASE_URL`.

`DATABASE_URL` is the database owner connection for migrations and test setup. `APP_DATABASE_URL` is the separate `durableflow_app` connection used by the API and worker. Keep both credentials local and out of version control. Existing setups should add `APP_DATABASE_URL` from `.env.example` to their `.env`, then run `npm run db:migrate` before restarting the API and worker. The URLs must refer to the same host, port, and database.

The application role can read and insert job events, but PostgreSQL denies it permission to update, delete, or truncate them. It can read, insert, and update jobs and attempts. The owner retains administrative control, so this protects history from the application role, not from a database administrator. The application startup checks that its connection cannot modify event history or create schema objects. This is a local-development setup, not a complete production security model.

## Job creation and event ordering

`packages/database/src/jobs.ts` creates a pending job and its `job.created` event in one transaction. An event gets its sequence number by updating the job's counter. PostgreSQL holds a row lock until the transaction ends, so concurrent event writers for the same job take turns. Rolling back restores the counter along with the event. Call the event helper only inside a transaction, and commit each job state change with its event.

Run the real-PostgreSQL integration tests after starting the database:

```sh
npm run test:integration
```

The tests create and remove isolated schemas. They cover job creation, rollback, event ordering, lease renewal, stale claims, worker-crash recovery, and concurrent processing by three worker processes. The concurrency test checks six jobs, observes three distinct active workers, and checks each job has one successful attempt. The crash test manually expires the lease to avoid a five-minute wait. The database user needs permission to create schemas.

## Submit a job

After starting PostgreSQL and applying migrations, start the API in a separate terminal:

```sh
npm run dev:api
```

The API listens only on `127.0.0.1:4000`. In another terminal, submit a job:

```sh
curl -i -X POST http://127.0.0.1:4000/api/v1/jobs \
  -H 'Content-Type: application/json' \
  -d '{"jobType":"demo.add","payload":{"a":2,"b":3}}'
```

A successful request returns HTTP 201 and a job ID with status `pending`. The other accepted type is `demo.sleep`, with a payload such as `{"durationMs":1000}` (0–60,000 milliseconds). Both accept an optional integer `maxAttempts` from 1 to 100. Unknown types and invalid payloads return HTTP 400. Requests are limited to 64 KiB. An optional `Idempotency-Key` header prevents duplicate submissions as described below. The API has no authentication and is for local development only.

## Submission idempotency

Supply an `Idempotency-Key` header when retrying a submission should refer to the same job:

```sh
curl -i -X POST http://127.0.0.1:4000/api/v1/jobs \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: example-run-1' \
  -d '{"jobType":"demo.add","payload":{"a":2,"b":3}}'
```

The first request returns HTTP 201. A matching request using the same key returns HTTP 200 with the same job ID and its current status. Reusing the key with a different job type, payload, or `maxAttempts` returns HTTP 409. Object key order does not affect comparison, and omitting `maxAttempts` is equivalent to setting it to the default of 3. The key is scoped to the local namespace, is case-sensitive, and must contain 1–200 visible ASCII characters without commas or spaces. Requests without a key create a new job each time. Use a fresh key for an intentional new run.

The key remains associated with its job; there is no key expiry in this slice. The comparison relies on `job_type`, `payload`, and `max_attempts` remaining unchanged after submission. Future features that edit those fields must preserve the original request separately. Submission idempotency does not prevent a retried worker attempt from repeating external side effects.

A new submission creates a real database record, including when using the examples above. To process jobs, start one worker in a separate terminal:

```sh
npm run dev:worker
```

The worker polls for pending `demo.add`, `demo.sleep`, and `demo.flaky` jobs, creates an attempt, executes the handler, and records the result and events. It also processes existing pending jobs of these types. A non-finite sum or invalid stored payload fails without a retry.

To observe a temporary failure and retry, submit `{"jobType":"demo.flaky","payload":{"failAttempts":1},"maxAttempts":3}`. The handler intentionally fails its first attempt and succeeds on its second. Inspect the event history to see `attempt.failed` and `job.retry_scheduled` before the next attempt. Set `failAttempts` to 3 with `maxAttempts` set to 2 to see the job exhaust its attempts.

A retryable failure or expired lease sets `run_at` in the future: 1 second after attempt 1, 2 seconds after attempt 2, 4 seconds after attempt 3, doubling up to 30 seconds. Workers only claim the retry once it is due, and polling can add a small delay. The current fixed schedule has no random jitter, so simultaneous failures may retry together. A non-retryable failure ends the job immediately.

### Manually retry a failed job

The job detail page can request one additional attempt for a failed job. A confirmation warns that an earlier attempt may have performed external actions, which can be repeated. Each manual retry adds exactly one attempt, even if the job failed before using its original automatic retry budget. If that attempt fails or its lease expires, the job fails again; another manual retry requires another explicit request. The job ID and previous attempts and events remain unchanged.

The API accepts `POST /api/v1/jobs/JOB_ID/retry` with JSON `{ "expectedAttempt": 1 }`, using the last attempt number the user observed. The request returns 202 when accepted, 404 for a missing job, or 409 if the job is no longer failed or its attempt number has changed. Concurrent or delayed requests for the same failed attempt cannot schedule a second retry. A `job.manual_retry_requested` event and the transition back to pending commit together. The original `maxAttempts` stays unchanged for submission idempotency; `attemptLimit` reports the current effective limit, including an authorized manual attempt.

To observe a running job, submit `{"jobType":"demo.sleep","payload":{"durationMs":10000}}`. Fetch its job ID while it waits; the status should be `running`. After it finishes, the status is `succeeded` and the result contains `{"durationMs":10000}`. The worker processes one job at a time, so other jobs wait while it sleeps.

The current worker is a learning slice. It gives each attempt a five-minute lease and renews that lease every 30 seconds while the handler runs. If the worker loses its claim or cannot renew it, the sleep handler is interrupted and the worker does not save its result. Other handlers must cooperate with cancellation; a lease cannot stop arbitrary external work.

Between jobs, each worker checks for one expired lease and recovers it. Recovery marks the attempt expired and either schedules a retry with backoff or fails the job when `maxAttempts` is exhausted. If all workers are stopped, recovery waits for one to start. A busy worker checks again only after its current handler ends. Jobs already running with expired leases can therefore be recovered when a worker starts. A retry can repeat external side effects; handlers must use appropriate idempotency protections. Database unavailability or a blocked event loop can prevent heartbeats and delay recovery.

This is not a complete distributed execution guarantee: retry delays have no jitter yet, failure handling is limited, and broader multi-worker and crash scenarios need more testing. The concurrency test is a correctness check, not a throughput benchmark. Heartbeats are not written as history events.

## List jobs

```sh
curl 'http://127.0.0.1:4000/api/v1/jobs?status=pending&type=demo.add&limit=20'
```

The list returns `{ "jobs": [...], "nextCursor": "...", "hasMore": true }` in descending creation order, with ID as a tie-breaker. It contains summary fields, including attempts, the latest attempt's worker, and duration; it does not contain payloads or lease tokens. `status` and `type` are optional; `limit` defaults to 20 and accepts 1–100. Supply the returned cursor as `after` with the same filters to read the next page. The final page has `nextCursor: null`. Invalid inputs or a cursor used with different filters return HTTP 400.

The cursor keeps the full PostgreSQL timestamp precision. Pages are not a frozen snapshot: newly created jobs that sort before the cursor appear on a fresh first page, and jobs can enter or leave a status-filtered list as their status changes.

To inspect a job, replace `JOB_ID` with the ID returned by the submission:

```sh
curl http://127.0.0.1:4000/api/v1/jobs/JOB_ID
curl 'http://127.0.0.1:4000/api/v1/jobs/JOB_ID/attempts?after=0&limit=20'
curl 'http://127.0.0.1:4000/api/v1/jobs/JOB_ID/events?after=0&limit=20'
```

The attempts endpoint returns each attempt's worker, status, timestamps, duration, and error, ordered by attempt number. It returns `attempts`, `nextCursor`, and `hasMore`. Pass `nextCursor` as `after` to fetch the next page. `limit` defaults to 100 and accepts 1–100; duration in milliseconds is a decimal string or `null` for a running attempt. Lease tokens are not exposed.

The events endpoint returns `events`, `nextCursor`, and `hasMore`, ordered by per-job sequence number. Pass `nextCursor` as `after` to fetch the next page. Sequence numbers and cursors are decimal strings to preserve PostgreSQL BIGINT precision. The default page size is 100, and the maximum is 100. Invalid IDs or pagination values return HTTP 400; missing jobs return HTTP 404. These endpoints read the `local` namespace only; this is not multi-tenant security.


## Stream a job's events

Start the API, then open a stream for an existing job in another terminal:

```sh
curl -N 'http://127.0.0.1:4000/api/v1/jobs/JOB_ID/events/stream?after=0'
```

The response uses Server-Sent Events (SSE). Each event has an `id` equal to the job's sequence number and a `data` field containing its JSON representation. `after` is an exclusive per-job sequence cursor and defaults to 0. On reconnect, `Last-Event-ID` takes precedence over `after`, allowing a browser's EventSource to resume from its last delivered event. Clients should apply events idempotently by sequence number; receiving an event on a connection is not the same as persisting it in the UI.

The API first queries durable history in pages of up to 100 events, then checks PostgreSQL once per second for newer events. Comments keep idle connections active; polling can introduce a small delay. If the connection breaks, the client must reconnect. The stream ends on database errors, server shutdown, or sustained backpressure; a reconnect can query durable history again. Each open stream polls independently, so this simple implementation has not been tested at high connection counts. The API is local-only and has no authentication.

## Dashboard

Start PostgreSQL, apply migrations, and start the API as described above. In another terminal, run:

```sh
npm run dev:dashboard
```

Open http://127.0.0.1:3000/jobs. The job list supports filters, pagination, and manual refresh. Select a job to see its details, attempt summaries, and live event timeline. Start the worker in another terminal to process pending jobs; it also processes existing pending jobs.

Use **Create job** to submit a demo task. If a request fails before the dashboard can confirm its result, retry with the same inputs on the same form: it reuses the submission's idempotency key. The key is kept in memory, so leaving or reloading the form loses it; a later submission may create another job.

The dashboard loads saved events first, then opens an SSE connection. If the connection breaks, it reads saved events after the last sequence number it applied before reconnecting. The dashboard sends API requests through Next.js to the local Fastify server on port 4000. Set `DURABLEFLOW_API_ORIGIN` when starting the dashboard if the API uses a different origin. This is a local development interface, without authentication.

Run the dashboard recovery test with `node --import tsx --test apps/dashboard/test/*.test.ts`. It uses simulated API responses and stream events to check the dashboard client's reconnection and attempt refresh logic; it does not launch a browser.

Run the API integration tests with PostgreSQL running:

```sh
npm run test:api
```

Run the worker integration tests with PostgreSQL running:

```sh
npm run test:worker
```

The permissions tests also verify event inserts and reads, denied updates and deletes, and a complete job using the restricted application role.

## Continuous integration

GitHub Actions runs checks on pushes and pull requests. It creates a fresh PostgreSQL service, installs dependencies with `npm ci`, applies migrations, then runs the type check, the dashboard recovery test, and all three backend test suites. The database credentials in the workflow are only for its temporary test service. The database tests use isolated schemas.

## Troubleshooting

- If Docker cannot connect to its daemon, start Docker Desktop and wait for it to finish starting.
- If port 5432 is in use, stop the other local PostgreSQL service or choose a different host port in `compose.yaml` and update `DATABASE_URL` to match.
- If startup reports that `APP_DATABASE_URL` is missing, add it from `.env.example` to `.env`, run `npm run db:migrate`, and restart the API and worker. Existing processes must be restarted to use the new role.
- If migration 003 reports that `durableflow_app` already exists, PostgreSQL roles are shared across databases in the same server. The migration deliberately refuses to change an existing role; inspect it before choosing how to proceed.
- If the database is still starting, check `docker compose ps` and `docker compose logs db`, then retry the migration.
- If authentication fails after changing `.env`, restore the original credentials or deliberately recreate the local database volume. Removing the volume deletes all local database data.
