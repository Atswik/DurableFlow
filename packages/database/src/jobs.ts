import { randomUUID } from "node:crypto";
import type { Pool, PoolClient } from "pg";

export type CreateJobInput = {
  jobType: string;
  payload: Record<string, unknown>;
  maxAttempts?: number;
  idempotencyKey?: string;
};

export class IdempotencyConflictError extends Error {
  constructor() { super("Idempotency key was already used for a different job request"); }
}

type JobEvent =
  | { type: "job.created"; details: { jobType: string; maxAttempts: number } }
  | { type: "job.manual_retry_requested"; details: { previousAttemptNo: number; nextAttemptNo: number } }
  | { type: "attempt.started"; attemptId: string; workerId: string; details: { attemptNo: number } }
  | { type: "attempt.succeeded"; attemptId: string; workerId: string; details: { attemptNo: number } }
  | { type: "job.succeeded"; attemptId: string; workerId: string; details: { attemptNo: number } }
  | { type: "attempt.failed"; attemptId: string; workerId: string; details: { code: string; retryable: boolean } }
  | { type: "job.failed"; attemptId: string; workerId: string; details: { reason: string } }
  | { type: "attempt.lease_expired"; attemptId: string; recoveryId: string; details: { previousWorkerId: string } }
  | { type: "job.retry_scheduled"; workerId: string; details: { nextAttemptNo: number; runAt: string; backoffMs: number } }
  | { type: "job.retry_scheduled"; recoveryId: string; details: { nextAttemptNo: number; runAt: string; backoffMs: number } }
  | { type: "job.failed"; attemptId: string; recoveryId: string; details: { reason: string } };

/** Caller must hold an open transaction and commit the job change with its event. */
export async function appendJobEvent(client: PoolClient, jobId: string, event: JobEvent): Promise<string> {
  // UPDATE locks the job row until commit/rollback, serializing this job's events.
  // If the insert fails, rolling back also restores the counter.
  const counter = await client.query<{ sequence_no: string }>(
    `UPDATE jobs SET next_event_seq = next_event_seq + 1
     WHERE id = $1 RETURNING next_event_seq - 1 AS sequence_no`,
    [jobId],
  );
  if (!counter.rows[0]) throw new Error(`Job not found: ${jobId}`);
  const sequence = counter.rows[0].sequence_no;
  await client.query(
    `INSERT INTO job_events (job_id, sequence_no, event_type, actor_type, actor_id, attempt_id, message, details)
     VALUES ($1, $2, $3, $4, $5, $6, $7, $8::jsonb)`,
    [jobId, sequence, event.type, event.type === "job.created" ? "api" : event.type === "job.manual_retry_requested" ? "user" : "recoveryId" in event ? "recovery" : "worker",
      event.type === "job.created" || event.type === "job.manual_retry_requested" ? null : "recoveryId" in event ? event.recoveryId : event.workerId,
      "attemptId" in event ? event.attemptId : null,
      event.type === "job.created" ? "Job created" : event.type.replace(".", " "), JSON.stringify(event.details)],
  );
  return sequence;
}

/** Retry exactly the failed attempt the user saw, once, without changing submission fields. */
export async function requestManualRetry(pool: Pool, jobId: string, expectedAttempt: number): Promise<"accepted" | "missing" | "conflict"> {
  const client = await pool.connect();
  try {
    await client.query("BEGIN");
    const selected = await client.query<{ status: string; attempts_started: number }>(
      "SELECT status, attempts_started FROM jobs WHERE id = $1 AND tenant_id = 'local' FOR UPDATE", [jobId]);
    const job = selected.rows[0];
    if (!job) { await client.query("ROLLBACK"); return "missing"; }
    if (job.status !== "failed" || job.attempts_started !== expectedAttempt || expectedAttempt >= 2147483647) {
      await client.query("ROLLBACK"); return "conflict";
    }
    await client.query(`UPDATE jobs SET status = 'pending', manual_attempt_limit = $2,
      run_at = clock_timestamp(), finished_at = NULL, result = NULL, updated_at = now()
      WHERE id = $1`, [jobId, expectedAttempt + 1]);
    await appendJobEvent(client, jobId, { type: "job.manual_retry_requested", details: { previousAttemptNo: expectedAttempt, nextAttemptNo: expectedAttempt + 1 } });
    await client.query("COMMIT");
    return "accepted";
  } catch (error) { await client.query("ROLLBACK"); throw error; }
  finally { client.release(); }
}

export async function createJob(pool: Pool, input: CreateJobInput): Promise<{ id: string; status: string; created: boolean }> {
  const id = randomUUID();
  const maxAttempts = input.maxAttempts ?? 3;
  const payload = JSON.stringify(input.payload);
  const client = await pool.connect();
  try {
    await client.query("BEGIN");
    // PostgreSQL's unique index resolves competing submissions, even across API processes.
    const inserted = await client.query<{ id: string; status: string }>(
      `INSERT INTO jobs (id, job_type, payload, status, max_attempts, idempotency_key)
       VALUES ($1, $2, $3::jsonb, 'pending', $4, $5)
       ON CONFLICT (tenant_id, idempotency_key) WHERE idempotency_key IS NOT NULL DO NOTHING
       RETURNING id, status`,
      [id, input.jobType, payload, maxAttempts, input.idempotencyKey ?? null],
    );
    if (!inserted.rowCount) {
      // A separate statement gets a fresh READ COMMITTED snapshot after a competing insert commits.
      // job_type, payload, and max_attempts are the original submission fields and must remain immutable.
      const existing = await client.query<{ id: string; status: string; matches: boolean }>(
        `SELECT id, status, (job_type = $2 AND payload = $3::jsonb AND max_attempts = $4) AS matches
         FROM jobs WHERE tenant_id = 'local' AND idempotency_key = $1`,
        [input.idempotencyKey, input.jobType, payload, maxAttempts],
      );
      if (!existing.rows[0]) throw new Error("Idempotent job disappeared during submission");
      if (!existing.rows[0].matches) throw new IdempotencyConflictError();
      await client.query("COMMIT");
      return { id: existing.rows[0].id, status: existing.rows[0].status, created: false };
    }
    await appendJobEvent(client, id, {
      type: "job.created",
      details: { jobType: input.jobType, maxAttempts },
    });
    await client.query("COMMIT");
    return { id, status: inserted.rows[0].status, created: true };
  } catch (error) {
    await client.query("ROLLBACK");
    throw error;
  } finally {
    client.release();
  }
}

// All queries are scoped to the local namespace used by createJob.
export async function getJob(pool: Pool, jobId: string) {
  const result = await pool.query(
    `SELECT j.id, j.job_type AS "jobType", j.payload, j.result, j.status,
            j.max_attempts AS "maxAttempts", COALESCE(j.manual_attempt_limit, j.max_attempts) AS "attemptLimit", j.attempts_started AS "attemptsStarted", j.run_at AS "runAt",
            j.created_at AS "createdAt", j.updated_at AS "updatedAt",
            j.started_at AS "startedAt", j.finished_at AS "finishedAt",
            CASE WHEN a.id IS NULL THEN NULL ELSE jsonb_build_object(
              'id', a.id, 'attemptNo', a.attempt_no, 'status', a.status,
              'workerId', a.worker_id, 'startedAt', a.started_at, 'endedAt', a.ended_at
            ) END AS "currentAttempt"
     FROM jobs j LEFT JOIN job_attempts a ON a.job_id = j.id AND a.id = j.current_attempt_id
     WHERE j.id = $1 AND j.tenant_id = 'local'`,
    [jobId],
  );
  return result.rows[0] ?? null;
}

export async function getJobAttempts(pool: Pool, jobId: string, after: number, limit: number) {
  // One snapshot distinguishes a missing job from an existing job with no attempts.
  const result = await pool.query(`SELECT a.id, a.job_id AS "jobId", a.attempt_no AS "attemptNo",
      a.worker_id AS "workerId", a.status, a.started_at AS "startedAt", a.ended_at AS "endedAt",
      a.duration_ms::text AS "durationMs", a.error_code AS "errorCode", a.error_message AS "errorMessage"
    FROM jobs j LEFT JOIN LATERAL (
      SELECT id, job_id, attempt_no, worker_id, status, started_at, ended_at, duration_ms, error_code, error_message
      FROM job_attempts WHERE job_id = j.id AND attempt_no > $2
      ORDER BY attempt_no LIMIT $3
    ) a ON true WHERE j.id = $1 AND j.tenant_id = 'local' ORDER BY a.attempt_no`, [jobId, after, limit + 1]);
  if (result.rowCount === 0) return null;
  const rows = result.rows.filter((row) => row.id !== null);
  const attempts = rows.slice(0, limit);
  return { attempts, nextCursor: attempts.length ? attempts[attempts.length - 1].attemptNo : after, hasMore: rows.length > limit };
}

export async function getJobEvents(pool: Pool, jobId: string, after: string, limit: number) {
  // A single query distinguishes a missing job from an empty page in one snapshot.
  const result = await pool.query(
    `SELECT e.id::text, e.job_id AS "jobId", e.sequence_no::text AS "sequenceNo",
            e.attempt_id AS "attemptId", e.event_type AS type,
            e.actor_type AS "actorType", e.actor_id AS "actorId", e.message,
            e.details, e.occurred_at AS "occurredAt", e.schema_version AS "schemaVersion"
     FROM jobs j
     LEFT JOIN LATERAL (
       SELECT * FROM job_events WHERE job_id = j.id AND sequence_no > $2::bigint
       ORDER BY sequence_no ASC LIMIT $3
     ) e ON true
     WHERE j.id = $1 AND j.tenant_id = 'local'
     ORDER BY e.sequence_no ASC`,
    [jobId, after, limit + 1],
  );
  if (result.rowCount === 0) return null;
  const rows = result.rows.filter((row) => row.id !== null);
  const hasMore = rows.length > limit;
  const events = rows.slice(0, limit).map(({ actorType, actorId, ...row }) => ({
    ...row, actor: { type: actorType, id: actorId },
  }));
  return { events, nextCursor: events.length ? events[events.length - 1].sequenceNo : after, hasMore };
}

export type JobListOptions = {
  status?: string;
  type?: string;
  after?: { createdAt: string; id: string };
  limit: number;
};

export async function listJobs(pool: Pool, options: JobListOptions) {
  const result = await pool.query(`SELECT j.id, j.job_type AS "jobType", j.status,
      j.created_at AS "createdAt", j.started_at AS "startedAt", j.finished_at AS "finishedAt",
      j.attempts_started AS "attemptsStarted", j.max_attempts AS "maxAttempts", COALESCE(j.manual_attempt_limit, j.max_attempts) AS "attemptLimit",
      a.worker_id AS "workerId",
      CASE WHEN j.started_at IS NULL THEN NULL ELSE
        GREATEST(0, floor(extract(epoch FROM (COALESCE(j.finished_at, clock_timestamp()) - j.started_at)) * 1000))::double precision
      END AS "durationMs",
      to_char(j.created_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"') AS "cursorCreatedAt"
    FROM jobs j LEFT JOIN job_attempts a ON a.job_id = j.id AND a.id = j.current_attempt_id
    WHERE j.tenant_id = 'local'
      AND ($1::text IS NULL OR j.status = $1)
      AND ($2::text IS NULL OR j.job_type = $2)
      AND ($3::timestamptz IS NULL OR (j.created_at, j.id) < ($3::timestamptz, $4::uuid))
    ORDER BY j.created_at DESC, j.id DESC LIMIT $5`,
    [options.status ?? null, options.type ?? null, options.after?.createdAt ?? null, options.after?.id ?? null, options.limit + 1]);
  const hasMore = result.rows.length > options.limit;
  const page = result.rows.slice(0, options.limit);
  const last = page.at(-1);
  return {
    jobs: page.map(({ cursorCreatedAt: _cursor, ...job }) => job),
    nextPosition: hasMore && last ? { createdAt: last.cursorCreatedAt as string, id: last.id as string } : null,
    hasMore,
  };
}
