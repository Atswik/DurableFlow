import { randomUUID } from "node:crypto";
import type { Pool, PoolClient } from "pg";

export type CreateJobInput = {
  jobType: string;
  payload: Record<string, unknown>;
  maxAttempts?: number;
};

type JobEvent =
  | { type: "job.created"; details: { jobType: string; maxAttempts: number } }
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
    [jobId, sequence, event.type, event.type === "job.created" ? "api" : "recoveryId" in event ? "recovery" : "worker",
      event.type === "job.created" ? null : "recoveryId" in event ? event.recoveryId : event.workerId,
      "attemptId" in event ? event.attemptId : null,
      event.type === "job.created" ? "Job created" : event.type.replace(".", " "), JSON.stringify(event.details)],
  );
  return sequence;
}

export async function createJob(pool: Pool, input: CreateJobInput): Promise<{ id: string; status: "pending" }> {
  const id = randomUUID();
  const maxAttempts = input.maxAttempts ?? 3;
  const client = await pool.connect();
  try {
    await client.query("BEGIN");
    await client.query(
      `INSERT INTO jobs (id, job_type, payload, status, max_attempts)
       VALUES ($1, $2, $3::jsonb, 'pending', $4)`,
      [id, input.jobType, JSON.stringify(input.payload), maxAttempts],
    );
    await appendJobEvent(client, id, {
      type: "job.created",
      details: { jobType: input.jobType, maxAttempts },
    });
    await client.query("COMMIT");
    return { id, status: "pending" };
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
            j.max_attempts AS "maxAttempts", j.attempts_started AS "attemptsStarted", j.run_at AS "runAt",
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
