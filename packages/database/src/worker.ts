import { randomUUID } from "node:crypto";
import type { Pool } from "pg";
import { appendJobEvent } from "./jobs.js";

export type Claim = { id: string; attemptId: string; token: string; workerId: string; attemptNo: number; jobType: "demo.add" | "demo.sleep" | "demo.flaky"; payload: unknown };

export async function claimJob(pool: Pool, workerId: string, leaseMs = 300_000): Promise<Claim | null> {
  if (!Number.isSafeInteger(leaseMs) || leaseMs <= 0) throw new Error("leaseMs must be a positive integer");
  const client = await pool.connect();
  try {
    await client.query("BEGIN");
    // Lock only while assigning the attempt; never hold a transaction while executing a handler.
    const selected = await client.query<{ id: string; job_type: "demo.add" | "demo.sleep" | "demo.flaky"; payload: unknown; attempts_started: number }>(
      `SELECT id, job_type, payload, attempts_started FROM jobs
       WHERE tenant_id = 'local' AND job_type IN ('demo.add', 'demo.sleep', 'demo.flaky') AND status IN ('pending', 'retry_wait') AND attempts_started < COALESCE(manual_attempt_limit, max_attempts) AND run_at <= now()
       ORDER BY priority DESC, run_at, created_at, id FOR UPDATE SKIP LOCKED LIMIT 1`,
    );
    const job = selected.rows[0];
    if (!job) { await client.query("COMMIT"); return null; }
    const attemptId = randomUUID();
    const token = randomUUID();
    const attemptNo = job.attempts_started + 1;
    await client.query(`INSERT INTO job_attempts (id, job_id, attempt_no, worker_id, lease_token, status)
      VALUES ($1, $2, $3, $4, $5, 'running')`, [attemptId, job.id, attemptNo, workerId, token]);
    await client.query(`UPDATE jobs SET status = 'running', attempts_started = $2, current_attempt_id = $3,
      worker_id = $4, lease_token = $5, lease_expires_at = clock_timestamp() + $6 * interval '1 millisecond',
      started_at = COALESCE(started_at, now()), updated_at = now() WHERE id = $1`,
      [job.id, attemptNo, attemptId, workerId, token, leaseMs]);
    await appendJobEvent(client, job.id, { type: "attempt.started", attemptId, workerId, details: { attemptNo } });
    await client.query("COMMIT");
    return { id: job.id, attemptId, token, workerId, attemptNo, jobType: job.job_type, payload: job.payload };
  } catch (error) {
    await client.query("ROLLBACK");
    throw error;
  } finally { client.release(); }
}

/** Extend only a current, unexpired claim; never revive an expired lease. */
export async function renewLease(pool: Pool, claim: Claim, leaseMs = 300_000): Promise<boolean> {
  if (!Number.isSafeInteger(leaseMs) || leaseMs <= 0) throw new Error("leaseMs must be a positive integer");
  const client = await pool.connect();
  try {
    await client.query("BEGIN");
    // Check the clock only after acquiring the lock, even if another transaction delayed us.
    await client.query("SELECT id FROM jobs WHERE id = $1 FOR UPDATE", [claim.id]);
    const updated = await client.query(`UPDATE jobs
      SET lease_expires_at = clock_timestamp() + $4 * interval '1 millisecond', updated_at = now()
      WHERE id = $1 AND status = 'running' AND current_attempt_id = $2 AND lease_token = $3
        AND lease_expires_at > clock_timestamp() RETURNING id`,
      [claim.id, claim.attemptId, claim.token, leaseMs]);
    await client.query("COMMIT");
    return updated.rowCount === 1;
  } catch (error) {
    await client.query("ROLLBACK");
    throw error;
  } finally { client.release(); }
}

// Deterministic exponential backoff. No jitter yet; simultaneous failures may retry together.
export function retryDelayMs(attemptNo: number): number {
  if (!Number.isSafeInteger(attemptNo) || attemptNo < 1) throw new Error("attemptNo must be a positive integer");
  return Math.min(1000 * 2 ** Math.min(attemptNo - 1, 5), 30_000);
}

export async function finishJob(pool: Pool, claim: Claim, outcome: { result: Record<string, number> } | { error: string; code: string; retryable?: boolean }): Promise<boolean> {
  const client = await pool.connect();
  try {
    await client.query("BEGIN");
    // Acquire the row lock before checking expiry so a lock wait cannot revive a stale claim.
    await client.query("SELECT id FROM jobs WHERE id = $1 FOR UPDATE", [claim.id]);
    // Fence completion using the matching token and a lease valid at the update.
    const success = "result" in outcome;
    const result = success ? outcome.result : null;
    const retryable = !success && outcome.retryable === true;
    // Read the persisted attempt count and limit while holding the job lock.
    const current = await client.query<{ attempts_started: number; max_attempts: number }>(
      "SELECT attempts_started, COALESCE(manual_attempt_limit, max_attempts) AS max_attempts FROM jobs WHERE id = $1", [claim.id]);
    const retry = retryable && current.rows.length > 0 && current.rows[0].attempts_started < current.rows[0].max_attempts;
    const backoffMs = retry ? retryDelayMs(current.rows[0].attempts_started) : 0;
    const updated = await client.query<{ run_at: Date }>(`UPDATE jobs SET status = $4, result = $5::jsonb,
      last_error = $6::jsonb, finished_at = CASE WHEN $4 = 'retry_wait' THEN NULL ELSE now() END,
      run_at = CASE WHEN $4 = 'retry_wait' THEN clock_timestamp() + $7 * interval '1 millisecond' ELSE run_at END,
      updated_at = now(), worker_id = NULL, lease_token = NULL, lease_expires_at = NULL
      WHERE id = $1 AND status = 'running' AND current_attempt_id = $2
        AND lease_token = $3 AND lease_expires_at > clock_timestamp() RETURNING run_at`,
      [claim.id, claim.attemptId, claim.token, success ? 'succeeded' : retry ? 'retry_wait' : 'failed',
        JSON.stringify(result), success ? null : JSON.stringify({ code: outcome.code, message: outcome.error }), backoffMs]);
    if (!updated.rowCount) { await client.query("ROLLBACK"); return false; }
    await client.query(`UPDATE job_attempts SET status = $2, ended_at = now(),
      duration_ms = GREATEST(0, floor(extract(epoch FROM (clock_timestamp() - started_at)) * 1000))::bigint,
      result_summary = $3::jsonb, error_code = $4, error_message = $5 WHERE id = $1`,
      [claim.attemptId, success ? 'succeeded' : 'failed', JSON.stringify(result), success ? null : outcome.code, success ? null : outcome.error]);
    if (success) {
      await appendJobEvent(client, claim.id, { type: 'attempt.succeeded', attemptId: claim.attemptId, workerId: claim.workerId, details: { attemptNo: claim.attemptNo } });
      await appendJobEvent(client, claim.id, { type: 'job.succeeded', attemptId: claim.attemptId, workerId: claim.workerId, details: { attemptNo: claim.attemptNo } });
    } else {
      await appendJobEvent(client, claim.id, { type: 'attempt.failed', attemptId: claim.attemptId, workerId: claim.workerId, details: { code: outcome.code, retryable } });
      if (retry) {
        await appendJobEvent(client, claim.id, { type: 'job.retry_scheduled', workerId: claim.workerId,
          details: { nextAttemptNo: current.rows[0].attempts_started + 1, runAt: updated.rows[0].run_at.toISOString(), backoffMs } });
      } else {
        await appendJobEvent(client, claim.id, { type: 'job.failed', attemptId: claim.attemptId, workerId: claim.workerId,
          details: { reason: retryable ? 'attempts_exhausted' : 'non_retryable' } });
      }
    }
    await client.query("COMMIT");
    return true;
  } catch (error) {
    await client.query("ROLLBACK");
    throw error;
  } finally { client.release(); }
}

/** Recover at most one expired job. */
export async function recoverExpiredJob(pool: Pool, recoveryId: string): Promise<string | null> {
  const client = await pool.connect();
  try {
    await client.query("BEGIN");
    // The job row serializes recovery with completion, renewal, and other recovery attempts.
    const selected = await client.query<{
      id: string; current_attempt_id: string; worker_id: string; lease_token: string;
      attempts_started: number; max_attempts: number;
    }>(`SELECT id, current_attempt_id, worker_id, lease_token, attempts_started, COALESCE(manual_attempt_limit, max_attempts) AS max_attempts
        FROM jobs WHERE tenant_id = 'local' AND status = 'running'
          AND lease_expires_at <= clock_timestamp()
        ORDER BY lease_expires_at, id FOR UPDATE SKIP LOCKED LIMIT 1`);
    const job = selected.rows[0];
    if (!job) { await client.query("COMMIT"); return null; }

    const attempt = await client.query(`UPDATE job_attempts SET status = 'expired', ended_at = now(),
      duration_ms = GREATEST(0, floor(extract(epoch FROM (clock_timestamp() - started_at)) * 1000))::bigint,
      error_code = 'LEASE_EXPIRED', error_message = 'Worker lease expired'
      WHERE id = $1 AND job_id = $2 AND status = 'running' AND lease_token = $3 RETURNING id`,
      [job.current_attempt_id, job.id, job.lease_token]);
    if (!attempt.rowCount) throw new Error(`Running attempt missing or inconsistent for job ${job.id}`);

    const retry = job.attempts_started < job.max_attempts;
    const backoffMs = retry ? retryDelayMs(job.attempts_started) : 0;
    const updated = await client.query<{ run_at: Date }>(`UPDATE jobs SET status = $2,
      run_at = CASE WHEN $2 = 'retry_wait' THEN clock_timestamp() + $3 * interval '1 millisecond' ELSE run_at END,
      finished_at = CASE WHEN $2 = 'failed' THEN now() ELSE NULL END,
      last_error = '{"code":"LEASE_EXPIRED","message":"Worker lease expired"}'::jsonb,
      worker_id = NULL, lease_token = NULL, lease_expires_at = NULL, updated_at = now()
      WHERE id = $1 RETURNING run_at`, [job.id, retry ? 'retry_wait' : 'failed', backoffMs]);
    await appendJobEvent(client, job.id, { type: 'attempt.lease_expired', attemptId: job.current_attempt_id,
      recoveryId, details: { previousWorkerId: job.worker_id } });
    if (retry) {
      await appendJobEvent(client, job.id, { type: 'job.retry_scheduled', recoveryId,
        details: { nextAttemptNo: job.attempts_started + 1, runAt: updated.rows[0].run_at.toISOString(), backoffMs } });
    } else {
      await appendJobEvent(client, job.id, { type: 'job.failed', attemptId: job.current_attempt_id,
        recoveryId, details: { reason: 'attempts_exhausted' } });
    }
    await client.query("COMMIT");
    return job.id;
  } catch (error) {
    await client.query("ROLLBACK");
    throw error;
  } finally { client.release(); }
}
