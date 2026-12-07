import assert from "node:assert/strict";
import { spawn, type ChildProcess } from "node:child_process";
import { setTimeout as delay } from "node:timers/promises";
import { randomUUID } from "node:crypto";
import { readFile } from "node:fs/promises";
import { after, before, test } from "node:test";
import { fileURLToPath } from "node:url";
import { config } from "dotenv";
import pg from "pg";
import { grantTestSchema } from "./role-fixture.js";
import { createJob, getJobEvents } from "../src/jobs.js";
import { claimJob, finishJob, recoverExpiredJob } from "../src/worker.js";

config({ path: fileURLToPath(new URL("../../../.env", import.meta.url)), quiet: true });
if (!process.env.DATABASE_URL) throw new Error("DATABASE_URL required");
const schema = `test_${randomUUID().replaceAll("-", "")}`;
const admin = new pg.Pool({ connectionString: process.env.DATABASE_URL });
const pool = new pg.Pool({ connectionString: process.env.DATABASE_URL, options: `-c search_path=${schema}` });
before(async () => {
  await admin.query(`CREATE SCHEMA "${schema}"`);
  await pool.query(await readFile(new URL("../migrations/002_create_job_tables.sql", import.meta.url), "utf8"));
  await pool.query(await readFile(new URL("../migrations/004_manual_retry.sql", import.meta.url), "utf8"));
  await grantTestSchema(admin, schema);
});
after(async () => {
  await pool.end();
  try { await admin.query(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`); } finally { await admin.end(); }
});

test("expired claim is retried once, old claimant is fenced, and the new attempt succeeds", async () => {
  const job = await createJob(pool, { jobType: "demo.add", payload: { a: 2, b: 3 }, maxAttempts: 2 });
  const first = await claimJob(pool, "worker-a");
  assert.ok(first);
  assert.equal(await recoverExpiredJob(pool, "recovery-a"), null); // An unexpired claim is untouched.
  await pool.query("UPDATE jobs SET lease_expires_at = clock_timestamp() - interval '1 second' WHERE id = $1", [job.id]);
  const recoveries = await Promise.all([recoverExpiredJob(pool, "recovery-a"), recoverExpiredJob(pool, "recovery-b")]);
  assert.equal(recoveries.filter((id) => id === job.id).length, 1);
  const recovered = await pool.query("SELECT status, attempts_started, worker_id, lease_token FROM jobs WHERE id = $1", [job.id]);
  assert.deepEqual(recovered.rows[0], { status: 'retry_wait', attempts_started: 1, worker_id: null, lease_token: null });
  const attempt = await pool.query("SELECT status, error_code FROM job_attempts WHERE id = $1", [first.attemptId]);
  assert.deepEqual(attempt.rows[0], { status: 'expired', error_code: 'LEASE_EXPIRED' });
  assert.equal(await finishJob(pool, first, { result: { sum: 5 } }), false);
  assert.equal(await claimJob(pool, "worker-b"), null); // The retry is not due yet.
  await pool.query("UPDATE jobs SET run_at = clock_timestamp() - interval '1 second' WHERE id = $1", [job.id]);
  const second = await claimJob(pool, "worker-b");
  assert.ok(second);
  assert.equal(second.attemptNo, 2);
  assert.notEqual(second.token, first.token);
  assert.equal(await finishJob(pool, first, { result: { sum: 5 } }), false);
  assert.equal(await finishJob(pool, second, { result: { sum: 5 } }), true);
  const events = await getJobEvents(pool, job.id, "0", 100);
  assert.ok(events);
  assert.deepEqual(events.events.map((e) => e.type), ["job.created", "attempt.started", "attempt.lease_expired", "job.retry_scheduled", "attempt.started", "attempt.succeeded", "job.succeeded"]);
  assert.deepEqual(events.events.map((e) => e.sequenceNo), ["1", "2", "3", "4", "5", "6", "7"]);
  assert.equal(events.events[2].actor.type, "recovery");
  assert.equal(events.events[3].details.nextAttemptNo, 2);
  assert.equal(events.events[3].details.backoffMs, 1000);
});

test("expired final attempt fails instead of scheduling another attempt", async () => {
  const job = await createJob(pool, { jobType: "demo.add", payload: { a: 1, b: 2 }, maxAttempts: 1 });
  const claim = await claimJob(pool, "worker-a");
  assert.ok(claim);
  await pool.query("UPDATE jobs SET lease_expires_at = clock_timestamp() - interval '1 second' WHERE id = $1", [job.id]);
  assert.equal(await recoverExpiredJob(pool, "recovery-a"), job.id);
  const result = await pool.query("SELECT status, finished_at IS NOT NULL AS finished FROM jobs WHERE id = $1", [job.id]);
  assert.deepEqual(result.rows[0], { status: 'failed', finished: true });
  assert.equal(await claimJob(pool, "worker-b"), null);
  const events = await getJobEvents(pool, job.id, "0", 100);
  assert.ok(events);
  assert.deepEqual(events.events.map((e) => e.type), ["job.created", "attempt.started", "attempt.lease_expired", "job.failed"]);
  assert.equal(events.events[3].details.reason, "attempts_exhausted");
});

test("a failed recovery event rolls back the job, attempt, and event counter", async () => {
  const job = await createJob(pool, { jobType: "demo.add", payload: { a: 1, b: 2 } });
  const claim = await claimJob(pool, "worker-a");
  assert.ok(claim);
  await pool.query("UPDATE jobs SET lease_expires_at = clock_timestamp() - interval '1 second' WHERE id = $1", [job.id]);
  await pool.query(`CREATE FUNCTION reject_recovery_event() RETURNS trigger LANGUAGE plpgsql AS $$
    BEGIN IF NEW.event_type = 'job.retry_scheduled' THEN RAISE EXCEPTION 'injected recovery failure'; END IF; RETURN NEW; END $$`);
  await pool.query("CREATE TRIGGER reject_recovery_event BEFORE INSERT ON job_events FOR EACH ROW EXECUTE FUNCTION reject_recovery_event()");
  try {
    await assert.rejects(recoverExpiredJob(pool, "recovery-a"), /injected recovery failure/);
    const result = await pool.query(`SELECT j.status, j.next_event_seq, a.status AS attempt_status
      FROM jobs j JOIN job_attempts a ON a.id = j.current_attempt_id WHERE j.id = $1`, [job.id]);
    assert.deepEqual(result.rows[0], { status: 'running', next_event_seq: '3', attempt_status: 'running' });
    const events = await getJobEvents(pool, job.id, "0", 100);
    assert.ok(events);
    assert.deepEqual(events.events.map((e) => e.type), ["job.created", "attempt.started"]);
  } finally {
    await pool.query("DROP TRIGGER reject_recovery_event ON job_events");
    await pool.query("DROP FUNCTION reject_recovery_event()");
  }
  assert.equal(await recoverExpiredJob(pool, "recovery-a"), job.id);
  await pool.query("UPDATE jobs SET run_at = clock_timestamp() - interval '1 second' WHERE id = $1", [job.id]);
  const retry = await claimJob(pool, "cleanup-worker");
  assert.ok(retry);
  assert.equal(await finishJob(pool, retry, { result: { sum: 3 } }), true);
});


test("a replacement worker completes a job after an actual worker is killed and its lease is recovered", { timeout: 20000 }, async () => {
  const children: ChildProcess[] = [];
  function startWorker(): ChildProcess {
    const child = spawn(process.execPath, ["--import", "tsx", "apps/worker/src/main.ts"], {
      cwd: process.cwd(), env: { ...process.env, PGOPTIONS: `-c search_path=${schema}` }, stdio: "ignore",
    });
    children.push(child);
    return child;
  }
  async function stop(child: ChildProcess) {
    if (child.exitCode !== null || child.signalCode !== null) return;
    const exited = new Promise<void>((resolve) => child.once("exit", () => resolve()));
    child.kill("SIGKILL");
    await exited;
  }
  async function waitForStatus(id: string, status: string, child: ChildProcess) {
    const deadline = Date.now() + 12000;
    while (Date.now() < deadline) {
      if (child.exitCode !== null || child.signalCode !== null) throw new Error("Worker exited unexpectedly");
      const row = await pool.query("SELECT status FROM jobs WHERE id = $1", [id]);
      if (row.rows[0]?.status === status) return;
      await delay(25);
    }
    throw new Error(`Timed out waiting for ${status}`);
  }
  try {
    const job = await createJob(pool, { jobType: "demo.sleep", payload: { durationMs: 2000 }, maxAttempts: 2 });
    const first = startWorker();
    await waitForStatus(job.id, "running", first);
    await stop(first);
    await pool.query("UPDATE jobs SET lease_expires_at = clock_timestamp() - interval '1 second' WHERE id = $1", [job.id]);
    // The replacement process must recover this expired job itself.
    const second = startWorker();
    await waitForStatus(job.id, "succeeded", second);
    const row = await pool.query("SELECT status, result, attempts_started FROM jobs WHERE id = $1", [job.id]);
    assert.deepEqual(row.rows[0], { status: "succeeded", result: { durationMs: 2000 }, attempts_started: 2 });
    const attempts = await pool.query("SELECT status FROM job_attempts WHERE job_id = $1 ORDER BY attempt_no", [job.id]);
    assert.deepEqual(attempts.rows.map((row) => row.status), ["expired", "succeeded"]);
  } finally {
    for (const child of children) await stop(child);
  }
});
