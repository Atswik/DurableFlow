import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { readFile } from "node:fs/promises";
import { after, before, test } from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { fileURLToPath } from "node:url";
import { config } from "dotenv";
import pg from "pg";
import { buildApp } from "../../../apps/api/src/app.js";
import { processOneJob } from "../../../apps/worker/src/worker.js";
import { getJobEvents } from "../src/jobs.js";
import { claimJob, finishJob, retryDelayMs } from "../src/worker.js";

config({ path: fileURLToPath(new URL("../../../.env", import.meta.url)), quiet: true });
if (!process.env.DATABASE_URL) throw new Error("DATABASE_URL required");
const schema = `test_${randomUUID().replaceAll("-", "")}`;
const admin = new pg.Pool({ connectionString: process.env.DATABASE_URL });
const pool = new pg.Pool({ connectionString: process.env.DATABASE_URL, options: `-c search_path=${schema}` });
const app = buildApp(pool);
before(async () => {
  await admin.query(`CREATE SCHEMA "${schema}"`);
  await pool.query(await readFile(new URL("../migrations/002_create_job_tables.sql", import.meta.url), "utf8"));
  await pool.query(await readFile(new URL("../migrations/004_manual_retry.sql", import.meta.url), "utf8"));
});
after(async () => {
  await app.close();
  await pool.end();
  try { await admin.query(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`); } finally { await admin.end(); }
});

test("exponential backoff is capped and uses valid attempt numbers", () => {
  assert.deepEqual([1, 2, 3, 4, 5, 6, 100].map(retryDelayMs), [1000, 2000, 4000, 8000, 16000, 30000, 30000]);
  assert.throws(() => retryDelayMs(0));
});

test("recoverable failure waits until due and then succeeds with ordered history", { timeout: 10000 }, async () => {
  const response = await app.inject({ method: "POST", url: "/api/v1/jobs", payload: { jobType: "demo.flaky", payload: { failAttempts: 1 }, maxAttempts: 3 } });
  assert.equal(response.statusCode, 201);
  const id = response.json().id;
  assert.equal(await processOneJob(pool, "worker-a"), true);
  const scheduled = await pool.query("SELECT status, attempts_started, run_at > clock_timestamp() AS due_in_future FROM jobs WHERE id = $1", [id]);
  assert.deepEqual(scheduled.rows[0], { status: "retry_wait", attempts_started: 1, due_in_future: true });
  assert.equal(await claimJob(pool, "too-early"), null);
  const history = await getJobEvents(pool, id, "0", 100);
  assert.ok(history);
  assert.deepEqual(history.events.map((e) => e.type), ["job.created", "attempt.started", "attempt.failed", "job.retry_scheduled"]);
  assert.equal(history.events[2].details.retryable, true);
  assert.equal(history.events[3].actor.type, "worker");
  assert.equal(history.events[3].details.backoffMs, 1000);
  assert.equal(history.events[3].details.nextAttemptNo, 2);
  const jobResponse = await app.inject({ method: "GET", url: `/api/v1/jobs/${id}` });
  assert.equal(jobResponse.json().runAt, history.events[3].details.runAt);
  const deadline = Date.now() + 5000;
  while (Date.now() < deadline) {
    if (await processOneJob(pool, "worker-b")) break;
    await delay(50);
  }
  const result = await pool.query("SELECT status, attempts_started, result FROM jobs WHERE id = $1", [id]);
  assert.deepEqual(result.rows[0], { status: "succeeded", attempts_started: 2, result: { attemptNo: 2 } });
  const attempts = await pool.query("SELECT status FROM job_attempts WHERE job_id = $1 ORDER BY attempt_no", [id]);
  assert.deepEqual(attempts.rows.map((row) => row.status), ["failed", "succeeded"]);
  const full = await getJobEvents(pool, id, "0", 100);
  assert.ok(full);
  assert.deepEqual(full.events.map((e) => e.sequenceNo), ["1", "2", "3", "4", "5", "6", "7"]);
  assert.deepEqual(full.events.map((e) => e.type), ["job.created", "attempt.started", "attempt.failed", "job.retry_scheduled", "attempt.started", "attempt.succeeded", "job.succeeded"]);
});

test("recoverable failures stop at maxAttempts", async () => {
  const response = await app.inject({ method: "POST", url: "/api/v1/jobs", payload: { jobType: "demo.flaky", payload: { failAttempts: 3 }, maxAttempts: 3 } });
  const id = response.json().id;
  assert.equal(await processOneJob(pool, "worker-a"), true);
  await pool.query("UPDATE jobs SET run_at = clock_timestamp() - interval '1 second' WHERE id = $1", [id]);
  assert.equal(await processOneJob(pool, "worker-b"), true);
  const middle = await getJobEvents(pool, id, "0", 100);
  assert.ok(middle);
  assert.equal(middle.events.at(-1).details.backoffMs, 2000);
  assert.equal(middle.events.at(-1).details.nextAttemptNo, 3);
  assert.equal(await claimJob(pool, "too-early"), null);
  await pool.query("UPDATE jobs SET run_at = clock_timestamp() - interval '1 second' WHERE id = $1", [id]);
  assert.equal(await processOneJob(pool, "worker-c"), true);
  const job = await pool.query("SELECT status, attempts_started, finished_at IS NOT NULL AS finished FROM jobs WHERE id = $1", [id]);
  assert.deepEqual(job.rows[0], { status: "failed", attempts_started: 3, finished: true });
  assert.equal(await claimJob(pool, "worker-c"), null);
  const events = await getJobEvents(pool, id, "0", 100);
  assert.ok(events);
  assert.equal(events.events.at(-1).type, "job.failed");
  assert.equal(events.events.at(-1).details.reason, "attempts_exhausted");
});

test("a retry event failure rolls back both job and attempt", async () => {
  const response = await app.inject({ method: "POST", url: "/api/v1/jobs", payload: { jobType: "demo.flaky", payload: { failAttempts: 1 } } });
  const id = response.json().id;
  const claim = await claimJob(pool, "worker-a");
  assert.ok(claim);
  await pool.query(`CREATE FUNCTION reject_retry() RETURNS trigger LANGUAGE plpgsql AS $$
    BEGIN IF NEW.event_type = 'job.retry_scheduled' THEN RAISE EXCEPTION 'injected retry event failure'; END IF; RETURN NEW; END $$`);
  await pool.query("CREATE TRIGGER reject_retry BEFORE INSERT ON job_events FOR EACH ROW EXECUTE FUNCTION reject_retry()");
  try {
    await assert.rejects(finishJob(pool, claim, { error: "Temporary", code: "TEMP", retryable: true }), /injected retry event failure/);
    const row = await pool.query(`SELECT j.status, j.next_event_seq, a.status AS attempt_status FROM jobs j
      JOIN job_attempts a ON a.id = j.current_attempt_id WHERE j.id = $1`, [id]);
    assert.deepEqual(row.rows[0], { status: "running", next_event_seq: "3", attempt_status: "running" });
  } finally {
    await pool.query("DROP TRIGGER reject_retry ON job_events");
    await pool.query("DROP FUNCTION reject_retry()");
  }
});
